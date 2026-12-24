use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use tracing::error;

const MAGIC: &[u8; 8] = b"RLAKE02\n";
const HEADER_LEN: usize = 21;
const CRC_LEN: usize = 4;
const FRAME: u8 = 0;
const EVENT: u8 = 1;
const TICK: Duration = Duration::from_secs(1);
const HOUR_NS: i64 = 3_600_000_000_000;

struct Item {
    ts_recv_ns: i64,
    kind: u8,
    body: Vec<u8>,
}

trait Sink: Write {
    fn sync(&mut self) -> io::Result<()>;
}

impl Sink for File {
    fn sync(&mut self) -> io::Result<()> {
        self.sync_all()
    }
}

type Opener = Box<dyn FnMut(&Path) -> io::Result<Box<dyn Sink>> + Send>;

pub(super) struct Lake {
    sender: Sender<Item>,
    writer: JoinHandle<()>,
    run_id: String,
}

impl Lake {
    pub(super) fn open(root: PathBuf) -> Self {
        Self::with_opener(
            root,
            Box::new(|path| {
                let file = OpenOptions::new().write(true).create_new(true).open(path)?;
                Ok(Box::new(file))
            }),
        )
    }

    #[cfg(test)]
    pub(super) fn with_dead_writer(root: PathBuf) -> Self {
        Self::with_opener(root, Box::new(|_| panic!("the writer dies")))
    }

    fn with_opener(root: PathBuf, opener: Opener) -> Self {
        let run_id = format!("{}-{}", now_ns(), std::process::id());
        let (sender, receiver) = mpsc::channel();
        let writer_run_id = run_id.clone();
        let writer = thread::spawn(move || {
            Writer {
                root,
                run_id: writer_run_id,
                next_file: 0,
                file: None,
                opener,
            }
            .run(receiver)
        });
        Self {
            sender,
            writer,
            run_id,
        }
    }

    pub(super) fn run_id(&self) -> &str {
        &self.run_id
    }

    pub(super) fn frame(&self, body: Vec<u8>) -> io::Result<()> {
        self.send(now_ns(), FRAME, body)
    }

    pub(super) fn event(&self, event: &Value) -> io::Result<()> {
        self.send(now_ns(), EVENT, event.to_string().into_bytes())
    }

    pub(super) fn close(self) -> thread::Result<()> {
        drop(self.sender);
        self.writer.join()
    }

    fn send(&self, ts_recv_ns: i64, kind: u8, body: Vec<u8>) -> io::Result<()> {
        let item = Item {
            ts_recv_ns,
            kind,
            body,
        };
        self.sender
            .send(item)
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "lake writer is gone"))
    }
}

fn now_ns() -> i64 {
    Utc::now()
        .timestamp_nanos_opt()
        .expect("clock is within the nanosecond range")
}

fn encode(batch: &mut Vec<u8>, seq: u64, item: &Item) {
    let start = batch.len();
    let len = u32::try_from(item.body.len()).expect("record body fits in u32");
    batch.extend_from_slice(&len.to_le_bytes());
    batch.extend_from_slice(&seq.to_le_bytes());
    batch.extend_from_slice(&item.ts_recv_ns.to_le_bytes());
    batch.push(item.kind);
    batch.extend_from_slice(&item.body);
    let crc = crc32fast::hash(&batch[start..]);
    batch.extend_from_slice(&crc.to_le_bytes());
}

struct Writer {
    root: PathBuf,
    run_id: String,
    next_file: u32,
    file: Option<(i64, Box<dyn Sink>)>,
    opener: Opener,
}

fn complete_len(batch: &[u8], written: usize) -> usize {
    let mut end = 0;
    while let Some(len) = batch.get(end..end + 4) {
        let body = u32::from_le_bytes(len.try_into().unwrap()) as usize;
        let next = end + HEADER_LEN + body + CRC_LEN;
        if next > written {
            break;
        }
        end = next;
    }
    end
}

impl Writer {
    fn run(mut self, receiver: Receiver<Item>) {
        let mut batch = Vec::new();
        let mut hour = 0;
        let mut seq = 0;
        let mut held: Option<Item> = None;
        let mut connected = true;
        let mut failure: Option<String> = None;
        while connected || !batch.is_empty() {
            if batch.is_empty() {
                let tick = Instant::now() + TICK;
                while Instant::now() < tick {
                    let item = match held.take() {
                        Some(item) => item,
                        None => match receiver
                            .recv_timeout(tick.saturating_duration_since(Instant::now()))
                        {
                            Ok(item) => item,
                            Err(RecvTimeoutError::Timeout) => break,
                            Err(RecvTimeoutError::Disconnected) => {
                                connected = false;
                                break;
                            }
                        },
                    };
                    let item_hour = item.ts_recv_ns.div_euclid(HOUR_NS);
                    if !batch.is_empty() && item_hour != hour {
                        held = Some(item);
                        break;
                    }
                    hour = item_hour;
                    encode(&mut batch, seq, &item);
                    seq += 1;
                }
            }
            if batch.is_empty() {
                continue;
            }
            match self.write(&mut batch, hour) {
                Ok(()) => {
                    if let Some(error) = failure.take() {
                        let event = json!({"event": "writer_reopened", "error": error});
                        let item = Item {
                            ts_recv_ns: now_ns(),
                            kind: EVENT,
                            body: event.to_string().into_bytes(),
                        };
                        encode(&mut batch, seq, &item);
                        seq += 1;
                    }
                }
                Err(error) => {
                    error!(%error, "lake write failed");
                    failure = Some(error.to_string());
                    thread::sleep(TICK);
                }
            }
        }
        self.close_file();
    }

    fn write(&mut self, batch: &mut Vec<u8>, hour: i64) -> io::Result<()> {
        if self.file.as_ref().is_some_and(|(open, _)| *open != hour) {
            self.close_file();
        }
        if self.file.is_none() {
            self.file = Some((hour, self.create(hour)?));
        }
        let (_, file) = self.file.as_mut().expect("file was just opened");
        let mut written = 0;
        while written < batch.len() {
            let error = match file.write(&batch[written..]) {
                Ok(0) => io::Error::from(io::ErrorKind::WriteZero),
                Ok(count) => {
                    written += count;
                    continue;
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => error,
            };
            if self.close_file() {
                batch.drain(..complete_len(batch, written));
            }
            return Err(error);
        }
        batch.clear();
        Ok(())
    }

    fn create(&mut self, hour: i64) -> io::Result<Box<dyn Sink>> {
        let start = DateTime::from_timestamp_nanos(hour * HOUR_NS);
        let day = self.root.join(start.format("%Y-%m-%d").to_string());
        match fs::create_dir(&day) {
            Err(error) if error.kind() != io::ErrorKind::AlreadyExists => return Err(error),
            _ => {}
        }
        let name = format!(
            "{}_{}_{}.rec",
            start.format("%H"),
            self.run_id,
            self.next_file
        );
        self.next_file += 1;
        let mut file = (self.opener)(&day.join(name))?;
        file.write_all(MAGIC)?;
        Ok(file)
    }

    fn close_file(&mut self) -> bool {
        self.file.take().is_none_or(|(_, mut file)| {
            file.sync()
                .inspect_err(|error| error!(%error, "lake fsync failed"))
                .is_ok()
        })
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use tempfile::tempdir;

    use super::*;

    const DEC_23_2026_16H: i64 = 1_798_041_600 * 1_000_000_000;

    #[derive(Debug, PartialEq)]
    pub(in super::super) struct Record {
        pub(in super::super) seq: u64,
        pub(in super::super) ts_recv_ns: i64,
        pub(in super::super) kind: u8,
        pub(in super::super) body: Vec<u8>,
    }

    fn scan(bytes: &[u8]) -> (Vec<Record>, Option<usize>) {
        let mut records = Vec::new();
        let Some(mut rest) = bytes.strip_prefix(MAGIC.as_slice()) else {
            return (records, None);
        };
        while rest.len() >= HEADER_LEN {
            let end = HEADER_LEN + u32::from_le_bytes(rest[..4].try_into().unwrap()) as usize;
            let Some(record) = rest.get(..end) else {
                break;
            };
            let Some(crc) = rest.get(end..end + CRC_LEN) else {
                break;
            };
            if crc32fast::hash(record).to_le_bytes() != *crc {
                return (records, Some(bytes.len() - rest.len()));
            }
            records.push(Record {
                seq: u64::from_le_bytes(record[4..12].try_into().unwrap()),
                ts_recv_ns: i64::from_le_bytes(record[12..20].try_into().unwrap()),
                kind: record[20],
                body: record[HEADER_LEN..].to_vec(),
            });
            rest = &rest[end + CRC_LEN..];
        }
        (records, None)
    }

    fn read_file(bytes: &[u8]) -> Vec<Record> {
        let (records, damage) = scan(bytes);
        assert_eq!(damage, None, "damaged record");
        records
    }

    fn run_files(root: &Path, run_id: &str) -> Vec<(String, PathBuf)> {
        let mut files = Vec::new();
        for day in fs::read_dir(root).unwrap() {
            let day = day.unwrap();
            for file in fs::read_dir(day.path()).unwrap() {
                let file = file.unwrap();
                let name = file.file_name().into_string().unwrap();
                let Some((_, number)) = name
                    .strip_suffix(".rec")
                    .and_then(|stem| stem.split_once(&format!("_{run_id}_")))
                else {
                    continue;
                };
                let relative = format!("{}/{name}", day.file_name().to_str().unwrap());
                files.push((number.parse::<u32>().unwrap(), relative, file.path()));
            }
        }
        files.sort();
        files
            .into_iter()
            .map(|(_, name, path)| (name, path))
            .collect()
    }

    pub(in super::super) fn read_run(root: &Path, run_id: &str) -> Vec<Record> {
        let mut records: Vec<Record> = Vec::new();
        for (_, path) in run_files(root, run_id) {
            for record in read_file(&fs::read(path).unwrap()) {
                if records.last().is_none_or(|last| record.seq > last.seq) {
                    records.push(record);
                }
            }
        }
        records
    }

    fn record(seq: u64, ts_recv_ns: i64, kind: u8, body: &[u8]) -> Record {
        Record {
            seq,
            ts_recv_ns,
            kind,
            body: body.to_vec(),
        }
    }

    #[test]
    fn records_round_trip_in_arrival_order() {
        let root = tempdir().unwrap();
        let lake = Lake::open(root.path().to_path_buf());
        let run_id = lake.run_id().to_owned();
        let symbols = ["NQ", "MNQ", "ES", "MES", "GC", "MGC"];
        let before = now_ns();
        for index in 0..18 {
            lake.frame(format!("{}-{index}", symbols[index % 6]).into_bytes())
                .unwrap();
        }
        lake.event(&json!({"event": "up"})).unwrap();
        let after = now_ns();
        lake.close().unwrap();

        let records = read_run(root.path(), &run_id);
        assert_eq!(records.len(), 19);
        for (index, record) in records.iter().enumerate() {
            assert_eq!(record.seq, index as u64);
            assert!((before..=after).contains(&record.ts_recv_ns));
        }
        for (index, record) in records[..18].iter().enumerate() {
            assert_eq!(record.kind, 0);
            assert_eq!(
                record.body,
                format!("{}-{index}", symbols[index % 6]).into_bytes()
            );
        }
        assert_eq!(records[18].kind, 1);
        assert_eq!(records[18].body, br#"{"event":"up"}"#);
    }

    #[test]
    fn hour_change_opens_new_file() {
        let root = tempdir().unwrap();
        let lake = Lake::open(root.path().to_path_buf());
        let run_id = lake.run_id().to_owned();
        let times = [
            DEC_23_2026_16H + 1,
            DEC_23_2026_16H + HOUR_NS - 1,
            DEC_23_2026_16H + HOUR_NS,
            DEC_23_2026_16H + 8 * HOUR_NS,
        ];
        for ts in times {
            lake.send(ts, FRAME, b"ab".to_vec()).unwrap();
        }
        lake.close().unwrap();

        let files = run_files(root.path(), &run_id);
        let names: Vec<_> = files.iter().map(|(name, _)| name.clone()).collect();
        assert_eq!(
            names,
            [
                format!("2026-12-23/16_{run_id}_0.rec"),
                format!("2026-12-23/17_{run_id}_1.rec"),
                format!("2026-12-24/00_{run_id}_2.rec"),
            ]
        );
        let mut expected = b"RLAKE02\n".to_vec();
        expected.extend_from_slice(&[2, 0, 0, 0]);
        expected.extend_from_slice(&[2, 0, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&times[2].to_le_bytes());
        expected.extend_from_slice(&[0, b'a', b'b']);
        expected.extend_from_slice(&0x6aa1123b_u32.to_le_bytes());
        assert_eq!(fs::read(&files[1].1).unwrap(), expected);
        assert_eq!(
            read_run(root.path(), &run_id),
            [0, 1, 2, 3].map(|i| record(i, times[i as usize], 0, b"ab"))
        );
    }

    #[test]
    fn existing_file_is_never_written() {
        let root = tempdir().unwrap();
        let lake = Lake::open(root.path().to_path_buf());
        let day = root.path().join("2026-12-23");
        fs::create_dir(&day).unwrap();
        let taken = day.join(format!("16_{}_0.rec", lake.run_id()));
        fs::write(&taken, b"old").unwrap();
        lake.send(DEC_23_2026_16H, FRAME, b"ab".to_vec()).unwrap();
        lake.close().unwrap();

        assert_eq!(fs::read(taken).unwrap(), b"old");
    }

    #[test]
    fn torn_tail_stops_at_last_complete_record() {
        let root = tempdir().unwrap();
        let lake = Lake::open(root.path().to_path_buf());
        let run_id = lake.run_id().to_owned();
        for body in [b"first".as_slice(), b"", b"last one"] {
            lake.send(DEC_23_2026_16H, FRAME, body.to_vec()).unwrap();
        }
        lake.close().unwrap();
        let bytes = fs::read(&run_files(root.path(), &run_id)[0].1).unwrap();
        let complete = read_file(&bytes);
        assert_eq!(complete.len(), 3);

        let last_start = bytes.len() - (HEADER_LEN + b"last one".len() + CRC_LEN);
        for cut in last_start..bytes.len() {
            assert_eq!(read_file(&bytes[..cut]), complete[..2], "cut at {cut}");
        }
        for cut in 0..=MAGIC.len() {
            assert_eq!(read_file(&bytes[..cut]), [], "cut at {cut}");
        }
    }

    struct TornFile {
        file: File,
        room: usize,
        synced: Arc<AtomicUsize>,
    }

    impl Write for TornFile {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if self.room == 0 {
                return Err(io::Error::other("disk full"));
            }
            let count = self.file.write(&bytes[..bytes.len().min(self.room)])?;
            self.room -= count;
            Ok(count)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl Sink for TornFile {
        fn sync(&mut self) -> io::Result<()> {
            self.synced.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    struct LandsButFails {
        file: File,
        writes: usize,
    }

    impl Write for LandsButFails {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.writes += 1;
            self.file.write_all(bytes)?;
            if self.writes == 2 {
                return Err(io::Error::other("disk full"));
            }
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl Sink for LandsButFails {
        fn sync(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    const BODY: &[u8; 10] = b"0123456789";
    const RECORD_LEN: usize = 35;

    fn write_six_frames(root: &Path, opener: Opener) -> String {
        let lake = Lake::with_opener(root.to_path_buf(), opener);
        let run_id = lake.run_id().to_owned();
        for _ in 0..6 {
            lake.send(DEC_23_2026_16H, FRAME, BODY.to_vec()).unwrap();
        }
        lake.close().unwrap();
        run_id
    }

    fn assert_frames_then_reopened(records: &[Record], events: usize) {
        assert_eq!(records.len(), 6 + events);
        for (index, found) in records[..6].iter().enumerate() {
            assert_eq!(
                *found,
                record(index as u64, DEC_23_2026_16H, 0, BODY),
                "frame {index}"
            );
        }
        for (index, found) in records.iter().enumerate().skip(6) {
            assert_eq!((found.seq, found.kind), (index as u64, 1));
            let event: Value = serde_json::from_slice(&found.body).unwrap();
            assert_eq!(
                event,
                json!({"event": "writer_reopened", "error": "disk full"})
            );
        }
    }

    fn torn_case(rooms: &[usize]) {
        let root = tempdir().unwrap();
        let mut queue = VecDeque::from(rooms.to_vec());
        let synced = Arc::new(AtomicUsize::new(0));
        let counter = synced.clone();
        let started = Instant::now();
        let run_id = write_six_frames(
            root.path(),
            Box::new(move |path| {
                Ok(Box::new(TornFile {
                    file: File::create_new(path)?,
                    room: queue.pop_front().unwrap_or(usize::MAX),
                    synced: counter.clone(),
                }))
            }),
        );
        assert!(started.elapsed() >= TICK * rooms.len() as u32);
        let opened = rooms.iter().filter(|room| **room >= MAGIC.len()).count() + 1;
        assert_eq!(synced.load(Ordering::SeqCst), opened, "rooms {rooms:?}");

        assert_frames_then_reopened(&read_run(root.path(), &run_id), rooms.len());
        let files = run_files(root.path(), &run_id);
        assert_eq!(files.len(), rooms.len() + 1, "rooms {rooms:?}");
        let complete = rooms[0].saturating_sub(MAGIC.len()) / RECORD_LEN;
        assert_eq!(read_file(&fs::read(&files[0].1).unwrap()).len(), complete);
        let next = read_file(&fs::read(&files[1].1).unwrap());
        assert_eq!(next[0].seq, complete as u64, "rooms {rooms:?}");
    }

    #[test]
    fn write_error_keeps_records_and_continues_in_new_file() {
        let records = |count: usize| MAGIC.len() + count * RECORD_LEN;
        let cases = [
            vec![0],
            vec![3],
            vec![records(0)],
            vec![records(0) + 10],
            vec![records(1)],
            vec![records(3) + 5],
            vec![records(3) + 25],
            vec![records(6) - 1],
            vec![records(1) + 5, records(5)],
        ];
        thread::scope(|scope| {
            for rooms in &cases {
                scope.spawn(move || torn_case(rooms));
            }
        });
    }

    struct LosesOnSync(TornFile);

    impl Write for LosesOnSync {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl Sink for LosesOnSync {
        fn sync(&mut self) -> io::Result<()> {
            self.0.file.set_len((MAGIC.len() + RECORD_LEN) as u64)?;
            Err(io::Error::other("fsync failed"))
        }
    }

    #[test]
    fn failed_sync_keeps_the_whole_batch() {
        let root = tempdir().unwrap();
        let mut first = true;
        let run_id = write_six_frames(
            root.path(),
            Box::new(move |path| {
                let file = File::create_new(path)?;
                if std::mem::take(&mut first) {
                    Ok(Box::new(LosesOnSync(TornFile {
                        file,
                        room: MAGIC.len() + 4 * RECORD_LEN + 3,
                        synced: Arc::new(AtomicUsize::new(0)),
                    })))
                } else {
                    Ok(Box::new(file))
                }
            }),
        );

        assert_frames_then_reopened(&read_run(root.path(), &run_id), 1);
    }

    #[test]
    fn damaged_record_is_reported() {
        let root = tempdir().unwrap();
        let run_id = write_six_frames(
            root.path(),
            Box::new(|path| Ok(Box::new(File::create_new(path)?))),
        );
        let bytes = fs::read(&run_files(root.path(), &run_id)[0].1).unwrap();
        let second = MAGIC.len() + RECORD_LEN;
        for at in [4, 12, 20, HEADER_LEN, RECORD_LEN - 1] {
            let mut damaged = bytes.clone();
            damaged[second + at] ^= 1;
            let (records, damage) = scan(&damaged);
            assert_eq!((records.len(), damage), (1, Some(second)), "byte {at}");
        }
    }

    #[test]
    fn missing_root_is_not_created() {
        let temp = tempdir().unwrap();
        let root = temp.path().join("lake");
        let lake = Lake::open(root.clone());
        let run_id = lake.run_id().to_owned();
        lake.send(DEC_23_2026_16H, FRAME, b"ab".to_vec()).unwrap();
        thread::sleep(TICK * 2);
        assert!(!root.exists());
        fs::create_dir(&root).unwrap();
        lake.close().unwrap();

        assert_eq!(read_run(&root, &run_id)[0].body, b"ab");
    }

    #[test]
    fn records_that_landed_before_an_error_are_read_once() {
        let root = tempdir().unwrap();
        let mut first = true;
        let run_id = write_six_frames(
            root.path(),
            Box::new(move |path| {
                let file = File::create_new(path)?;
                if std::mem::take(&mut first) {
                    Ok(Box::new(LandsButFails { file, writes: 0 }))
                } else {
                    Ok(Box::new(file))
                }
            }),
        );

        let files = run_files(root.path(), &run_id);
        assert_eq!(read_file(&fs::read(&files[0].1).unwrap()).len(), 6);
        assert_eq!(read_file(&fs::read(&files[1].1).unwrap()).len(), 7);
        assert_frames_then_reopened(&read_run(root.path(), &run_id), 1);
    }

    struct Stutter {
        file: File,
        writes: usize,
    }

    impl Write for Stutter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.writes += 1;
            match self.writes {
                2 => Err(io::Error::from(io::ErrorKind::Interrupted)),
                3 => Ok(0),
                _ => self.file.write(bytes),
            }
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl Sink for Stutter {
        fn sync(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn interrupted_write_is_retried_and_zero_write_opens_new_file() {
        let root = tempdir().unwrap();
        let mut first = true;
        let run_id = write_six_frames(
            root.path(),
            Box::new(move |path| {
                let file = File::create_new(path)?;
                if std::mem::take(&mut first) {
                    Ok(Box::new(Stutter { file, writes: 0 }))
                } else {
                    Ok(Box::new(file))
                }
            }),
        );

        let records = read_run(root.path(), &run_id);
        assert_eq!(run_files(root.path(), &run_id).len(), 2);
        assert_eq!(records.len(), 7);
        let event: Value = serde_json::from_slice(&records[6].body).unwrap();
        assert_eq!(event["error"], "write zero");
    }

    struct SlowFile {
        file: File,
        entered: Sender<()>,
        release: Receiver<()>,
    }

    impl Write for SlowFile {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if bytes != MAGIC {
                let _ = self.entered.send(());
                let _ = self.release.recv();
            }
            self.file.write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl Sink for SlowFile {
        fn sync(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn slow_disk_never_blocks_sender() {
        let root = tempdir().unwrap();
        let (entered, writing) = mpsc::channel();
        let (release, released) = mpsc::channel();
        let mut slow = Some((entered, released));
        let lake = Lake::with_opener(
            root.path().to_path_buf(),
            Box::new(move |path| {
                let (entered, release) = slow.take().expect("one file");
                Ok(Box::new(SlowFile {
                    file: File::create_new(path)?,
                    entered,
                    release,
                }))
            }),
        );
        let run_id = lake.run_id().to_owned();
        lake.send(DEC_23_2026_16H, FRAME, b"first".to_vec())
            .unwrap();
        writing.recv_timeout(Duration::from_secs(10)).unwrap();

        let (done, sent) = mpsc::channel();
        thread::spawn(move || {
            for _ in 0..1000 {
                lake.send(DEC_23_2026_16H, FRAME, b"next".to_vec()).unwrap();
            }
            done.send(lake).unwrap();
        });
        let lake = sent
            .recv_timeout(Duration::from_secs(10))
            .expect("the sender waited for the writer");
        drop(release);
        lake.close().unwrap();

        assert_eq!(read_run(root.path(), &run_id).len(), 1001);
    }
}
