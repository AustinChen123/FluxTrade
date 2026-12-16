use std::future::Future;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::Duration;
use tokio::runtime::{Handle, Runtime};
use tracing::warn;

pub(crate) struct Finisher {
    runtime: Runtime,
    in_flight: Arc<InFlight>,
}

/// R2f2: spawn_tracked runs inside RithmicConnection::drop, so submitting never takes a lock;
/// only drain and the finishing guard use `idle` (lock-then-notify, so no wakeup is lost).
struct InFlight {
    count: AtomicUsize,
    idle: Mutex<()>,
    changed: Condvar,
}

impl Finisher {
    pub(crate) fn new() -> io::Result<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("rithmic-logout-finisher")
            .enable_all()
            .build()?;
        Ok(Self {
            runtime,
            in_flight: Arc::new(InFlight {
                count: AtomicUsize::new(0),
                idle: Mutex::new(()),
                changed: Condvar::new(),
            }),
        })
    }

    pub(crate) fn handle(&self) -> &Handle {
        self.runtime.handle()
    }

    pub(crate) fn spawn_tracked<F>(&self, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.in_flight.count.fetch_add(1, Ordering::SeqCst);
        let guard = InFlightGuard(Arc::clone(&self.in_flight));
        self.runtime.spawn(async move {
            let _guard = guard;
            future.await;
        });
    }

    pub(crate) fn drain(&self, budget: Duration) -> bool {
        let in_flight = &*self.in_flight;
        let idle = in_flight
            .idle
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let _idle = in_flight
            .changed
            .wait_timeout_while(idle, budget.min(super::transport::LOGOUT_BUDGET), |_| {
                in_flight.count.load(Ordering::SeqCst) > 0
            })
            .unwrap_or_else(|error| error.into_inner());
        in_flight.count.load(Ordering::SeqCst) == 0
    }
}

struct InFlightGuard(Arc<InFlight>);

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.0.count.fetch_sub(1, Ordering::SeqCst);
        drop(
            self.0
                .idle
                .lock()
                .unwrap_or_else(|error| error.into_inner()),
        );
        self.0.changed.notify_all();
    }
}

static GLOBAL: OnceLock<Option<Finisher>> = OnceLock::new();

pub(crate) fn global() -> Option<&'static Finisher> {
    GLOBAL
        .get_or_init(|| match Finisher::new() {
            Ok(finisher) => Some(finisher),
            Err(error) => {
                warn!(%error, "failed to create Rithmic logout finisher");
                None
            }
        })
        .as_ref()
}

/// The finisher if it is already built; never builds it (close paths and exit).
pub(crate) fn started() -> Option<&'static Finisher> {
    GLOBAL.get().and_then(Option::as_ref)
}

/// Process exit (plan :406): waits at most LOGOUT_BUDGET for handed-off logouts and never
/// builds the finisher. Call it only outside any runtime (spawn_blocking or a plain thread).
pub(crate) fn drain_at_exit() -> bool {
    started().is_none_or(|finisher| finisher.drain(super::transport::LOGOUT_BUDGET))
}

#[cfg(test)]
mod tests {
    use super::{global, Finisher};
    use std::io::Read;
    use std::net::TcpListener;
    use std::sync::mpsc;
    use std::thread;
    use std::time::{Duration, Instant};
    use tokio::io::AsyncWriteExt;

    #[test]
    fn spawn_tracked_keeps_io_running_after_the_spawning_thread_exits() {
        let finisher = std::sync::Arc::new(Finisher::new().unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (accepted_send, accepted_receive) = mpsc::channel();
        thread::spawn(move || accepted_send.send(listener.accept().unwrap()).unwrap());
        let (send, receive) = mpsc::channel();
        let worker_finisher = std::sync::Arc::clone(&finisher);
        let _worker = thread::spawn(move || {
            let stream = worker_finisher
                .handle()
                .block_on(tokio::net::TcpStream::connect(addr))
                .unwrap();
            worker_finisher.spawn_tracked(async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let mut stream = stream;
                stream.write_all(b"R2G1").await.unwrap();
            });
            send.send(()).unwrap();
        });
        receive.recv_timeout(Duration::from_secs(3)).unwrap();
        let (mut stream, _) = accepted_receive
            .recv_timeout(Duration::from_secs(3))
            .unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut bytes = [0; 4];
        stream.read_exact(&mut bytes).unwrap();
        assert_eq!(&bytes, b"R2G1");
        assert!(finisher.drain(Duration::from_secs(2)));
    }

    #[test]
    fn drain_returns_false_at_the_given_budget() {
        let finisher = Finisher::new().unwrap();
        finisher.spawn_tracked(async {
            tokio::time::sleep(Duration::from_secs(10)).await;
        });
        let (send, receive) = mpsc::channel();
        let start = Instant::now();
        thread::spawn(move || {
            send.send(finisher.drain(Duration::from_millis(300)))
                .unwrap()
        });
        let drained = receive.recv_timeout(Duration::from_secs(3)).unwrap();
        let elapsed = start.elapsed();
        assert!(!drained);
        assert!((Duration::from_millis(300)..=Duration::from_millis(800)).contains(&elapsed));
    }

    #[test]
    fn drain_is_clamped_to_logout_budget() {
        let finisher = Finisher::new().unwrap();
        finisher.spawn_tracked(async {
            tokio::time::sleep(Duration::from_secs(10)).await;
        });
        let (send, receive) = mpsc::channel();
        let start = Instant::now();
        thread::spawn(move || send.send(finisher.drain(Duration::from_secs(10))).unwrap());
        let drained = receive.recv_timeout(Duration::from_secs(4)).unwrap();
        let elapsed = start.elapsed();
        assert!(!drained);
        assert!((Duration::from_secs(2)..=Duration::from_millis(2500)).contains(&elapsed));
    }

    #[test]
    fn spawn_tracked_does_not_wait_for_the_drain_lock() {
        let finisher = std::sync::Arc::new(Finisher::new().unwrap());
        let held = finisher.in_flight.idle.lock().unwrap();
        let (done_tx, done_rx) = mpsc::channel();
        let submitter = {
            let finisher = std::sync::Arc::clone(&finisher);
            thread::spawn(move || {
                finisher.spawn_tracked(async {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                });
                done_tx.send(()).unwrap();
            })
        };
        let returned = done_rx.recv_timeout(Duration::from_secs(1));
        drop(held);
        submitter.join().unwrap();
        assert!(returned.is_ok(), "spawn_tracked waited for the drain lock");
        assert!(
            finisher.drain(Duration::from_secs(2)),
            "submitted work is still drained"
        );
    }

    #[test]
    fn drain_with_nothing_in_flight_returns_true_at_once() {
        let finisher = Finisher::new().unwrap();
        let start = Instant::now();
        assert!(finisher.drain(Duration::from_secs(2)));
        assert!(start.elapsed() <= Duration::from_millis(100));
    }

    #[test]
    fn panicking_task_still_leaves_the_drain_count() {
        let finisher = Finisher::new().unwrap();
        finisher.spawn_tracked(async { panic!("planted finisher panic") });
        let (send, receive) = mpsc::channel();
        let start = Instant::now();
        thread::spawn(move || send.send(finisher.drain(Duration::from_secs(2))).unwrap());
        assert!(receive.recv_timeout(Duration::from_secs(3)).unwrap());
        assert!(start.elapsed() <= Duration::from_secs(1));
    }

    #[test]
    fn spawn_tracked_returns_before_the_future_finishes_and_drain_wakes_on_completion() {
        let finisher = Finisher::new().unwrap();
        let start = Instant::now();
        finisher.spawn_tracked(async {
            tokio::time::sleep(Duration::from_millis(300)).await;
        });
        assert!(start.elapsed() <= Duration::from_millis(100));
        let (send, receive) = mpsc::channel();
        let drain_start = Instant::now();
        thread::spawn(move || send.send(finisher.drain(Duration::from_secs(2))).unwrap());
        assert!(receive.recv_timeout(Duration::from_secs(3)).unwrap());
        assert!(drain_start.elapsed() <= Duration::from_secs(1));
    }

    #[test]
    fn global_is_one_instance() {
        assert!(global().is_some());
        assert!(std::ptr::eq(global().unwrap(), global().unwrap()));
    }

    const EXIT_CHILD_ENV: &str = "FLUXTRADE_DRAIN_AT_EXIT_CHILD";

    #[test]
    fn drain_at_exit_child() {
        if std::env::var(EXIT_CHILD_ENV).as_deref() != Ok("1") {
            return;
        }
        assert!(super::GLOBAL.get().is_none());
        assert!(super::drain_at_exit());
        assert!(
            super::GLOBAL.get().is_none(),
            "drain_at_exit built the finisher"
        );
    }

    #[test]
    fn drain_at_exit_never_builds_the_finisher() {
        let _guard = crate::process_guard::spawn();
        let module = module_path!().split_once("::").unwrap().1;
        let stdout = tempfile::NamedTempFile::new().unwrap();
        let stderr = tempfile::NamedTempFile::new().unwrap();
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([&format!("{module}::drain_at_exit_child"), "--exact"])
            .env(EXIT_CHILD_ENV, "1")
            .stdout(stdout.reopen().unwrap())
            .stderr(stderr.reopen().unwrap())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("drain_at_exit child did not exit within 30 s");
            }
            thread::sleep(Duration::from_millis(20));
        };
        let output = std::fs::read_to_string(stdout.path()).unwrap()
            + &std::fs::read_to_string(stderr.path()).unwrap();
        assert!(status.success(), "child failed: {output}");
        assert!(output.contains("1 passed"), "child did not run: {output}");
    }

    #[test]
    fn drain_at_exit_waits_for_handed_off_work() {
        let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let task_done = std::sync::Arc::clone(&done);
        let start = Instant::now();
        global().unwrap().spawn_tracked(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            task_done.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        let (sender, receiver) = mpsc::channel();
        thread::spawn(move || sender.send(super::drain_at_exit()).unwrap());
        receiver
            .recv_timeout(Duration::from_secs(5))
            .expect("drain_at_exit returns within 5 s");
        assert!(start.elapsed() >= Duration::from_millis(300));
        assert!(done.load(std::sync::atomic::Ordering::SeqCst));
    }
}
