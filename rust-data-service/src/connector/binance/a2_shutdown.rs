#[macro_export]
macro_rules! a2_shutdown_tests {
    ($connector:ident, $failure:ident, $source:literal) => {
        use crate::runtime_supervisor::{supervise, SupervisedTask, TaskId};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::sync::{mpsc, oneshot};
        use tokio::task::JoinSet;

        struct Live(Arc<AtomicUsize>);

        impl Drop for Live {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }

        struct Run {
            group: JoinSet<SupervisedTask>,
            release: oneshot::Sender<()>,
            exits: mpsc::UnboundedReceiver<super::$failure>,
            io: Arc<AtomicUsize>,
        }

        async fn start(live: Arc<AtomicUsize>) -> Run {
            let mut group = JoinSet::new();
            let (tx, exits) = mpsc::unbounded_channel();
            let (ready, started) = oneshot::channel();
            let (release, gate) = oneshot::channel();
            let io = Arc::new(AtomicUsize::new(0));
            let writes = io.clone();
            group.spawn(async move {
                let connector = super::$connector::with_task_exit_tx(tx);
                connector.spawn_task("controlled", async move {
                    live.fetch_add(1, Ordering::SeqCst);
                    let _guard = Live(live);
                    ready.send(()).unwrap();
                    gate.await?;
                    writes.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                });
                std::future::pending::<()>().await;
                drop(connector);
                (TaskId::Connector($source.into()), Ok(()))
            });
            started.await.unwrap();
            Run {
                group,
                release,
                exits,
                io,
            }
        }

        async fn stop(mut group: JoinSet<SupervisedTask>) {
            group.spawn(async {
                (
                    TaskId::Connector("sibling".into()),
                    Err(anyhow::anyhow!("terminal")),
                )
            });
            let (sender, _) = tokio::sync::watch::channel(false);
            let error = supervise(group, sender).await.unwrap_err();
            assert_eq!(error.root_cause().to_string(), "terminal");
        }

        impl Run {
            async fn finish(mut self) -> usize {
                let _ = self.release.send(());
                while self.exits.recv().await.is_some() {}
                self.io.load(Ordering::SeqCst)
            }

            async fn shutdown(&mut self) {
                stop(std::mem::take(&mut self.group)).await;
            }
        }

        #[tokio::test]
        async fn active_worker_writes_once() {
            let live = Arc::default();
            let mut run = start(Arc::clone(&live)).await;
            run.release.send(()).unwrap();
            run.exits.recv().await.unwrap();
            stop(run.group).await;
            assert!(run.exits.recv().await.is_none());
            assert_eq!(run.io.load(Ordering::SeqCst), 1);
            assert_eq!(live.load(Ordering::SeqCst), 0);
        }

        #[tokio::test]
        #[ignore = "AUDIT-D-10 repro: child survives supervisor shutdown"]
        async fn child_dropped_at_shutdown() {
            let live = Arc::default();
            let mut run = start(Arc::clone(&live)).await;
            run.shutdown().await;
            let remaining = live.load(Ordering::SeqCst);
            run.finish().await;
            assert_eq!(remaining, 0);
        }

        #[tokio::test]
        #[ignore = "AUDIT-D-10 repro: detached worker writes during cooldown"]
        async fn cooldown_release_has_no_io() {
            let mut run = start(Arc::default()).await;
            run.shutdown().await;
            let writes = run.finish().await;
            assert_eq!(writes, 0);
        }

        #[tokio::test]
        #[ignore = "AUDIT-D-10 repro: old and restarted workers overlap"]
        async fn restart_has_one_worker_per_source() {
            let live = Arc::default();
            let mut old = start(Arc::clone(&live)).await;
            old.shutdown().await;
            let mut fresh = start(Arc::clone(&live)).await;
            let concurrent = live.load(Ordering::SeqCst);
            old.finish().await;
            fresh.shutdown().await;
            fresh.finish().await;
            assert_eq!(concurrent, 1);
        }
    };
}

a2_shutdown_tests!(BinanceConnector, BinanceTaskFailure, "binance");
