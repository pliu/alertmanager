use tokio::sync::Semaphore;

// Bound queued CPU work before entering Tokio's shared blocking pool.
// Interactive requests cannot consume permits needed to advance ingestion.
pub(crate) static INTERACTIVE: Pool = Pool(Semaphore::const_new(8));
pub(crate) static OPERATIONAL: Pool = Pool(Semaphore::const_new(8));

pub(crate) struct Pool(Semaphore);

impl Pool {
    pub(crate) async fn run<T: Send + 'static>(
        &'static self,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T, tokio::task::JoinError> {
        let slot = self.0.acquire().await.expect("blocking queue stays open");
        tokio::task::spawn_blocking(move || {
            let _slot = slot;
            work()
        })
        .await
    }
}
