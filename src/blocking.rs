/// Queue async callers before entering the shared blocking pool so cold
/// selectors cannot occupy all the threads needed for database I/O.
pub(crate) async fn offload<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, tokio::task::JoinError> {
    static SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(16);
    let slot = SLOTS.acquire().await.expect("blocking queue stays open");
    tokio::task::spawn_blocking(move || {
        let _slot = slot;
        work()
    })
    .await
}
