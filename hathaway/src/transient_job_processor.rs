//! A transient job processor.

mod error;

pub use self::error::TransientJobError;
use core::{error::Error, future::Future};
use futures::stream::{FuturesUnordered, StreamExt};
use tokio::{
    select, spawn,
    sync::{
        Mutex,
        mpsc::{self, UnboundedReceiver, UnboundedSender},
    },
    task::JoinHandle,
};

type Job = JoinHandle<Result<(), String>>;

/// A transient job processor.
pub struct TransientJobProcessor {
    sender: UnboundedSender<Job>,
    receiver: Mutex<UnboundedReceiver<Job>>,
}

impl TransientJobProcessor {
    /// Creates a job processor.
    pub fn new() -> Self {
        let (sender, receiver) = mpsc::unbounded_channel();

        Self {
            sender,
            receiver: Mutex::new(receiver),
        }
    }

    /// Spawns a job.
    pub fn spawn(
        &self,
        future: impl Future<Output = Result<(), impl Error + 'static>> + Send + 'static,
    ) -> Result<(), TransientJobError> {
        Ok(self.sender.send(spawn(async move {
            future.await.map_err(|error| error.to_string())
        }))?)
    }

    /// Waits for jobs.
    pub async fn run(&self) -> Result<(), TransientJobError> {
        let mut receiver = self.receiver.lock().await;
        let mut futures = FuturesUnordered::<Job>::default();

        loop {
            select! {
                Some(result) = futures.next() => {
                    match result {
                        Ok(Ok(())) => {}
                        Ok(Err(error)) => {
                            return Err(TransientJobError::Failed(error));
                        }
                        Err(error) => {
                            return Err(TransientJobError::Panic(error.to_string()));
                        }
                    }
                }
                Some(handle) = receiver.recv() => futures.push(handle),
            }
        }
    }
}

impl Default for TransientJobProcessor {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::sync::Arc;
    use core::{
        convert::Infallible,
        fmt::{self, Display, Formatter},
        time::Duration,
    };
    use tokio::{task::yield_now, time::timeout};

    #[derive(Debug)]
    struct TestError(&'static str);

    impl Display for TestError {
        fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
            formatter.write_str(self.0)
        }
    }

    impl Error for TestError {}

    async fn ok_job() -> Result<(), Infallible> {
        Ok(())
    }

    async fn panicking_job() -> Result<(), Infallible> {
        panic!("test panic")
    }

    async fn failing_job() -> Result<(), TestError> {
        Err(TestError("boom"))
    }

    fn pending_job() -> impl Future<Output = Result<(), Infallible>> + Send + 'static {
        futures::future::pending()
    }

    #[tokio::test]
    async fn detect_failed_job() {
        let processor = TransientJobProcessor::new();
        processor.spawn(failing_job()).unwrap();

        assert_eq!(
            processor.run().await.unwrap_err(),
            TransientJobError::Failed("boom".into()),
        );
    }

    #[tokio::test]
    async fn detect_panic_job() {
        let processor = TransientJobProcessor::new();
        processor.spawn(panicking_job()).unwrap();

        assert!(matches!(
            processor.run().await.unwrap_err(),
            TransientJobError::Panic(_),
        ));
    }

    #[tokio::test]
    async fn ignore_completed_job() {
        let processor = TransientJobProcessor::new();
        processor.spawn(ok_job()).unwrap();

        assert!(
            timeout(Duration::from_millis(100), processor.run())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn detect_first_failure_among_pending() {
        let processor = TransientJobProcessor::new();
        processor.spawn(pending_job()).unwrap();
        processor.spawn(failing_job()).unwrap();
        processor.spawn(pending_job()).unwrap();

        assert_eq!(
            processor.run().await.unwrap_err(),
            TransientJobError::Failed("boom".into()),
        );
    }

    #[tokio::test]
    async fn detect_dynamically_added_failed_job() {
        let processor = Arc::new(TransientJobProcessor::new());
        let spawner = processor.clone();

        let handle = spawn(async move { processor.run().await });

        yield_now().await;

        spawner.spawn(failing_job()).unwrap();

        assert_eq!(
            handle.await.unwrap().unwrap_err(),
            TransientJobError::Failed("boom".into()),
        );
    }
}
