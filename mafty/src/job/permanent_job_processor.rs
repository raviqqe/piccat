//! A permanent job processor.

use super::JobError;
use core::{error::Error, future::Future};
use futures::stream::{FuturesUnordered, StreamExt};
use tokio::{
    select, spawn,
    sync::{
        Mutex,
        mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
    },
    task::JoinHandle,
};

type Job = JoinHandle<Result<(), String>>;

/// A permanent job processor.
pub struct PermanentJobProcessor {
    sender: UnboundedSender<Job>,
    receiver: Mutex<UnboundedReceiver<Job>>,
}

impl PermanentJobProcessor {
    /// Creates a job processor.
    pub fn new() -> Self {
        let (sender, receiver) = unbounded_channel();

        Self {
            sender,
            receiver: Mutex::new(receiver),
        }
    }

    /// Spawns a job.
    pub fn spawn(
        &self,
        future: impl Future<Output = Result<(), impl Error>> + Send + 'static,
    ) -> Result<(), JobError> {
        Ok(self.sender.send(spawn(async move {
            future.await.map_err(|error| error.to_string())
        }))?)
    }

    /// Waits for jobs.
    pub async fn run(&self) -> Result<(), JobError> {
        let mut receiver = self.receiver.lock().await;
        let mut futures = FuturesUnordered::default();

        loop {
            select! {
                Some(handle) = receiver.recv() => futures.push(handle),
                Some(result) = futures.next() => {
                    return Err(match result? {
                        Ok(()) => JobError::Completed,
                        Err(error) => JobError::Job(error.to_string()),
                    });
                }
            }
        }
    }
}

impl Default for PermanentJobProcessor {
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
    };
    use tokio::task::yield_now;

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
    async fn detect_completed_job() {
        let processor = PermanentJobProcessor::new();
        processor.spawn(ok_job()).unwrap();

        assert_eq!(processor.run().await.unwrap_err(), JobError::Completed);
    }

    #[tokio::test]
    async fn detect_failed_job() {
        let processor = PermanentJobProcessor::new();
        processor.spawn(failing_job()).unwrap();

        assert_eq!(
            processor.run().await.unwrap_err(),
            JobError::Job("boom".into()),
        );
    }

    #[tokio::test]
    async fn detect_join_error() {
        let processor = PermanentJobProcessor::new();
        processor.spawn(panicking_job()).unwrap();

        assert!(matches!(
            processor.run().await.unwrap_err(),
            JobError::Join(_),
        ));
    }

    #[tokio::test]
    async fn detect_first_completed_among_multiple() {
        let processor = PermanentJobProcessor::new();
        processor.spawn(pending_job()).unwrap();
        processor.spawn(ok_job()).unwrap();
        processor.spawn(pending_job()).unwrap();

        assert_eq!(processor.run().await.unwrap_err(), JobError::Completed);
    }

    #[tokio::test]
    async fn detect_dynamically_added_job() {
        let processor = Arc::new(PermanentJobProcessor::new());
        let spawner = processor.clone();

        let handle = spawn(async move { processor.run().await });

        yield_now().await;

        spawner.spawn(ok_job()).unwrap();

        assert_eq!(handle.await.unwrap().unwrap_err(), JobError::Completed);
    }
}
