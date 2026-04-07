//! A job processor.

mod error;

pub use self::error::JobProcessorError;
use core::future::Future;
use futures::stream::{FuturesUnordered, StreamExt};
use tokio::{
    select, spawn,
    sync::{
        Mutex,
        mpsc::{self, UnboundedReceiver, UnboundedSender},
    },
    task::JoinHandle,
};

/// A job processor.
pub struct JobProcessor {
    sender: UnboundedSender<JoinHandle<()>>,
    receiver: Mutex<UnboundedReceiver<JoinHandle<()>>>,
}

impl JobProcessor {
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
        future: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), JobProcessorError> {
        Ok(self.sender.send(spawn(future))?)
    }

    /// Waits until any job completes or panics.
    pub async fn run(&self) -> Result<(), JobProcessorError> {
        let mut receiver = self.receiver.lock().await;
        let mut futures = FuturesUnordered::<JoinHandle<_>>::default();

        loop {
            select! {
                Some(result) = futures.next() => {
                    return Err(match result {
                        Ok(()) => {
                            JobProcessorError::Completed
                        }
                        Err(error) => {
                            JobProcessorError::Panic(error.to_string())
                        }
                    });
                }
                Some(handle) = receiver.recv() => {
                    futures.push(handle);
                }
            }
        }
    }
}

impl Default for JobProcessor {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::sync::Arc;
    use tokio::task::yield_now;

    #[tokio::test]
    async fn detect_completed_job() {
        let processor = JobProcessor::new();
        processor.spawn(async {}).unwrap();

        assert_eq!(
            processor.run().await.unwrap_err(),
            JobProcessorError::Completed,
        );
    }

    #[tokio::test]
    async fn detect_panic_job() {
        let processor = JobProcessor::new();
        processor.spawn(async { panic!("test panic") }).unwrap();

        assert!(matches!(
            processor.run().await.unwrap_err(),
            JobProcessorError::Panic(_),
        ));
    }

    #[tokio::test]
    async fn detect_first_completed_among_multiple() {
        let processor = JobProcessor::new();
        processor.spawn(futures::future::pending()).unwrap();
        processor.spawn(async {}).unwrap();
        processor.spawn(futures::future::pending()).unwrap();

        assert_eq!(
            processor.run().await.unwrap_err(),
            JobProcessorError::Completed,
        );
    }

    #[tokio::test]
    async fn detect_dynamically_added_job() {
        let processor = Arc::new(JobProcessor::new());
        let spawner = processor.clone();

        let handle = spawn(async move { processor.run().await });

        yield_now().await;

        spawner.spawn(async {}).unwrap();

        assert_eq!(
            handle.await.unwrap().unwrap_err(),
            JobProcessorError::Completed,
        );
    }
}
