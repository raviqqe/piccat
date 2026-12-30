//! A graceful shutdown.

use core::{
    error::Error,
    future::pending,
    pin::{Pin, pin},
    time::Duration,
};
use futures::future::{Either, select};
use tokio::{select, time::timeout};
use tokio_util::sync::CancellationToken;
use tracing::{error, warn};

const SERVER_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

/// Runs a server and jobs until a shutdown.
pub async fn run_until_shutdown(
    server: impl Future<Output = Result<(), Box<dyn Error>>>,
    order_result_job: impl Future<Output = Result<(), Box<dyn Error>>>,
    jobs: impl Future<Output = Result<(), Box<dyn Error>>>,
    submissions: impl Future<Output = ()>,
    signal: impl Future<Output = ()>,
    shutdown: CancellationToken,
    stream_shutdown: CancellationToken,
) -> Result<(), Box<dyn Error>> {
    let mut server = pin!(server);
    let mut order_result_job = pin!(order_result_job);
    let mut server_running = true;
    let mut order_result_job_running = true;

    let result = select! {
        result = &mut server => {
            server_running = false;
            result
        }
        result = &mut order_result_job => {
            order_result_job_running = false;
            result
        }
        result = jobs => result,
        () = signal => Ok(()),
    };

    shutdown.cancel();

    let submissions = async {
        submissions.await;
        stream_shutdown.cancel();
    };

    select! {
        () = async {
            if server_running {
                shut_down_server(server, pin!(submissions)).await;
            } else {
                submissions.await;
            }
        } => {}
        () = async {
            if order_result_job_running && let Err(error) = order_result_job.await {
                error!(%error, "order result job failed on shutdown");
            }

            pending().await
        } => {}
    }

    result
}

async fn shut_down_server(
    server: Pin<&mut impl Future<Output = Result<(), Box<dyn Error>>>>,
    submissions: Pin<&mut impl Future<Output = ()>>,
) {
    let result = match select(server, submissions).await {
        Either::Left((result, submissions)) => {
            submissions.await;
            result
        }
        Either::Right(((), server)) => timeout(SERVER_SHUTDOWN_TIMEOUT, server)
            .await
            .unwrap_or_else(|_| {
                warn!("server shutdown timed out");

                Ok(())
            }),
    };

    if let Err(error) = result {
        error!(%error, "server failed on shutdown");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::{cell::Cell, future::ready};
    use tokio::time::{Instant, sleep};

    const SUBMISSION_DURATION: Duration = Duration::from_secs(20);

    async fn wait_for_submissions() {
        sleep(SUBMISSION_DURATION).await;
    }

    #[tokio::test(start_paused = true)]
    async fn send_response_of_ongoing_submission() {
        let shutdown = CancellationToken::new();
        let responded = Cell::new(false);

        run_until_shutdown(
            async {
                shutdown.cancelled().await;
                sleep(SUBMISSION_DURATION + Duration::from_secs(1)).await;
                responded.set(true);

                Ok(())
            },
            pending(),
            pending(),
            wait_for_submissions(),
            ready(()),
            shutdown.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();

        assert!(responded.get());
    }

    #[tokio::test(start_paused = true)]
    async fn wait_for_submissions_after_server() {
        let start = Instant::now();

        run_until_shutdown(
            ready(Ok(())),
            pending(),
            pending(),
            wait_for_submissions(),
            pending(),
            CancellationToken::new(),
            CancellationToken::new(),
        )
        .await
        .unwrap();

        assert!(start.elapsed() >= SUBMISSION_DURATION);
    }

    #[tokio::test(start_paused = true)]
    async fn stop_server_with_open_stream() {
        for (submissions, duration) in [
            (Either::Left(ready(())), SERVER_SHUTDOWN_TIMEOUT),
            (
                Either::Right(wait_for_submissions()),
                SUBMISSION_DURATION + SERVER_SHUTDOWN_TIMEOUT,
            ),
        ] {
            let start = Instant::now();

            run_until_shutdown(
                pending(),
                pending(),
                pending(),
                submissions,
                ready(()),
                CancellationToken::new(),
                CancellationToken::new(),
            )
            .await
            .unwrap();

            assert_eq!(start.elapsed().as_secs(), duration.as_secs());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn end_streams_after_submissions() {
        let stream_shutdown = CancellationToken::new();
        let start = Instant::now();

        run_until_shutdown(
            async {
                stream_shutdown.cancelled().await;

                Ok(())
            },
            pending(),
            pending(),
            wait_for_submissions(),
            ready(()),
            CancellationToken::new(),
            stream_shutdown.clone(),
        )
        .await
        .unwrap();

        assert_eq!(start.elapsed().as_secs(), SUBMISSION_DURATION.as_secs());
    }

    #[tokio::test(start_paused = true)]
    async fn process_order_results_until_submissions_finish() {
        for (jobs, signal) in [
            (Either::Left(pending()), Either::Left(ready(()))),
            (
                Either::Right(ready(Err("job failed".into()))),
                Either::Right(pending()),
            ),
        ] {
            let processed = Cell::new(false);
            let failed = matches!(jobs, Either::Right(_));

            let result = run_until_shutdown(
                pending(),
                async {
                    sleep(SUBMISSION_DURATION / 2).await;
                    processed.set(true);

                    pending().await
                },
                jobs,
                wait_for_submissions(),
                signal,
                CancellationToken::new(),
                CancellationToken::new(),
            )
            .await;

            assert_eq!(result.is_err(), failed);
            assert!(processed.get());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn wait_for_submissions_after_order_result_job_failure() {
        for delay in [Duration::ZERO, SUBMISSION_DURATION / 2] {
            let start = Instant::now();

            let result = run_until_shutdown(
                pending(),
                async {
                    sleep(delay).await;

                    Err("stream ended".into())
                },
                pending(),
                wait_for_submissions(),
                sleep(Duration::from_secs(1)),
                CancellationToken::new(),
                CancellationToken::new(),
            )
            .await;

            assert_eq!(result.is_err(), delay.is_zero());
            assert!(start.elapsed() >= SUBMISSION_DURATION);
        }
    }
}
