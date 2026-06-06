use backoff::{ExponentialBackoff, ExponentialBackoffBuilder};
use core::time::Duration;

const MAX_ELAPSED_TIME: Duration = Duration::from_mins(5);
const RANDOMIZATION_FACTOR: f64 = 0.5;

/// A retry configuration for the OpenAI API.
#[derive(Clone, Debug, PartialEq)]
pub struct OpenaiRetryConfig {
    initial_interval: Duration,
    max_interval: Duration,
    multiplier: f64,
}

impl OpenaiRetryConfig {
    /// Creates a retry configuration.
    pub const fn new(initial_interval: Duration, max_interval: Duration, multiplier: f64) -> Self {
        Self {
            initial_interval,
            max_interval,
            multiplier,
        }
    }
}

impl From<OpenaiRetryConfig> for ExponentialBackoff {
    fn from(config: OpenaiRetryConfig) -> Self {
        ExponentialBackoffBuilder::new()
            .with_initial_interval(config.initial_interval)
            .with_max_interval(config.max_interval)
            .with_max_elapsed_time(Some(MAX_ELAPSED_TIME))
            .with_multiplier(config.multiplier)
            .with_randomization_factor(RANDOMIZATION_FACTOR)
            .build()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pretty_assertions::assert_eq;

    #[test]
    fn build_backoff() {
        let backoff = ExponentialBackoff::from(OpenaiRetryConfig::new(
            Duration::from_millis(500),
            Duration::from_secs(60),
            1.5,
        ));

        assert_eq!(backoff.initial_interval, Duration::from_millis(500));
        assert_eq!(backoff.max_interval, Duration::from_secs(60));
        assert_eq!(backoff.max_elapsed_time, Some(Duration::from_mins(5)));
        assert_eq!(backoff.multiplier, 1.5);
        assert_eq!(backoff.randomization_factor, 0.5);
    }
}
