//! Static algorithms.

use crate::SchemeAlgorithm;
use stak::{include_module, module::UniversalModule};

static ALGORITHMS: [(&str, UniversalModule); 1] = [(
    "moving_average_crossover",
    include_module!("static_algorithm/moving_average_crossover.scm"),
)];

/// Returns a static algorithm built into a service.
pub fn static_algorithm(name: &str) -> Option<SchemeAlgorithm> {
    ALGORITHMS
        .iter()
        .find(|(algorithm_name, _)| *algorithm_name == name)
        .map(|(name, module)| SchemeAlgorithm::new((*name).into(), module))
}

/// Returns names of static algorithms.
pub fn static_algorithm_names() -> impl Iterator<Item = &'static str> {
    ALGORITHMS.iter().map(|(name, _)| *name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Algorithm, AlgorithmInput, AlgorithmOutput, TargetPosition,
        test::{bar, carry_forward_bar},
    };
    use core::time::Duration;
    use piccat_core::{Bar, Position};
    use rust_decimal::Decimal;

    fn input(bars: Vec<Bar>) -> AlgorithmInput {
        AlgorithmInput::new(
            Duration::from_mins(1),
            bars,
            Position::new(Decimal::ZERO, Decimal::ZERO),
            Decimal::new(10_000, 0),
        )
    }

    #[test]
    fn find_algorithm() {
        assert_eq!(
            static_algorithm("moving_average_crossover").unwrap().name(),
            "moving_average_crossover"
        );
    }

    #[test]
    fn find_no_unknown_algorithm() {
        assert!(static_algorithm("unknown").is_none());
    }

    #[test]
    fn list_algorithm_names() {
        assert_eq!(
            static_algorithm_names().collect::<Vec<_>>(),
            ["moving_average_crossover"]
        );
    }

    #[test]
    fn run_algorithms_without_bars() {
        for name in static_algorithm_names() {
            static_algorithm(name).unwrap().run(&input(vec![])).unwrap();
        }
    }

    mod moving_average_crossover {
        use super::*;

        fn run(closes: impl IntoIterator<Item = impl Into<Decimal>>) -> AlgorithmOutput {
            run_bars(
                closes
                    .into_iter()
                    .zip(0..)
                    .map(|(close, minute)| bar(minute, close.into()))
                    .collect(),
            )
        }

        fn run_bars(bars: Vec<Bar>) -> AlgorithmOutput {
            static_algorithm("moving_average_crossover")
                .unwrap()
                .run(&input(bars))
                .unwrap()
        }

        #[test]
        fn hold_with_insufficient_bars() {
            assert_eq!(run(100..129), AlgorithmOutput::default());
        }

        #[test]
        fn buy_in_uptrend() {
            assert_eq!(
                run(100..130).target_position(),
                Some(&TargetPosition::new(
                    Decimal::ONE,
                    "fast moving average above slow one".into()
                )),
            );
        }

        #[test]
        fn sell_in_downtrend() {
            assert_eq!(
                run((100..130).rev()).target_position(),
                Some(&TargetPosition::new(
                    Decimal::ZERO,
                    "fast moving average not above slow one".into()
                )),
            );
        }

        #[test]
        fn sell_in_flat_market() {
            assert_eq!(
                run([100; 30]).target_position().unwrap().quantity(),
                Decimal::ZERO,
            );
        }

        #[test]
        fn sell_in_flat_market_with_fractional_prices() {
            assert_eq!(
                run([Decimal::new(12_345, 2); 30])
                    .target_position()
                    .unwrap()
                    .quantity(),
                Decimal::ZERO,
            );
        }

        #[test]
        fn sell_with_equal_moving_averages() {
            assert_eq!(
                run([Decimal::new(10_002, 2); 20]
                    .into_iter()
                    .chain([Decimal::new(10_003, 2); 5])
                    .chain([Decimal::new(10_001, 2); 5]))
                .target_position()
                .unwrap()
                .quantity(),
                Decimal::ZERO,
            );
        }

        #[test]
        fn buy_after_one_cent_rise() {
            assert_eq!(
                run([Decimal::new(10_002, 2); 29]
                    .into_iter()
                    .chain([Decimal::new(10_003, 2)]))
                .target_position()
                .unwrap()
                .quantity(),
                Decimal::ONE,
            );
        }

        #[test]
        fn sell_after_one_cent_drop() {
            assert_eq!(
                run([Decimal::new(10_002, 2); 29]
                    .into_iter()
                    .chain([Decimal::new(10_001, 2)]))
                .target_position()
                .unwrap()
                .quantity(),
                Decimal::ZERO,
            );
        }

        #[test]
        fn compare_before_rounding_moving_averages() {
            let step = Decimal::new(1, 28);

            for price in [Decimal::ONE, Decimal::new(1, 1)] {
                for (last, quantity) in
                    [(price + step, Decimal::ONE), (price - step, Decimal::ZERO)]
                {
                    let output = run([price; 29].into_iter().chain([last]));

                    assert_eq!(output.target_position().unwrap().quantity(), quantity);
                    assert_eq!(
                        output.logs(),
                        [format!(
                            "fast moving average: {price}, slow moving average: {price}"
                        )],
                    );
                }
            }
        }

        #[test]
        fn sell_with_equal_averages_of_high_precision_prices() {
            let step = Decimal::new(1, 28);

            assert_eq!(
                run([Decimal::ONE; 28]
                    .into_iter()
                    .chain([Decimal::ONE + step, Decimal::ONE - step]))
                .target_position()
                .unwrap()
                .quantity(),
                Decimal::ZERO,
            );
        }

        #[test]
        fn use_latest_bars() {
            assert_eq!(
                run((100..130).rev().chain(100..130))
                    .target_position()
                    .unwrap()
                    .quantity(),
                Decimal::ONE,
            );
        }

        #[test]
        fn hold_with_insufficient_traded_bars() {
            assert_eq!(
                run_bars(
                    (0..10)
                        .map(|minute| bar(minute, Decimal::new(100, 0)))
                        .chain(
                            (10..60).map(|minute| carry_forward_bar(minute, Decimal::new(100, 0)))
                        )
                        .collect()
                ),
                AlgorithmOutput::default()
            );
        }

        #[test]
        fn ignore_carry_forward_bars() {
            assert_eq!(
                run_bars(
                    (0..15)
                        .map(|minute| bar(minute, Decimal::from(100 + minute)))
                        .chain(
                            (15..55).map(|minute| carry_forward_bar(minute, Decimal::new(114, 0)))
                        )
                        .chain((55..70).map(|minute| bar(minute, Decimal::from(60 + minute))))
                        .collect()
                )
                .logs(),
                ["fast moving average: 124.5, slow moving average: 114.5"],
            );
        }

        #[test]
        fn log_moving_averages() {
            assert_eq!(
                run(100..130).logs(),
                ["fast moving average: 124.5, slow moving average: 114.5"],
            );
        }
    }
}
