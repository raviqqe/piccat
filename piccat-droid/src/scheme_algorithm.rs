//! An algorithm in Scheme.

mod decimal;

use self::decimal::{DecimalSum, SchemeDecimal};
use crate::{Algorithm, AlgorithmError, AlgorithmInput, AlgorithmOutput, TargetPosition};
use any_fn::r#fn;
use core::cell::RefCell;
use jiff::Timestamp;
use piccat_core::Bar;
use rust_decimal::Decimal;
use stak::{engine::Engine, module::UniversalModule};

const HEAP_SIZE: usize = 1 << 18;

/// An algorithm in Stak Scheme.
///
/// A Scheme program reads its inputs and records its outputs through procedures of the
/// `(stak rust)` library. See the README for the procedures.
pub struct SchemeAlgorithm {
    name: String,
    module: &'static UniversalModule,
}

impl SchemeAlgorithm {
    /// Creates an algorithm.
    pub const fn new(name: String, module: &'static UniversalModule) -> Self {
        Self { name, module }
    }
}

impl Algorithm for SchemeAlgorithm {
    fn name(&self) -> &str {
        &self.name
    }

    fn run(&self, input: &AlgorithmInput) -> Result<AlgorithmOutput, AlgorithmError> {
        let bars = input
            .bars()
            .iter()
            .map(SchemeBar::try_from)
            .collect::<Result<Vec<_>, _>>()?;
        let position_quantity = f64::try_from(input.position().quantity())?;
        let position_average_cost = f64::try_from(input.position().average_cost())?;
        let cash = f64::try_from(input.cash())?;
        let state = RefCell::new(State::default());

        let result = Engine::new(
            vec![Default::default(); HEAP_SIZE].as_mut_slice(),
            &mut [
                ("bar-count", r#fn(|| bars.len())),
                (
                    "bar-opened-at",
                    r#fn(bar_field(&bars, &state, |bar| bar.opened_at)),
                ),
                ("bar-open", r#fn(bar_field(&bars, &state, |bar| bar.open))),
                ("bar-high", r#fn(bar_field(&bars, &state, |bar| bar.high))),
                ("bar-low", r#fn(bar_field(&bars, &state, |bar| bar.low))),
                ("bar-close", r#fn(bar_field(&bars, &state, |bar| bar.close))),
                (
                    "droid-bar-close-decimal",
                    r#fn(bar_field(input.bars(), &state, |bar| {
                        SchemeDecimal::from(bar.close())
                    })),
                ),
                (
                    "bar-volume",
                    r#fn(bar_field(&bars, &state, |bar| bar.volume)),
                ),
                (
                    "bar-trade-count",
                    r#fn(bar_field(&bars, &state, |bar| bar.trade_count)),
                ),
                ("bar-interval", r#fn(|| input.bar_interval().as_secs_f64())),
                ("position-quantity", r#fn(|| position_quantity)),
                ("position-average-cost", r#fn(|| position_average_cost)),
                ("cash", r#fn(|| cash)),
                ("decimal+", r#fn(decimal::arithmetic(&state, decimal::add))),
                (
                    "decimal-",
                    r#fn(decimal::arithmetic(&state, decimal::subtract)),
                ),
                (
                    "decimal*",
                    r#fn(decimal::arithmetic(&state, decimal::multiply)),
                ),
                ("decimal/", r#fn(decimal::divide(&state))),
                ("decimal>?", r#fn(SchemeDecimal::greater_than)),
                ("decimal->string", r#fn(SchemeDecimal::format)),
                ("droid-decimal-sum", r#fn(DecimalSum::default)),
                ("droid-decimal-add", r#fn(DecimalSum::add)),
                (
                    "droid-decimal-mean",
                    r#fn(|sum: DecimalSum| sum.mean(&state)),
                ),
                (
                    "set-target-position!",
                    r#fn(|quantity: f64, rationale: String| {
                        state.borrow_mut().target_position = Some((quantity, rationale));
                    }),
                ),
                (
                    "log!",
                    r#fn(|message: String| state.borrow_mut().logs.push(message)),
                ),
            ],
        )?
        .run(self.module);
        let state = state.into_inner();

        if let Some(error) = state.error {
            return Err(error);
        }

        result?;

        Ok(AlgorithmOutput::new(
            state
                .target_position
                .map(|(quantity, rationale)| {
                    Ok::<_, AlgorithmError>(TargetPosition::new(
                        Decimal::try_from(quantity)?,
                        rationale,
                    ))
                })
                .transpose()?,
            state.logs,
        ))
    }
}

#[derive(Default)]
struct State {
    target_position: Option<(f64, String)>,
    logs: Vec<String>,
    error: Option<AlgorithmError>,
}

struct SchemeBar {
    opened_at: i64,
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    volume: u64,
    trade_count: u32,
}

impl TryFrom<&Bar> for SchemeBar {
    type Error = AlgorithmError;

    fn try_from(bar: &Bar) -> Result<Self, Self::Error> {
        Ok(Self {
            opened_at: unix_seconds(bar.opened_at()),
            open: bar.open().try_into()?,
            high: bar.high().try_into()?,
            low: bar.low().try_into()?,
            close: bar.close().try_into()?,
            volume: bar.volume(),
            trade_count: bar.trade_count(),
        })
    }
}

fn unix_seconds(time: Timestamp) -> i64 {
    time.as_second() - i64::from(time.subsec_nanosecond() < 0)
}

fn bar_field<'a, B, T: Default + 'a>(
    bars: &'a [B],
    state: &'a RefCell<State>,
    field: fn(&B) -> T,
) -> impl FnMut(i64) -> T + 'a {
    move |index| {
        usize::try_from(index)
            .ok()
            .and_then(|index| bars.get(index))
            .map(field)
            .unwrap_or_else(|| {
                state
                    .borrow_mut()
                    .error
                    .get_or_insert(AlgorithmError::BarIndex(index));
                T::default()
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::time::Duration;
    use piccat_core::Position;
    use pretty_assertions::assert_eq;
    use stak::include_module;

    static BAR_INDEX_MODULE: UniversalModule =
        include_module!("scheme_algorithm/test/bar_index.scm");
    static DECIMAL_MODULE: UniversalModule = include_module!("scheme_algorithm/test/decimal.scm");
    static DECIMAL_DIVIDE_MODULE: UniversalModule =
        include_module!("scheme_algorithm/test/decimal_divide.scm");
    static DECIMAL_IMPROPER_LIST_MODULE: UniversalModule =
        include_module!("scheme_algorithm/test/decimal_improper_list.scm");
    static DECIMAL_INDEX_MODULE: UniversalModule =
        include_module!("scheme_algorithm/test/decimal_index.scm");
    static DECIMAL_INVALID_VALUE_MODULE: UniversalModule =
        include_module!("scheme_algorithm/test/decimal_invalid_value.scm");
    static DECIMAL_MEAN_MODULE: UniversalModule =
        include_module!("scheme_algorithm/test/decimal_mean.scm");
    static EMPTY_MODULE: UniversalModule = include_module!("scheme_algorithm/test/empty.scm");
    static ERROR_MODULE: UniversalModule = include_module!("scheme_algorithm/test/error.scm");
    static INPUT_MODULE: UniversalModule = include_module!("scheme_algorithm/test/input.scm");
    static LOG_MODULE: UniversalModule = include_module!("scheme_algorithm/test/log.scm");
    static TARGET_POSITION_MODULE: UniversalModule =
        include_module!("scheme_algorithm/test/target_position.scm");
    static TARGET_POSITIONS_MODULE: UniversalModule =
        include_module!("scheme_algorithm/test/target_positions.scm");

    fn sample_input() -> AlgorithmInput {
        AlgorithmInput::new(
            Duration::from_mins(1),
            vec![
                Bar::new(
                    Duration::from_mins(1),
                    "2026-10-15T14:30:00Z".parse().unwrap(),
                    Decimal::new(10025, 2),
                    Decimal::new(10150, 2),
                    Decimal::new(9975, 2),
                    Decimal::new(10100, 2),
                    1_000,
                    42,
                    Decimal::new(10075, 2),
                ),
                Bar::new(
                    Duration::from_mins(1),
                    "2026-10-15T14:31:00Z".parse().unwrap(),
                    Decimal::new(10100, 2),
                    Decimal::new(10200, 2),
                    Decimal::new(10050, 2),
                    Decimal::new(10175, 2),
                    2_000,
                    84,
                    Decimal::new(10150, 2),
                ),
            ],
            Position::new(Decimal::new(10, 0), Decimal::new(9550, 2)),
            Decimal::new(500_000, 2),
        )
    }

    fn run(module: &'static UniversalModule) -> Result<AlgorithmOutput, AlgorithmError> {
        SchemeAlgorithm::new("test".into(), module).run(&sample_input())
    }

    #[test]
    fn return_name() {
        assert_eq!(
            SchemeAlgorithm::new("foo".into(), &EMPTY_MODULE).name(),
            "foo"
        );
    }

    #[test]
    fn run_empty_program() {
        assert_eq!(run(&EMPTY_MODULE).unwrap(), AlgorithmOutput::default());
    }

    #[test]
    fn read_inputs() {
        assert_eq!(
            run(&INPUT_MODULE).unwrap().logs(),
            [
                "2",
                "1792074660",
                "101",
                "102",
                "100.5",
                "101.75",
                "2000",
                "84",
                "60",
                "10",
                "95.5",
                "5000",
            ],
        );
    }

    mod decimal {
        use super::*;
        use crate::test::bar;
        use pretty_assertions::assert_eq;

        fn run_prices(
            module: &'static UniversalModule,
            closes: impl IntoIterator<Item = Decimal>,
        ) -> Result<AlgorithmOutput, AlgorithmError> {
            SchemeAlgorithm::new("test".into(), module).run(&AlgorithmInput::new(
                Duration::from_mins(1),
                (0..)
                    .zip(closes)
                    .map(|(minute, close)| bar(minute, close))
                    .collect(),
                Position::new(Decimal::ZERO, Decimal::ZERO),
                Decimal::ZERO,
            ))
        }

        #[test]
        fn calculate_with_decimal_prices() {
            assert_eq!(
                run_prices(&DECIMAL_MODULE, [Decimal::new(20, 2), Decimal::new(10, 2)])
                    .unwrap()
                    .logs(),
                ["0.2", "0.3", "0.1", "0.02", "2", "greater"],
            );
        }

        #[test]
        fn round_repeating_quotient() {
            assert_eq!(
                run_prices(&DECIMAL_MODULE, [Decimal::ONE, Decimal::from(3)])
                    .unwrap()
                    .logs(),
                [
                    "1",
                    "4",
                    "-2",
                    "3",
                    "0.3333333333333333333333333333",
                    "not greater"
                ],
            );
        }

        #[test]
        fn preserve_a_single_close() {
            assert_eq!(
                run_prices(&DECIMAL_MEAN_MODULE, [Decimal::ONE + Decimal::new(1, 28)])
                    .unwrap()
                    .logs(),
                ["1.0000000000000000000000000001", "not greater"],
            );
        }

        #[test]
        fn average_without_overflowing_the_sum() {
            assert_eq!(
                run_prices(&DECIMAL_MEAN_MODULE, [Decimal::MAX; 2])
                    .unwrap()
                    .logs(),
                ["79228162514264337593543950335", "not greater"],
            );
        }

        #[test]
        fn compare_an_unrounded_mean() {
            assert_eq!(
                run_prices(
                    &DECIMAL_MEAN_MODULE,
                    [Decimal::ONE, Decimal::ONE + Decimal::new(1, 28)]
                )
                .unwrap()
                .logs(),
                ["1", "greater"],
            );
        }

        #[test]
        fn reject_empty_mean() {
            assert!(matches!(
                run_prices(&DECIMAL_MEAN_MODULE, []),
                Err(AlgorithmError::Engine(_))
            ));
        }

        #[test]
        fn reject_improper_list() {
            assert!(matches!(
                run(&DECIMAL_IMPROPER_LIST_MODULE),
                Err(AlgorithmError::Engine(_))
            ));
        }

        #[test]
        fn reject_non_decimal_element() {
            assert!(matches!(
                run(&DECIMAL_INVALID_VALUE_MODULE),
                Err(AlgorithmError::Engine(_))
            ));
        }

        #[test]
        fn fail_after_recording_outputs() {
            assert!(matches!(
                run_prices(&DECIMAL_MODULE, [Decimal::ONE, Decimal::ZERO]),
                Err(AlgorithmError::DivisionByZero)
            ));
        }

        #[test]
        fn preserve_the_first_error() {
            assert!(matches!(
                run_prices(&DECIMAL_MODULE, [Decimal::ONE]),
                Err(AlgorithmError::BarIndex(1))
            ));
        }

        #[test]
        fn reject_invalid_indices() {
            for index in [Decimal::NEGATIVE_ONE, Decimal::ONE, Decimal::new(5, 1)] {
                assert!(
                    SchemeAlgorithm::new("test".into(), &DECIMAL_INDEX_MODULE)
                        .run(&AlgorithmInput::new(
                            Duration::from_mins(1),
                            vec![bar(0, Decimal::ONE)],
                            Position::new(index, Decimal::ZERO),
                            Decimal::ZERO,
                        ))
                        .is_err()
                );
            }
        }

        #[test]
        fn reject_division_overflow() {
            assert!(matches!(
                run_prices(
                    &DECIMAL_DIVIDE_MODULE,
                    [Decimal::from(8), Decimal::new(1, 28)]
                ),
                Err(AlgorithmError::DecimalOverflow)
            ));
        }

        #[test]
        fn reject_unrepresentable_results() {
            for prices in [
                [Decimal::MAX, Decimal::ONE],
                [Decimal::MIN, Decimal::ONE],
                [Decimal::MAX / Decimal::TWO, Decimal::from(3)],
                [Decimal::new(1, 28), Decimal::new(1, 1)],
            ] {
                assert!(matches!(
                    run_prices(&DECIMAL_MODULE, prices),
                    Err(AlgorithmError::DecimalOverflow)
                ));
            }
        }
    }

    #[test]
    fn round_down_to_whole_seconds() {
        assert_eq!(unix_seconds(Timestamp::new(-1, -1).unwrap()), -2);
        assert_eq!(unix_seconds(Timestamp::new(-1, 0).unwrap()), -1);
        assert_eq!(unix_seconds(Timestamp::new(0, -1).unwrap()), -1);
        assert_eq!(unix_seconds(Timestamp::new(0, 1).unwrap()), 0);
    }

    #[test]
    fn set_target_position() {
        assert_eq!(
            run(&TARGET_POSITION_MODULE).unwrap(),
            AlgorithmOutput::new(
                Some(TargetPosition::new(Decimal::new(42, 0), "foo".into())),
                vec![],
            ),
        );
    }

    #[test]
    fn set_last_target_position() {
        assert_eq!(
            run(&TARGET_POSITIONS_MODULE)
                .unwrap()
                .target_position()
                .unwrap(),
            &TargetPosition::new(Decimal::new(2, 0), "bar".into()),
        );
    }

    #[test]
    fn log_messages() {
        assert_eq!(run(&LOG_MODULE).unwrap().logs(), ["foo", "bar"]);
    }

    #[test]
    fn fail_on_error() {
        assert!(matches!(run(&ERROR_MODULE), Err(AlgorithmError::Engine(_))));
    }

    #[test]
    fn fail_on_bar_index_out_of_range() {
        assert!(matches!(
            run(&BAR_INDEX_MODULE),
            Err(AlgorithmError::BarIndex(2))
        ));
    }

    #[test]
    fn fail_on_negative_bar_index() {
        assert!(matches!(
            SchemeAlgorithm::new("test".into(), &INPUT_MODULE).run(&AlgorithmInput::new(
                Duration::from_mins(1),
                vec![],
                Position::new(Decimal::ZERO, Decimal::ZERO),
                Decimal::ZERO,
            )),
            Err(AlgorithmError::BarIndex(-1))
        ));
    }
}
