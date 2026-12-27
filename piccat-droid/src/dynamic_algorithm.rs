//! A dynamic algorithm.

use crate::{Algorithm, AlgorithmError, AlgorithmInput, AlgorithmOutput, TargetPosition};
use any_fn::r#fn;
use core::cell::RefCell;
use jiff::Timestamp;
use piccat_core::Bar;
use rust_decimal::Decimal;
use stak::{engine::Engine, module::UniversalModule};

const HEAP_SIZE: usize = 1 << 18;

/// A dynamic algorithm.
pub struct DynamicAlgorithm {
    name: String,
    module: &'static UniversalModule,
}

impl DynamicAlgorithm {
    /// Creates an algorithm.
    pub const fn new(name: String, module: &'static UniversalModule) -> Self {
        Self { name, module }
    }
}

impl Algorithm for DynamicAlgorithm {
    fn name(&self) -> &str {
        &self.name
    }

    fn run(&self, input: &AlgorithmInput) -> Result<AlgorithmOutput, AlgorithmError> {
        let bars = input
            .bars()
            .iter()
            .map(AlgorithmBar::try_from)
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
                (
                    "set-target-position!",
                    r#fn(|quantity: f64, rationale: String| {
                        state.borrow_mut().target_position = Some((quantity, rationale));
                    }),
                ),
                (
                    "log",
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
                    // TODO Handle conversion inside the native function?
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

// TODO Split this into its own module.
#[derive(Default)]
struct State {
    target_position: Option<(f64, String)>,
    logs: Vec<String>,
    error: Option<AlgorithmError>,
}

// TODO Split this into its own module.
struct AlgorithmBar {
    opened_at: i64,
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    volume: u64,
    trade_count: u32,
}

// TODO Make data conversion on demand?
impl TryFrom<&Bar> for AlgorithmBar {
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
    // TODO How can `time.subsec_nanosecond()` be negative?
    time.as_second() - i64::from(time.subsec_nanosecond() < 0)
}

// TODO Return a `Result` from the function?
fn bar_field<'a, T: Default + 'a>(
    bars: &'a [AlgorithmBar],
    state: &'a RefCell<State>,
    field: fn(&AlgorithmBar) -> T,
) -> impl FnMut(i64) -> T + 'a {
    // TODO Let Stak Scheme handle conversion errors of the domain.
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
        include_module!("dynamic_algorithm/test/bar_index.scm");
    static EMPTY_MODULE: UniversalModule = include_module!("dynamic_algorithm/test/empty.scm");
    static ERROR_MODULE: UniversalModule = include_module!("dynamic_algorithm/test/error.scm");
    static INPUT_MODULE: UniversalModule = include_module!("dynamic_algorithm/test/input.scm");
    static LOG_MODULE: UniversalModule = include_module!("dynamic_algorithm/test/log.scm");
    static TARGET_POSITION_MODULE: UniversalModule =
        include_module!("dynamic_algorithm/test/target_position.scm");
    static TARGET_POSITIONS_MODULE: UniversalModule =
        include_module!("dynamic_algorithm/test/target_positions.scm");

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
        DynamicAlgorithm::new("test".into(), module).run(&sample_input())
    }

    #[test]
    fn return_name() {
        assert_eq!(
            DynamicAlgorithm::new("foo".into(), &EMPTY_MODULE).name(),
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
            DynamicAlgorithm::new("test".into(), &INPUT_MODULE).run(&AlgorithmInput::new(
                Duration::from_mins(1),
                vec![],
                Position::new(Decimal::ZERO, Decimal::ZERO),
                Decimal::ZERO,
            )),
            Err(AlgorithmError::BarIndex(-1))
        ));
    }
}
