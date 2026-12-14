//! Decimal values in Scheme.

use super::State;
use crate::AlgorithmError;
use core::cell::RefCell;
use num_bigint::BigInt;
use num_integer::Integer;
use rust_decimal::Decimal;

#[derive(Clone, Default)]
pub(super) struct SchemeDecimal {
    value: Decimal,
}

impl From<Decimal> for SchemeDecimal {
    fn from(value: Decimal) -> Self {
        Self { value }
    }
}

impl SchemeDecimal {
    pub(super) fn greater_than(self, other: Self) -> bool {
        self.value > other.value
    }

    pub(super) fn format(self) -> String {
        self.value.normalize().to_string()
    }
}

fn units(value: Decimal) -> BigInt {
    BigInt::from(value.mantissa()) * BigInt::from(10).pow(Decimal::MAX_SCALE - value.scale())
}

fn decimal(mantissa: BigInt, scale: u32) -> Option<Decimal> {
    Decimal::try_from_i128_with_scale(mantissa.try_into().ok()?, scale).ok()
}

fn exact(mut mantissa: BigInt, mut scale: u32) -> Option<Decimal> {
    while scale > 0 && mantissa.is_multiple_of(&BigInt::from(10)) {
        mantissa /= 10;
        scale -= 1;
    }

    decimal(mantissa, scale)
}

pub(super) fn add(left: Decimal, right: Decimal) -> Option<Decimal> {
    exact(units(left) + units(right), Decimal::MAX_SCALE)
}

pub(super) fn subtract(left: Decimal, right: Decimal) -> Option<Decimal> {
    exact(units(left) - units(right), Decimal::MAX_SCALE)
}

pub(super) fn multiply(left: Decimal, right: Decimal) -> Option<Decimal> {
    exact(
        BigInt::from(left.mantissa()) * right.mantissa(),
        left.scale() + right.scale(),
    )
}

pub(super) fn arithmetic(
    state: &RefCell<State>,
    operation: fn(Decimal, Decimal) -> Option<Decimal>,
) -> impl Fn(SchemeDecimal, SchemeDecimal) -> SchemeDecimal + '_ {
    move |left, right| {
        operation(left.value, right.value)
            .map(SchemeDecimal::from)
            .unwrap_or_else(|| fail(state, AlgorithmError::DecimalOverflow))
    }
}

pub(super) fn divide(
    state: &RefCell<State>,
) -> impl Fn(SchemeDecimal, SchemeDecimal) -> SchemeDecimal + '_ {
    move |left, right| {
        if right.value.is_zero() {
            return fail(state, AlgorithmError::DivisionByZero);
        }

        left.value
            .checked_div(right.value)
            .map(SchemeDecimal::from)
            .unwrap_or_else(|| fail(state, AlgorithmError::DecimalOverflow))
    }
}

fn fail(state: &RefCell<State>, error: AlgorithmError) -> SchemeDecimal {
    state.borrow_mut().error.get_or_insert(error);
    SchemeDecimal::default()
}
