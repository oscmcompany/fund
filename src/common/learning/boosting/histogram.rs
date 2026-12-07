//! Weighted derivative sums and row counts per input and bin, held as exact integers so they combine in any grouping
//! and a sibling's histogram is its parent's minus the child's.

use std::num::NonZeroUsize;

use crate::common::learning::boosting::bins::{BINS, Code, Codes};
use crate::common::learning::loss::Derivatives;
use crate::common::learning::matrix::{Input, Weight};
use crate::common::monoid::Monoid;

/// Fixed-point scale for derivatives: 2^32, so a row's gradient is rounded to within 2^-33.
const SCALE: f64 = 4_294_967_296.0;
/// The largest derivative a row may carry, before and after its weight, 2^52, so a row's fixed-point value is at most
/// 2^84 and sums of fewer than 2^43 rows stay inside an `i128`.
const LIMIT: f64 = 4_503_599_627_370_496.0;

#[derive(Debug, Clone, Copy, PartialEq, thiserror::Error)]
#[error("a derivative of {value} at weight {} lies outside the ±2^52 a histogram holds", weight.get())]
pub struct DerivativeError {
    pub value: f64,
    pub weight: Weight,
}

/// The summed weighted derivatives, the summed weight and the number of a set of rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Statistics {
    gradient: i128,
    hessian: i128,
    weight: u128,
    rows: u64,
}

impl Statistics {
    /// One row's derivatives scaled by its weight; the derivative is rounded to fixed point before it is scaled, so
    /// a row at an integer weight holds exactly that many copies of the row at weight one.
    pub fn of(derivatives: Derivatives, weight: Weight) -> Result<Self, DerivativeError> {
        let (units, one) = (weight.units() as i128, Weight::ONE.units() as i128);
        let fixed = |value: f64| match value.abs() <= LIMIT && (value * weight.get()).abs() <= LIMIT
        {
            true => Ok(((value * SCALE).round() as i128 * units + one / 2).div_euclid(one)),
            false => Err(DerivativeError { value, weight }),
        };
        Ok(Self {
            gradient: fixed(derivatives.gradient)?,
            hessian: fixed(derivatives.hessian)?,
            weight: weight.units(),
            rows: 1,
        })
    }

    pub fn gradient(&self) -> f64 {
        self.gradient as f64 / SCALE
    }

    pub fn hessian(&self) -> f64 {
        self.hessian as f64 / SCALE
    }

    /// The rows' summed weight, which is their number when every weight is one.
    pub fn weight(&self) -> f64 {
        self.weight as f64 / Weight::ONE.units() as f64
    }

    /// Whether these rows reach `minimum` both counted at their weights and counted one apiece, so no few heavy rows
    /// stand in for many; compared in integer units, so the check is exact.
    pub fn reaches(&self, minimum: NonZeroUsize) -> bool {
        let minimum = minimum.get() as u128;
        u128::from(self.rows) >= minimum && self.weight >= minimum * Weight::ONE.units()
    }

    /// What remains once `part`, a subset of these rows, is taken out.
    pub fn without(self, part: Self) -> Self {
        Self {
            gradient: self.gradient - part.gradient,
            hessian: self.hessian - part.hessian,
            weight: self.weight - part.weight,
            rows: self.rows - part.rows,
        }
    }

    fn add(&mut self, other: Self) {
        self.gradient += other.gradient;
        self.hessian += other.hessian;
        self.weight += other.weight;
        self.rows += other.rows;
    }
}

impl Monoid for Statistics {
    fn empty() -> Self {
        Self::default()
    }

    fn combine(mut self, other: Self) -> Self {
        self.add(other);
        self
    }
}

/// `BINS` statistics per input, input-major; the empty histogram holds no slots and stands for no rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Histogram(Vec<Statistics>);

impl Histogram {
    /// Folds each listed row's statistics into its bin for every one of `inputs`, leaving the others zero.
    pub fn of(codes: &Codes, statistics: &[Statistics], rows: &[usize], inputs: &[Input]) -> Self {
        let mut slots = vec![Statistics::default(); codes.width() * BINS];
        for &row in rows {
            for &input in inputs {
                slots[slot(input, codes.code(row, input))].add(statistics[row]);
            }
        }
        Self(slots)
    }

    /// The rows of `input` that fell in `code`; none for the empty histogram.
    pub fn slot(&self, input: Input, code: Code) -> Statistics {
        match self.0.is_empty() {
            true => Statistics::default(),
            false => self.0[slot(input, code)],
        }
    }

    /// What remains once `part`, built from a subset of these rows over the same inputs, is taken out.
    pub fn without(self, part: Self) -> Self {
        match (self.0.is_empty(), part.0.is_empty()) {
            (_, true) => self,
            (true, false) => panic!("a part cannot be taken from the empty histogram"),
            (false, false) => {
                assert_eq!(self.0.len(), part.0.len(), "histograms of different widths");
                Self(
                    self.0
                        .into_iter()
                        .zip(part.0)
                        .map(|(whole, part)| whole.without(part))
                        .collect(),
                )
            }
        }
    }
}

fn slot(input: Input, code: Code) -> usize {
    input.index() * BINS + code.index()
}

impl Monoid for Histogram {
    fn empty() -> Self {
        Self(Vec::new())
    }

    /// Both sides must cover the same width unless one is empty.
    fn combine(self, other: Self) -> Self {
        match (self.0.is_empty(), other.0.is_empty()) {
            (true, _) => other,
            (false, true) => self,
            (false, false) => {
                assert_eq!(
                    self.0.len(),
                    other.0.len(),
                    "histograms of different widths"
                );
                Self(
                    self.0
                        .into_iter()
                        .zip(other.0)
                        .map(|(left, right)| left.combine(right))
                        .collect(),
                )
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use proptest::prelude::*;

    use super::*;
    use crate::common::learning::boosting::bins::Bins;
    use crate::common::learning::matrix::Matrix;
    use crate::common::monoid::{concatenate, laws};

    fn statistics(gradient: f64, hessian: f64) -> Statistics {
        Statistics::of(Derivatives { gradient, hessian }, Weight::ONE).unwrap()
    }

    fn any_statistics() -> impl Strategy<Value = Statistics> {
        (
            -1_000_000_i128..1_000_000,
            0_i128..1_000_000,
            0_u128..1_000,
            0_u64..1_000,
        )
            .prop_map(|(gradient, hessian, weight, rows)| Statistics {
                gradient,
                hessian,
                weight,
                rows,
            })
    }

    /// One row at weight 200 is refused at a minimum of 20 although it outweighs it, 20 rows at weight one are
    /// admitted, and 20 rows at weight 0.5 are refused on their weight.
    #[test]
    fn test_a_leaf_minimum_needs_both_the_weight_and_the_rows() {
        let at = |weight: f64, rows: usize| {
            let one = Statistics::of(
                Derivatives {
                    gradient: 1.0,
                    hessian: 1.0,
                },
                Weight::new(weight).unwrap(),
            )
            .unwrap();
            concatenate(std::iter::repeat_n(one, rows))
        };
        let twenty = NonZeroUsize::new(20).unwrap();
        assert_eq!(
            [
                at(200.0, 1),
                at(1.0, 20),
                at(1.0, 19),
                at(0.5, 20),
                at(0.5, 40)
            ]
            .map(|statistics| statistics.reaches(twenty)),
            [false, true, false, false, true]
        );
    }

    /// Rows of two inputs over a few distinct values, with each row's derivatives.
    fn any_rows() -> impl Strategy<Value = (Vec<f64>, Vec<Statistics>)> {
        (1_usize..40).prop_flat_map(|rows| {
            (
                prop::collection::vec(prop::option::weighted(0.8, -5_i32..5), rows * 2).prop_map(
                    |values| {
                        values
                            .into_iter()
                            .map(|value| value.map_or(f64::NAN, f64::from))
                            .collect()
                    },
                ),
                prop::collection::vec((-10.0..10.0_f64, 0.0..1.0_f64), rows).prop_map(
                    |derivatives| {
                        derivatives
                            .into_iter()
                            .map(|(gradient, hessian)| statistics(gradient, hessian))
                            .collect()
                    },
                ),
            )
        })
    }

    #[test]
    fn test_statistics_hold_derivatives_in_fixed_point() {
        let sum = statistics(-0.75, 0.25).combine(statistics(0.5, 0.25));
        assert_eq!(
            (sum.gradient(), sum.hessian(), sum.weight()),
            (-0.25, 0.5, 2.0)
        );
        let weighted = Statistics::of(
            Derivatives {
                gradient: -0.75,
                hessian: 0.25,
            },
            Weight::new(0.5).unwrap(),
        )
        .unwrap();
        assert_eq!(
            (weighted.gradient(), weighted.hessian(), weighted.weight()),
            (-0.375, 0.125, 0.5)
        );
    }

    /// A derivative at the limit holds exactly and sums without overflow; one beyond it, before or after its
    /// weight, or not finite, is refused rather than clipped.
    #[test]
    fn test_statistics_refuse_a_derivative_beyond_their_exact_range() {
        let limit = 2.0_f64.powi(52);
        let edge = statistics(-limit, limit);
        assert_eq!((edge.gradient(), edge.hessian()), (-limit, limit));
        assert_eq!(concatenate([edge; 4]).gradient(), -4.0 * limit);
        for value in [1e30, -2.0 * limit, f64::NAN, f64::INFINITY] {
            assert_eq!(
                Statistics::of(
                    Derivatives {
                        gradient: value,
                        hessian: 1.0
                    },
                    Weight::ONE
                )
                .map_err(|error| error.value.to_bits()),
                Err(value.to_bits()),
                "{value}"
            );
            assert!(
                Statistics::of(
                    Derivatives {
                        gradient: 0.0,
                        hessian: value
                    },
                    Weight::ONE
                )
                .is_err(),
                "{value}"
            );
        }
        let two = Weight::new(2.0).unwrap();
        assert_eq!(
            Statistics::of(
                Derivatives {
                    gradient: limit,
                    hessian: 1.0
                },
                two
            ),
            Err(DerivativeError {
                value: limit,
                weight: two
            })
        );
        let heavy = Weight::new(limit).unwrap();
        let held = Statistics::of(
            Derivatives {
                gradient: -1.0,
                hessian: 1.0,
            },
            heavy,
        )
        .unwrap();
        assert_eq!((held.gradient(), held.weight()), (-limit, limit));
    }

    #[test]
    #[should_panic(expected = "histograms of different widths")]
    fn test_subtracting_a_histogram_of_another_width_panics() {
        let one = [1.0];
        let two = [1.0, 2.0];
        let histogram = |values: &[f64], width: usize| {
            let matrix = Matrix::new(values, NonZeroUsize::new(width).unwrap()).unwrap();
            let codes = Bins::fit(&matrix, &vec![Weight::ONE; matrix.rows()]).quantize(&matrix);
            Histogram::of(&codes, &[statistics(1.0, 1.0)], &[0], &[Input::new(0)])
        };
        let _ = histogram(&two, 2).without(histogram(&one, 1));
    }

    #[test]
    fn test_a_histogram_bins_each_row_under_each_listed_input_only() {
        let values = [1.0, 10.0, 2.0, f64::NAN];
        let matrix = Matrix::new(&values, NonZeroUsize::new(2).unwrap()).unwrap();
        let bins = Bins::fit(&matrix, &vec![Weight::ONE; matrix.rows()]);
        let codes = bins.quantize(&matrix);
        let rows = [statistics(1.0, 1.0), statistics(-3.0, 1.0)];
        let [first, second] = [0, 1].map(Input::new);
        let histogram = Histogram::of(&codes, &rows, &[0, 1], &[second]);
        assert!(
            bins.codes(first)
                .chain([Code::MISSING])
                .all(|code| histogram.slot(first, code) == Statistics::default())
        );
        assert_eq!(histogram.slot(second, bins.code(second, 10.0)), rows[0]);
        assert_eq!(histogram.slot(second, Code::MISSING), rows[1]);
        assert_eq!(
            Histogram::empty().slot(first, Code::MISSING),
            Statistics::default()
        );
    }

    proptest! {
        #[test]
        fn property_statistics_are_a_commutative_monoid(
            first in any_statistics(),
            second in any_statistics(),
            third in any_statistics(),
        ) {
            laws::check(first, second, third)?;
            prop_assert_eq!(first.combine(second).without(second), first);
        }

        /// A row at an integer weight sums exactly what that many copies of it at weight one sum to, while it still
        /// counts as one row.
        #[test]
        fn property_an_integer_weight_is_that_many_copies(
            gradient in -1e6..1e6_f64,
            hessian in 0.0..1e3_f64,
            copies in 1_u32..20,
        ) {
            let derivatives = Derivatives { gradient, hessian };
            let weighted = Statistics::of(derivatives, Weight::new(f64::from(copies)).unwrap()).unwrap();
            let one = Statistics::of(derivatives, Weight::ONE).unwrap();
            let copied = concatenate(std::iter::repeat_n(one, copies as usize));
            prop_assert_eq!(
                (weighted.gradient, weighted.hessian, weighted.weight, weighted.rows),
                (copied.gradient, copied.hessian, copied.weight, 1)
            );
            prop_assert_eq!(copied.rows, u64::from(copies));
        }

        /// A histogram of a row set is the combination of histograms of any split of it, and taking one part out
        /// of the whole leaves exactly the other: the subtraction a tree uses for a sibling.
        #[test]
        fn property_a_histogram_is_a_homomorphism_from_row_sets((values, statistics) in any_rows(), cut in 0.0..1.0_f64) {
            let matrix = Matrix::new(&values, NonZeroUsize::new(2).unwrap()).unwrap();
            let bins = Bins::fit(&matrix, &vec![Weight::ONE; matrix.rows()]);
            let codes = bins.quantize(&matrix);
            let rows: Vec<usize> = (0..statistics.len()).collect();
            let boundary = (cut * rows.len() as f64) as usize;
            let (left, right) = rows.split_at(boundary);
            let inputs = [Input::new(0), Input::new(1)];
            let whole = Histogram::of(&codes, &statistics, &rows, &inputs);
            let parts = [left, right].map(|part| Histogram::of(&codes, &statistics, part, &inputs));
            prop_assert_eq!(&concatenate(parts.clone()), &whole);
            prop_assert_eq!(whole.clone().without(parts[0].clone()), parts[1].clone());
            laws::check(whole.clone(), parts[0].clone(), parts[1].clone())?;
            let total = concatenate(statistics.iter().copied());
            for input in inputs {
                let slots = bins.codes(input).chain([Code::MISSING]).map(|code| whole.slot(input, code));
                prop_assert_eq!(concatenate(slots), total);
            }
        }
    }
}
