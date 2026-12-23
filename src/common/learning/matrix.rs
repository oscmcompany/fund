//! A dense row-major matrix of inputs, and the labels and weights a fit reads beside it under one loss.

use std::num::NonZeroUsize;

use crate::common::learning::loss::{Label, LabelError, Loss};

#[derive(Debug, Clone, Copy, PartialEq, thiserror::Error)]
pub enum ShapeError {
    #[error("{values} values do not fill whole rows of {width}")]
    Ragged { values: usize, width: usize },
    #[error("{labels} labels for {rows} rows")]
    LabelCount { labels: usize, rows: usize },
    #[error("{weights} weights for {rows} rows")]
    WeightCount { weights: usize, rows: usize },
    #[error("the label at row {row} is unreadable")]
    Label {
        row: usize,
        #[source]
        error: LabelError,
    },
}

/// One column of a matrix, by position.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(transparent)]
pub struct Input(usize);

impl Input {
    pub const fn new(index: usize) -> Self {
        Self(index)
    }

    pub fn index(self) -> usize {
        self.0
    }
}

/// Inputs borrowed row by row; NaN marks a missing value.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Matrix<'a> {
    values: &'a [f64],
    width: NonZeroUsize,
}

impl<'a> Matrix<'a> {
    pub fn new(values: &'a [f64], width: NonZeroUsize) -> Result<Self, ShapeError> {
        match values.len() % width.get() {
            0 => Ok(Self { values, width }),
            _ => Err(ShapeError::Ragged {
                values: values.len(),
                width: width.get(),
            }),
        }
    }

    pub fn width(&self) -> usize {
        self.width.get()
    }

    pub fn inputs(&self) -> impl Iterator<Item = Input> + use<> {
        (0..self.width.get()).map(Input)
    }

    pub fn rows(&self) -> usize {
        self.values.len() / self.width.get()
    }

    pub fn row(&self, row: usize) -> &'a [f64] {
        &self.values[row * self.width.get()..(row + 1) * self.width.get()]
    }
}

/// Units of a weight per unit of weight: 2^32.
const WEIGHT_UNITS: f64 = 4_294_967_296.0;
/// The largest weight, 2^52, so a weight's units stay at or below 2^84.
const MAXIMUM_WEIGHT: f64 = 4_503_599_627_370_496.0;

/// How much a row counts in a fit's sums: a whole number of units of 2^-32 between one and 2^84, so a rounded weight
/// reads the same in every fit.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd)]
pub struct Weight(f64);

#[derive(Debug, Clone, Copy, PartialEq, thiserror::Error)]
#[error("a weight lies between 2^-32 and 2^52, and {value} does not")]
pub struct WeightRefusal {
    pub value: f64,
}

impl Weight {
    pub const ONE: Self = Self(1.0);

    pub fn new(value: f64) -> Result<Self, WeightRefusal> {
        match (1.0 / WEIGHT_UNITS..=MAXIMUM_WEIGHT).contains(&value) {
            true => Ok(Self((value * WEIGHT_UNITS).round() / WEIGHT_UNITS)),
            false => Err(WeightRefusal { value }),
        }
    }

    pub fn get(self) -> f64 {
        self.0
    }

    /// The weight in units of 2^-32, so a weight counts and sums exactly.
    pub fn units(self) -> u128 {
        (self.0 * WEIGHT_UNITS) as u128
    }

    /// The mean of `rows` at their weights, dividing each value by its share of the total before summing, so a mean
    /// of finite values stays finite where their weighted sum would overflow.
    pub fn mean(rows: impl Iterator<Item = (f64, Weight)> + Clone) -> f64 {
        let total = rows.clone().map(|(_, weight)| weight.get()).sum::<f64>();
        rows.map(|(value, weight)| value / (total / weight.get()))
            .sum()
    }

    /// The mean of `rows` at their weights, summing before dividing as the unweighted fits did, and falling back to
    /// `mean` only when that sum overflows.
    pub fn summed_mean(rows: impl Iterator<Item = (f64, Weight)> + Clone) -> f64 {
        // One pass for both sums, starting each at -0.0 as `Sum` does, so unit weights stay bit-identical.
        let (total, weighted) =
            rows.clone()
                .fold((-0.0, -0.0), |(total, weighted), (value, weight)| {
                    (total + weight.get(), weighted + value * weight.get())
                });
        let mean = weighted / total;
        match mean.is_finite() {
            true => mean,
            false => Self::mean(rows),
        }
    }
}

/// A matrix with one label and one weight per row, each label read under `loss`.
#[derive(Debug, Clone, PartialEq)]
pub struct Sample<'a> {
    matrix: Matrix<'a>,
    labels: Vec<Label>,
    weights: Vec<Weight>,
    loss: Loss,
}

impl<'a> Sample<'a> {
    /// Every row at weight one.
    pub fn new(matrix: Matrix<'a>, labels: &[f64], loss: Loss) -> Result<Self, ShapeError> {
        Self::weighted(matrix, labels, &vec![Weight::ONE; matrix.rows()], loss)
    }

    pub fn weighted(
        matrix: Matrix<'a>,
        labels: &[f64],
        weights: &[Weight],
        loss: Loss,
    ) -> Result<Self, ShapeError> {
        if labels.len() != matrix.rows() {
            return Err(ShapeError::LabelCount {
                labels: labels.len(),
                rows: matrix.rows(),
            });
        }
        if weights.len() != matrix.rows() {
            return Err(ShapeError::WeightCount {
                weights: weights.len(),
                rows: matrix.rows(),
            });
        }
        let labels = labels
            .iter()
            .enumerate()
            .map(|(row, &value)| {
                loss.label(value)
                    .map_err(|error| ShapeError::Label { row, error })
            })
            .collect::<Result<_, _>>()?;
        Ok(Self {
            matrix,
            labels,
            weights: weights.to_vec(),
            loss,
        })
    }

    pub fn matrix(&self) -> Matrix<'a> {
        self.matrix
    }

    pub fn labels(&self) -> &[Label] {
        &self.labels
    }

    pub fn weights(&self) -> &[Weight] {
        &self.weights
    }

    pub fn loss(&self) -> Loss {
        self.loss
    }
}

/// Why a symmetric system had no Cholesky factor: rounding or a singular system left the pivot at `input` not
/// positive and finite.
#[derive(Debug, Clone, Copy, PartialEq, thiserror::Error)]
#[error("the pivot at input {input} is {pivot}")]
pub struct Unfactored {
    pub input: usize,
    pub pivot: f64,
}

/// The lower Cholesky factor of a symmetric positive definite system, stored row-major, solved against as often as
/// the system has right-hand sides.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Cholesky {
    factor: Vec<f64>,
    width: usize,
}

impl Cholesky {
    /// Factors `system`, row-major and `width` square, reading only its lower triangle.
    pub(crate) fn of(mut system: Vec<f64>, width: usize) -> Result<Self, Unfactored> {
        for column in 0..width {
            let pivot = system[column * width + column]
                - (0..column)
                    .map(|inner| system[column * width + inner].powi(2))
                    .sum::<f64>();
            if !(pivot > 0.0 && pivot.is_finite()) {
                return Err(Unfactored {
                    input: column,
                    pivot,
                });
            }
            let diagonal = pivot.sqrt();
            system[column * width + column] = diagonal;
            for row in column + 1..width {
                let dot: f64 = (0..column)
                    .map(|inner| system[row * width + inner] * system[column * width + inner])
                    .sum();
                system[row * width + column] = (system[row * width + column] - dot) / diagonal;
            }
        }
        Ok(Self {
            factor: system,
            width,
        })
    }

    /// The `x` with `system · x = right`, by forward then back substitution.
    pub(crate) fn solve(&self, mut right: Vec<f64>) -> Vec<f64> {
        let (factor, width) = (&self.factor, self.width);
        for row in 0..width {
            let dot: f64 = (0..row)
                .map(|inner| factor[row * width + inner] * right[inner])
                .sum();
            right[row] = (right[row] - dot) / factor[row * width + row];
        }
        for row in (0..width).rev() {
            let dot: f64 = (row + 1..width)
                .map(|inner| factor[inner * width + row] * right[inner])
                .sum();
            right[row] = (right[row] - dot) / factor[row * width + row];
        }
        right
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TWO: NonZeroUsize = NonZeroUsize::new(2).unwrap();

    #[test]
    fn test_a_matrix_reads_rows_and_refuses_a_ragged_shape() {
        let values = [1.0, 2.0, 3.0, f64::NAN];
        let matrix = Matrix::new(&values, TWO).unwrap();
        assert_eq!((matrix.rows(), matrix.width()), (2, 2));
        assert_eq!(
            matrix.inputs().collect::<Vec<_>>(),
            [Input::new(0), Input::new(1)]
        );
        assert_eq!(matrix.row(0), [1.0, 2.0]);
        assert!(matrix.row(1)[1].is_nan());
        assert_eq!(
            Matrix::new(&values[..3], TWO),
            Err(ShapeError::Ragged {
                values: 3,
                width: 2
            })
        );
    }

    #[test]
    fn test_a_sample_refuses_a_missing_label_or_one_its_loss_cannot_read() {
        let values = [1.0, 2.0, 3.0, 4.0];
        let matrix = Matrix::new(&values, TWO).unwrap();
        assert_eq!(
            Sample::new(matrix, &[1.0], Loss::SquaredError),
            Err(ShapeError::LabelCount { labels: 1, rows: 2 })
        );
        assert_eq!(
            Sample::new(matrix, &[1.0, f64::INFINITY], Loss::SquaredError),
            Err(ShapeError::Label {
                row: 1,
                error: LabelError {
                    loss: Loss::SquaredError,
                    value: f64::INFINITY
                }
            })
        );
        assert_eq!(
            Sample::new(matrix, &[0.5, 1.0], Loss::Logistic),
            Err(ShapeError::Label {
                row: 0,
                error: LabelError {
                    loss: Loss::Logistic,
                    value: 0.5
                }
            })
        );
        let sample = Sample::new(matrix, &[1.0, 0.0], Loss::Logistic).unwrap();
        assert_eq!(
            sample
                .labels()
                .iter()
                .map(|label| label.get())
                .collect::<Vec<_>>(),
            [1.0, 0.0]
        );
        assert_eq!(sample.loss(), Loss::Logistic);
        assert_eq!(sample.weights(), [Weight::ONE, Weight::ONE]);
    }

    /// `[[4, 2, -2], [2, 10, 5], [-2, 5, 21]]` is `L L'` for `L = [[2, 0, 0], [1, 3, 0], [-1, 2, 4]]`, every step
    /// exact in binary, so the factor's lower triangle and a solve are pinned exactly; the upper triangle is unread.
    #[test]
    fn test_a_cholesky_factor_of_a_three_by_three_is_its_lower_triangle_and_solves_it() {
        let system = vec![4.0, 2.0, -2.0, 2.0, 10.0, 5.0, -2.0, 5.0, 21.0];
        let factored = Cholesky::of(system, 3).unwrap();
        let lower: Vec<f64> = (0..3)
            .flat_map(|row| (0..=row).map(move |column| (row, column)))
            .map(|(row, column)| factored.factor[row * 3 + column])
            .collect();
        assert_eq!(lower, [2.0, 1.0, 3.0, -1.0, 2.0, 4.0]);
        assert_eq!(factored.solve(vec![-2.0, 2.0, 35.0]), [1.0, -1.0, 2.0]);
        assert_eq!(
            Cholesky::of(vec![1.0, 2.0, 2.0, 1.0], 2),
            Err(Unfactored {
                input: 1,
                pivot: -3.0
            })
        );
    }

    #[test]
    fn test_a_weight_is_positive_and_bounded_and_a_sample_holds_one_per_row() {
        for value in [
            0.0,
            -1.0,
            2.0_f64.powi(-33),
            2.0_f64.powi(53),
            f64::NAN,
            f64::INFINITY,
        ] {
            assert_eq!(
                Weight::new(value).map_err(|refusal| refusal.value.to_bits()),
                Err(value.to_bits()),
                "{value}"
            );
        }
        assert_eq!(Weight::new(2.0_f64.powi(-32)).unwrap().units(), 1);
        assert_eq!(Weight::ONE.units(), 4_294_967_296);
        assert_eq!(Weight::new(2.0).unwrap().units(), 8_589_934_592);
        assert_eq!(Weight::new(2.0_f64.powi(52)).unwrap().units(), 1 << 84);
        // 1.4 units rounds to one, and the weight every fit reads is that one unit, not the 1.4 it was given.
        let rounded = Weight::new(1.4 * 2.0_f64.powi(-32)).unwrap();
        assert_eq!((rounded.units(), rounded.get()), (1, 2.0_f64.powi(-32)));
        let values = [1.0, 2.0];
        let matrix = Matrix::new(&values, NonZeroUsize::MIN).unwrap();
        let two = Weight::new(2.0).unwrap();
        assert_eq!(
            Sample::weighted(matrix, &[1.0, 2.0], &[two], Loss::SquaredError),
            Err(ShapeError::WeightCount {
                weights: 1,
                rows: 2
            })
        );
        let sample =
            Sample::weighted(matrix, &[1.0, 2.0], &[two, Weight::ONE], Loss::SquaredError).unwrap();
        assert_eq!(sample.weights(), [two, Weight::ONE]);
    }
}
