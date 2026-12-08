//! Ridge regression: least squares with an L2 penalty on every coefficient but the intercept, solved in closed form.

use crate::common::learning::boosting::Penalty;
use crate::common::learning::boosting::ensemble::WidthError;
use crate::common::learning::loss::{Loss, Prediction, Score};
use crate::common::learning::matrix::{Matrix, Sample, Weight};
use crate::common::learning::registry::stored::{Sealed, Stored};

/// A fitted ridge regression: the intercept and one coefficient per input, read under squared error.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[serde(into = "Parts")]
pub struct Ridge {
    intercept: f64,
    coefficients: Vec<f64>,
}

/// A ridge regression as stored.
#[derive(serde::Serialize, serde::Deserialize)]
struct Parts {
    intercept: f64,
    coefficients: Vec<f64>,
}

impl From<Ridge> for Parts {
    fn from(
        Ridge {
            intercept,
            coefficients,
        }: Ridge,
    ) -> Self {
        Self {
            intercept,
            coefficients,
        }
    }
}

impl Stored for Ridge {
    fn read<'de, D: serde::Deserializer<'de>>(
        _sealed: Sealed,
        deserializer: D,
    ) -> Result<Self, D::Error> {
        let Parts {
            intercept,
            coefficients,
        } = serde::Deserialize::deserialize(deserializer)?;
        Ok(Self {
            intercept,
            coefficients,
        })
    }
}

/// Why a ridge regression could not be fit.
#[derive(Debug, Clone, Copy, PartialEq, thiserror::Error)]
pub enum RidgeRefusal {
    #[error("a fit needs training rows")]
    NoRows,
    /// Ridge reads squared error only; another loss's labels mean something a linear fit does not minimize.
    #[error("ridge fits squared error, not {loss:?}")]
    Loss { loss: Loss },
    #[error("the value at row {row}, input {input} is missing")]
    Missing { row: usize, input: usize },
    #[error("the value at row {row}, input {input} is {value}")]
    Infinite {
        row: usize,
        input: usize,
        value: f64,
    },
    /// Rounding left the penalized system without a positive pivot, as near-collinear inputs at a tiny penalty can.
    #[error("the penalized system's pivot at input {input} is {pivot}")]
    Unsolvable { input: usize, pivot: f64 },
    /// A solved coefficient that is not finite, as labels near `f64::MAX` against spread inputs give.
    #[error("the coefficient on input {input} is {value}, not a finite number")]
    Coefficient { input: usize, value: f64 },
    /// Finite coefficients whose intercept is not, as a large slope times inputs far from zero gives.
    #[error("the intercept is {value}, not a finite number")]
    Intercept { value: f64 },
}

impl Ridge {
    /// Minimizes the weighted squared error plus `penalty` times the squared coefficients; the intercept goes
    /// unpenalized, so shifting the labels by a constant moves only the intercept.
    pub fn fit(sample: &Sample, penalty: Penalty) -> Result<Self, RidgeRefusal> {
        let (matrix, labels) = (sample.matrix(), sample.labels());
        match sample.loss() {
            Loss::SquaredError => {}
            loss @ (Loss::Quantile(_) | Loss::Logistic) => return Err(RidgeRefusal::Loss { loss }),
        }
        let (rows, width) = (matrix.rows(), matrix.width());
        if rows == 0 {
            return Err(RidgeRefusal::NoRows);
        }
        for row in 0..rows {
            for (input, &value) in matrix.row(row).iter().enumerate() {
                match (value.is_nan(), value.is_infinite()) {
                    (true, _) => return Err(RidgeRefusal::Missing { row, input }),
                    (false, true) => return Err(RidgeRefusal::Infinite { row, input, value }),
                    (false, false) => {}
                }
            }
        }
        let weights = sample.weights();
        let means: Vec<f64> = (0..width)
            .map(|input| Weight::mean((0..rows).map(|row| (matrix.row(row)[input], weights[row]))))
            .collect();
        let label_mean = Weight::mean(
            labels
                .iter()
                .map(|label| label.get())
                .zip(weights.iter().copied()),
        );
        let mut gram = vec![0.0; width * width];
        let mut moments = vec![0.0; width];
        for (row, (label, weight)) in labels.iter().zip(weights).enumerate() {
            let centered: Vec<f64> = matrix
                .row(row)
                .iter()
                .zip(&means)
                .map(|(value, mean)| value - mean)
                .collect();
            for (left, left_value) in centered.iter().enumerate() {
                moments[left] += left_value * (label.get() - label_mean) * weight.get();
                for (right, right_value) in centered.iter().enumerate() {
                    gram[left * width + right] += left_value * right_value * weight.get();
                }
            }
        }
        for input in 0..width {
            gram[input * width + input] += penalty.get();
        }
        let coefficients = solve_positive_definite(gram, moments, width)?;
        let intercept = label_mean
            - coefficients
                .iter()
                .zip(&means)
                .map(|(coefficient, mean)| coefficient * mean)
                .sum::<f64>();
        if !intercept.is_finite() {
            return Err(RidgeRefusal::Intercept { value: intercept });
        }
        Ok(Self {
            intercept,
            coefficients,
        })
    }

    pub fn intercept(&self) -> f64 {
        self.intercept
    }

    pub fn coefficients(&self) -> &[f64] {
        &self.coefficients
    }

    /// Each row's prediction; a missing value predicts NaN, since a linear model has no branch to send it down.
    pub fn predict(&self, matrix: &Matrix) -> Result<Vec<Prediction>, WidthError> {
        if matrix.width() != self.coefficients.len() {
            return Err(WidthError {
                expected: self.coefficients.len(),
                actual: matrix.width(),
            });
        }
        Ok((0..matrix.rows())
            .map(|row| {
                let score = self.intercept
                    + matrix
                        .row(row)
                        .iter()
                        .zip(&self.coefficients)
                        .map(|(value, coefficient)| value * coefficient)
                        .sum::<f64>();
                Loss::SquaredError.response(Score::new(score))
            })
            .collect())
    }
}

/// Solves `system · x = right` by Cholesky for a symmetric `system` stored row-major, refusing when a pivot is not
/// positive and finite, since rounding can break the definiteness a penalty promises, or the solution overflows.
fn solve_positive_definite(
    mut system: Vec<f64>,
    mut right: Vec<f64>,
    width: usize,
) -> Result<Vec<f64>, RidgeRefusal> {
    for column in 0..width {
        let pivot = system[column * width + column]
            - (0..column)
                .map(|inner| system[column * width + inner].powi(2))
                .sum::<f64>();
        if !(pivot > 0.0 && pivot.is_finite()) {
            return Err(RidgeRefusal::Unsolvable {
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
    for row in 0..width {
        let dot: f64 = (0..row)
            .map(|inner| system[row * width + inner] * right[inner])
            .sum();
        right[row] = (right[row] - dot) / system[row * width + row];
    }
    for row in (0..width).rev() {
        let dot: f64 = (row + 1..width)
            .map(|inner| system[inner * width + row] * right[inner])
            .sum();
        right[row] = (right[row] - dot) / system[row * width + row];
    }
    match right.iter().position(|value| !value.is_finite()) {
        Some(input) => Err(RidgeRefusal::Coefficient {
            input,
            value: right[input],
        }),
        None => Ok(right),
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use proptest::prelude::*;

    use super::*;
    use crate::common::learning::loss::Level;

    fn sample<'a>(values: &'a [f64], width: usize, labels: &[f64]) -> Sample<'a> {
        let matrix = Matrix::new(values, NonZeroUsize::new(width).unwrap()).unwrap();
        Sample::new(matrix, labels, Loss::SquaredError).unwrap()
    }

    #[test]
    fn test_a_small_penalty_recovers_an_exact_linear_relation() {
        // Three inputs, so the factorization subtracts an earlier column from an off-diagonal entry.
        let values = [
            1.0, 0.0, 2.0, 2.0, 1.0, 0.0, 3.0, 5.0, 1.0, 4.0, 2.0, 3.0, 0.0, 3.0, 4.0, 2.0, 2.0,
            5.0,
        ];
        let labels: Vec<f64> = values
            .chunks(3)
            .map(|row| 1.5 + 2.0 * row[0] - 0.5 * row[1] + 0.25 * row[2])
            .collect();
        let ridge = Ridge::fit(&sample(&values, 3, &labels), Penalty::new(1e-9).unwrap()).unwrap();
        assert_eq!(ridge.coefficients().len(), 3);
        assert!((ridge.intercept() - 1.5).abs() < 1e-6, "{ridge:?}");
        assert!((ridge.coefficients()[0] - 2.0).abs() < 1e-6, "{ridge:?}");
        assert!((ridge.coefficients()[1] + 0.5).abs() < 1e-6, "{ridge:?}");
        assert!((ridge.coefficients()[2] - 0.25).abs() < 1e-6, "{ridge:?}");
    }

    #[test]
    fn test_a_fit_survives_a_serde_round_trip() {
        let values = [1.0, 0.0, 2.0, 1.0, 3.0, 5.0, 4.0, 2.0];
        let ridge = Ridge::fit(
            &sample(&values, 2, &[0.3, 1.7, 2.9, 4.1]),
            Penalty::new(0.5).unwrap(),
        )
        .unwrap();
        let text = serde_json::to_string(&ridge).unwrap();
        let restored = crate::common::learning::registry::stored::read::<Ridge, _>(
            &mut serde_json::Deserializer::from_str(&text),
        )
        .unwrap();
        assert_eq!(restored, ridge);
        let matrix = Matrix::new(&values, NonZeroUsize::new(2).unwrap()).unwrap();
        assert_eq!(restored.predict(&matrix), ridge.predict(&matrix));
    }

    #[test]
    fn test_one_input_matches_the_closed_form_shrinkage() {
        // Centered inputs -1, 0, 1 and labels 0, 1, 4: slope = Σxy / (Σx² + λ) = 4 / (2 + 2) = 1, intercept = 5/3 - 2.
        let ridge = Ridge::fit(
            &sample(&[1.0, 2.0, 3.0], 1, &[0.0, 1.0, 4.0]),
            Penalty::new(2.0).unwrap(),
        )
        .unwrap();
        assert!((ridge.coefficients()[0] - 1.0).abs() < 1e-12);
        assert!((ridge.intercept() - (5.0 / 3.0 - 2.0)).abs() < 1e-12);
    }

    #[test]
    fn test_a_fit_refuses_what_it_cannot_read() {
        let matrix = Matrix::new(&[1.0, 2.0], NonZeroUsize::new(1).unwrap()).unwrap();
        let quantile = Sample::new(
            matrix,
            &[1.0, 2.0],
            Loss::Quantile(Level::try_from(0.5).unwrap()),
        )
        .unwrap();
        let penalty = Penalty::new(1.0).unwrap();
        assert!(matches!(
            Ridge::fit(&quantile, penalty),
            Err(RidgeRefusal::Loss { .. })
        ));
        assert_eq!(
            Ridge::fit(&sample(&[], 1, &[]), penalty),
            Err(RidgeRefusal::NoRows)
        );
        assert_eq!(
            Ridge::fit(&sample(&[1.0, f64::NAN, 2.0, 3.0], 2, &[1.0, 2.0]), penalty),
            Err(RidgeRefusal::Missing { row: 0, input: 1 })
        );
        assert_eq!(
            Ridge::fit(
                &sample(&[1.0, 2.0, f64::NEG_INFINITY, 3.0], 2, &[1.0, 2.0]),
                penalty
            ),
            Err(RidgeRefusal::Infinite {
                row: 1,
                input: 0,
                value: f64::NEG_INFINITY
            })
        );
        let huge = [1e200, -1e200];
        assert!(matches!(
            Ridge::fit(&sample(&huge, 1, &[1.0, 2.0]), penalty),
            Err(RidgeRefusal::Unsolvable { input: 0, .. })
        ));
    }

    #[test]
    fn test_a_fit_whose_intercept_overflows_is_refused() {
        // Rows 10 and 11, labels 0 and 1e308, penalty 0.5: the slope is 0.5e308 / (0.5 + 0.5) = 5e307 and the
        // intercept 5e307 - 5e307 × 10.5, past f64::MAX.
        assert_eq!(
            Ridge::fit(
                &sample(&[10.0, 11.0], 1, &[0.0, 1e308]),
                Penalty::new(0.5).unwrap()
            ),
            Err(RidgeRefusal::Intercept {
                value: f64::NEG_INFINITY
            })
        );
    }

    #[test]
    fn test_labels_whose_sum_overflows_still_fit() {
        // Labels 1e308 twice sum past f64::MAX, yet their mean is 1e308 and every centered label is zero.
        let ridge = Ridge::fit(
            &sample(&[1.0, 2.0], 1, &[1e308, 1e308]),
            Penalty::new(0.5).unwrap(),
        )
        .unwrap();
        assert_eq!(ridge.coefficients(), &[0.0]);
        assert_eq!(ridge.intercept(), 1e308);
    }

    #[test]
    fn test_weights_totalling_under_one_still_fit_a_large_label() {
        // One row at weight 0.5: dividing 1e308 by the total 0.5 overflows, yet the mean is 1e308.
        let matrix = Matrix::new(&[0.0], NonZeroUsize::MIN).unwrap();
        let sample = Sample::weighted(
            matrix,
            &[1e308],
            &[Weight::new(0.5).unwrap()],
            Loss::SquaredError,
        )
        .unwrap();
        let ridge = Ridge::fit(&sample, Penalty::new(0.5).unwrap()).unwrap();
        assert_eq!(ridge.coefficients(), &[0.0]);
        assert_eq!(ridge.intercept(), 1e308);
    }

    #[test]
    fn test_a_fit_whose_coefficient_overflows_is_refused() {
        // Centered rows -5 and 5 against labels -1e308 and 1e308: each moment term is 5e308, past f64::MAX.
        assert_eq!(
            Ridge::fit(
                &sample(&[0.0, 10.0], 1, &[-1e308, 1e308]),
                Penalty::new(0.5).unwrap()
            ),
            Err(RidgeRefusal::Coefficient {
                input: 0,
                value: f64::INFINITY
            })
        );
    }

    #[test]
    fn test_predicting_rows_of_another_width_is_refused() {
        let ridge = Ridge::fit(
            &sample(&[1.0, 2.0, 3.0], 1, &[1.0, 2.0, 3.0]),
            Penalty::new(1.0).unwrap(),
        )
        .unwrap();
        let wide = Matrix::new(&[1.0, 2.0], NonZeroUsize::new(2).unwrap()).unwrap();
        assert_eq!(
            ridge.predict(&wide),
            Err(WidthError {
                expected: 1,
                actual: 2
            })
        );
    }

    proptest! {
        /// A row at an integer weight fits as that many copies of it, to within 1e-9 relative: floating addition is
        /// not associative, so adding a copy's term twice into a running sum can round apart from adding it doubled.
        #[test]
        fn property_an_integer_weight_fits_as_that_many_copies(
            rows in prop::collection::vec((-10.0..10.0f64, -10.0..10.0f64, -10.0..10.0f64, 1_u32..4), 3..30),
            penalty in 0.01..10.0f64,
        ) {
            let values: Vec<f64> = rows.iter().flat_map(|(first, second, _, _)| [*first, *second]).collect();
            let labels: Vec<f64> = rows.iter().map(|(_, _, label, _)| *label).collect();
            let weights: Vec<Weight> =
                rows.iter().map(|(_, _, _, copies)| Weight::new(f64::from(*copies)).unwrap()).collect();
            let copied: Vec<_> = rows.iter().flat_map(|row| std::iter::repeat_n(row, row.3 as usize)).collect();
            let copied_values: Vec<f64> = copied.iter().flat_map(|(first, second, _, _)| [*first, *second]).collect();
            let copied_labels: Vec<f64> = copied.iter().map(|(_, _, label, _)| *label).collect();
            let matrix = Matrix::new(&values, NonZeroUsize::new(2).unwrap()).unwrap();
            let penalty = Penalty::new(penalty).unwrap();
            let weighted = Ridge::fit(
                &Sample::weighted(matrix, &labels, &weights, Loss::SquaredError).unwrap(),
                penalty,
            )
            .unwrap();
            let repeated = Ridge::fit(&sample(&copied_values, 2, &copied_labels), penalty).unwrap();
            let close = |left: f64, right: f64| (left - right).abs() <= 1e-9 * (1.0 + left.abs().max(right.abs()));
            prop_assert_eq!(weighted.coefficients().len(), 2);
            prop_assert!(close(weighted.intercept(), repeated.intercept()), "{weighted:?} against {repeated:?}");
            for (left, right) in weighted.coefficients().iter().zip(repeated.coefficients()) {
                prop_assert!(close(*left, *right), "{weighted:?} against {repeated:?}");
            }
        }

        #[test]
        fn test_shifting_the_labels_moves_only_the_intercept(
            values in prop::collection::vec(-10.0..10.0f64, 6..30),
            shift in -100.0..100.0f64,
        ) {
            let rows = values.len() / 2;
            let values = &values[..rows * 2];
            let labels: Vec<f64> = values.chunks(2).map(|row| row[0] - row[1]).collect();
            let shifted: Vec<f64> = labels.iter().map(|label| label + shift).collect();
            let penalty = Penalty::new(0.5).unwrap();
            let base = Ridge::fit(&sample(values, 2, &labels), penalty).unwrap();
            let moved = Ridge::fit(&sample(values, 2, &shifted), penalty).unwrap();
            for (left, right) in base.coefficients().iter().zip(moved.coefficients()) {
                prop_assert!((left - right).abs() < 1e-9);
            }
            prop_assert!((moved.intercept() - base.intercept() - shift).abs() < 1e-9);
        }

        #[test]
        fn test_a_larger_penalty_never_lengthens_the_coefficients(
            values in prop::collection::vec(-10.0..10.0f64, 6..30),
            small in 0.01..10.0f64,
            factor in 1.0..100.0f64,
        ) {
            let rows = values.len() / 2;
            let values = &values[..rows * 2];
            let labels: Vec<f64> = values.chunks(2).map(|row| 3.0 * row[0] + row[1]).collect();
            let norm = |ridge: &Ridge| ridge.coefficients().iter().map(|value| value.powi(2)).sum::<f64>();
            let loose = Ridge::fit(&sample(values, 2, &labels), Penalty::new(small).unwrap()).unwrap();
            let tight = Ridge::fit(&sample(values, 2, &labels), Penalty::new(small * factor).unwrap()).unwrap();
            prop_assert!(norm(&tight) <= norm(&loose) * (1.0 + 1e-9) + 1e-12);
        }
    }
}
