//! Ridge regression: least squares with an L2 penalty on every coefficient but the intercept, solved in closed form.

use std::num::NonZeroUsize;

use crate::common::learning::boosting::Penalty;
use crate::common::learning::boosting::ensemble::WidthError;
use crate::common::learning::loss::{Loss, Prediction, Score};
use crate::common::learning::matrix::{Cholesky, Matrix, Sample, Unfactored, Weight};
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
    #[error("instant {instant} reads {width} inputs where the first reads {expected}")]
    Width {
        instant: usize,
        width: usize,
        expected: usize,
    },
    /// An instant's couplings have no inverse to weight its errors by.
    #[error("instant {instant}'s couplings have no inverse: {cause}")]
    Couplings { instant: usize, cause: Unfactored },
}

/// One instant's names as a coupled fit reads them: their inputs row by row, their realized returns, the one-day
/// couplings among them, whose inverse weights the instant's errors, and the instant's weight.
#[derive(Debug, Clone, PartialEq)]
pub struct CoupledInstant {
    features: Vec<f64>,
    width: NonZeroUsize,
    realized: Vec<f64>,
    couplings: Vec<f64>,
    weight: Weight,
}

/// Why an instant's parts do not describe one set of names, with the counts that disagree.
#[derive(Debug, Clone, Copy, PartialEq, thiserror::Error)]
pub enum CoupledShape {
    #[error("{values} values do not fill one row of {width} per each of {rows} names")]
    Features {
        values: usize,
        width: usize,
        rows: usize,
    },
    #[error("{entries} couplings for {rows} names")]
    Couplings { entries: usize, rows: usize },
    #[error("the realized return of name {row} is {value}")]
    Realized { row: usize, value: f64 },
    #[error("the coupling at row {row}, column {column} is {value}")]
    Coupling {
        row: usize,
        column: usize,
        value: f64,
    },
    #[error("the couplings at row {row}, column {column} and its mirror differ")]
    Asymmetric { row: usize, column: usize },
}

impl CoupledInstant {
    /// Input `input`'s values, one per name.
    fn column(&self, input: usize) -> Vec<f64> {
        let width = self.width.get();
        (0..self.realized.len())
            .map(|row| self.features[row * width + input])
            .collect()
    }

    pub fn new(
        features: Vec<f64>,
        width: NonZeroUsize,
        realized: Vec<f64>,
        couplings: Vec<f64>,
        weight: Weight,
    ) -> Result<Self, CoupledShape> {
        let rows = realized.len();
        if features.len() != rows * width.get() {
            return Err(CoupledShape::Features {
                values: features.len(),
                width: width.get(),
                rows,
            });
        }
        if couplings.len() != rows * rows {
            return Err(CoupledShape::Couplings {
                entries: couplings.len(),
                rows,
            });
        }
        if let Some(row) = realized.iter().position(|value| !value.is_finite()) {
            return Err(CoupledShape::Realized {
                row,
                value: realized[row],
            });
        }
        for row in 0..rows {
            for column in 0..rows {
                let value = couplings[row * rows + column];
                if !value.is_finite() {
                    return Err(CoupledShape::Coupling { row, column, value });
                }
                if value != couplings[column * rows + row] {
                    return Err(CoupledShape::Asymmetric { row, column });
                }
            }
        }
        Ok(Self {
            features,
            width,
            realized,
            couplings,
            weight,
        })
    }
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

    /// Minimizes each instant's errors weighted by the inverse of its couplings, `(X w + b - r)' C^-1 (X w + b - r)`
    /// summed at the instants' weights, plus `penalty` times the squared coefficients; the intercept `b` goes
    /// unpenalized, eliminated by centering on the precision-weighted means as `fit` centers, so inputs far from zero
    /// keep their precision. Every instant reads the first's inputs, and a row's place in a refusal counts across them.
    pub fn fit_coupled(
        instants: &[CoupledInstant],
        penalty: Penalty,
    ) -> Result<Self, RidgeRefusal> {
        let Some(width) = instants.first().map(|instant| instant.width.get()) else {
            return Err(RidgeRefusal::NoRows);
        };
        let dot = |left: &[f64], right: &[f64]| -> f64 {
            left.iter()
                .zip(right)
                .map(|(left, right)| left * right)
                .sum()
        };
        // Each instant's factored couplings, kept for the second pass, and the precision-weighted sums for the means.
        let mut factored = Vec::with_capacity(instants.len());
        let (mut total, mut input_sums, mut label_sum) = (0.0, vec![0.0; width], 0.0);
        let mut first = 0;
        for (index, instant) in instants.iter().enumerate() {
            if instant.width.get() != width {
                return Err(RidgeRefusal::Width {
                    instant: index,
                    width: instant.width.get(),
                    expected: width,
                });
            }
            let rows = instant.realized.len();
            for (place, &value) in instant.features.iter().enumerate() {
                let (row, input) = (first + place / width, place % width);
                match (value.is_nan(), value.is_infinite()) {
                    (true, _) => return Err(RidgeRefusal::Missing { row, input }),
                    (false, true) => return Err(RidgeRefusal::Infinite { row, input, value }),
                    (false, false) => {}
                }
            }
            let couplings = Cholesky::of(instant.couplings.clone(), rows).map_err(|cause| {
                RidgeRefusal::Couplings {
                    instant: index,
                    cause,
                }
            })?;
            let ones = couplings.solve(vec![1.0; rows]);
            let weight = instant.weight.get();
            total += weight * ones.iter().sum::<f64>();
            for (input, sum) in input_sums.iter_mut().enumerate() {
                *sum += weight * dot(&ones, &instant.column(input));
            }
            label_sum += weight * dot(&ones, &instant.realized);
            factored.push(couplings);
            first += rows;
        }
        if first == 0 {
            return Err(RidgeRefusal::NoRows);
        }
        let means: Vec<f64> = input_sums.iter().map(|sum| sum / total).collect();
        let label_mean = label_sum / total;
        let mut gram = vec![0.0; width * width];
        let mut moments = vec![0.0; width];
        for (instant, couplings) in instants.iter().zip(&factored) {
            let centered: Vec<Vec<f64>> = (0..width)
                .map(|input| {
                    instant
                        .column(input)
                        .iter()
                        .map(|value| value - means[input])
                        .collect()
                })
                .collect();
            let weighted: Vec<Vec<f64>> = centered
                .iter()
                .map(|column| couplings.solve(column.clone()))
                .collect();
            let labels: Vec<f64> = instant
                .realized
                .iter()
                .map(|label| label - label_mean)
                .collect();
            let weight = instant.weight.get();
            for left in 0..width {
                moments[left] += weight * dot(&weighted[left], &labels);
                for right in 0..width {
                    gram[left * width + right] += weight * dot(&weighted[left], &centered[right]);
                }
            }
        }
        for input in 0..width {
            gram[input * width + input] += penalty.get();
        }
        let coefficients = solve_positive_definite(gram, moments, width)?;
        let intercept = label_mean - dot(&coefficients, &means);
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
    system: Vec<f64>,
    right: Vec<f64>,
    width: usize,
) -> Result<Vec<f64>, RidgeRefusal> {
    let solved = Cholesky::of(system, width)
        .map_err(|Unfactored { input, pivot }| RidgeRefusal::Unsolvable { input, pivot })?
        .solve(right);
    match solved.iter().position(|value| !value.is_finite()) {
        Some(input) => Err(RidgeRefusal::Coefficient {
            input,
            value: solved[input],
        }),
        None => Ok(solved),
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

    fn coupled(features: &[f64], realized: &[f64], couplings: &[f64]) -> CoupledInstant {
        CoupledInstant::new(
            features.to_vec(),
            NonZeroUsize::new(features.len() / realized.len()).unwrap(),
            realized.to_vec(),
            couplings.to_vec(),
            Weight::ONE,
        )
        .unwrap()
    }

    /// Under unit couplings a coupled fit weights every row alike, so over two instants it is the ordinary fit of their
    /// rows stacked.
    #[test]
    fn test_a_coupled_fit_under_unit_couplings_is_the_stacked_fit() {
        let values = [
            1.0, 0.0, 2.0, 2.0, 1.0, 0.0, 3.0, 5.0, 1.0, 4.0, 2.0, 3.0, 0.0, 3.0, 4.0, 2.0, 2.0,
            5.0,
        ];
        let labels = [2.0, -1.0, 0.5, 3.0, 1.5, -2.0];
        let unit = [1.0, 0.0, 0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 1.0];
        let instants = [
            coupled(&values[..9], &labels[..3], &unit),
            coupled(&values[9..], &labels[3..], &unit),
        ];
        let penalty = Penalty::new(0.5).unwrap();
        let fitted = Ridge::fit_coupled(&instants, penalty).unwrap();
        let stacked = Ridge::fit(&sample(&values, 3, &labels), penalty).unwrap();
        assert!((fitted.intercept() - stacked.intercept()).abs() < 1e-9);
        for (coupled, ordinary) in fitted.coefficients().iter().zip(stacked.coefficients()) {
            assert!((coupled - ordinary).abs() < 1e-9, "{fitted:?} {stacked:?}");
        }
        let rounded: Vec<f64> = fitted
            .coefficients()
            .iter()
            .chain([&fitted.intercept()])
            .map(|value| (value * 1e6).round() / 1e6)
            .collect();
        assert_eq!(rounded, [0.165_048, -0.075_83, 0.001_837, 0.496_279]);
    }

    /// Two names moving together share most of their variance, so a coupled fit reads their difference and is not led
    /// by a common move that tracks their mean input, which pulls the stacked fit's slope far off the names' own.
    #[test]
    fn test_a_coupled_fit_reads_past_a_move_its_couplings_share() {
        let correlated = [1.0, 0.99, 0.99, 1.0];
        let unit = [1.0, 0.0, 0.0, 1.0];
        let rows: Vec<([f64; 2], [f64; 2])> = (0..12)
            .map(|instant| {
                let features = [f64::from(instant % 5) - 2.0, f64::from(instant % 3) - 1.0];
                let common = 3.0 * (features[0] + features[1]) / 2.0;
                (features, [features[0] + common, features[1] + common])
            })
            .collect();
        let fitted = |couplings: &[f64]| {
            let instants: Vec<CoupledInstant> = rows
                .iter()
                .map(|(features, realized)| coupled(features, realized, couplings))
                .collect();
            Ridge::fit_coupled(&instants, Penalty::new(1e-9).unwrap())
                .unwrap()
                .coefficients()[0]
        };
        assert!(
            (fitted(&correlated) - 1.0).abs() < 0.05,
            "{}",
            fitted(&correlated)
        );
        assert!((fitted(&unit) - 1.0).abs() > 1.0, "{}", fitted(&unit));
    }

    /// Inputs far from zero fit as the same inputs shifted to zero do, only the intercept moving, as the ordinary fit's
    /// centering guarantees; uncentered sums round the penalty and the slope away at this offset.
    #[test]
    fn test_a_coupled_fit_reads_inputs_far_from_zero_as_their_offset_from_the_mean() {
        let unit = [1.0, 0.0, 0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 1.0];
        let labels = [0.0, 1.0, 4.0];
        let penalty = Penalty::new(2.0).unwrap();
        let fitted = |offset: f64| {
            let features = [offset + 1.0, offset + 2.0, offset + 3.0];
            Ridge::fit_coupled(&[coupled(&features, &labels, &unit)], penalty).unwrap()
        };
        let (near, far) = (fitted(0.0), fitted(100_000_000.0));
        assert_eq!(near.coefficients(), [1.0]);
        assert!((far.coefficients()[0] - 1.0).abs() < 1e-6, "{far:?}");
        assert!(
            (far.intercept() - (near.intercept() - 100_000_000.0)).abs() < 1e-3,
            "{far:?}"
        );
    }

    /// Under couplings whose rows weigh unequally, the fit sits where the penalized loss is flat in the intercept and
    /// in every coefficient, which an intercept centered on unweighted means misses.
    #[test]
    fn test_a_coupled_fit_is_stationary_in_its_intercept_and_coefficients() {
        let couplings = [1.0, 0.6, 0.6, 3.0];
        let instants = [
            coupled(&[1.0, 4.0, 2.0, -1.0], &[3.0, 0.5], &couplings),
            coupled(&[5.0, 0.0, -2.0, 3.0], &[-1.0, 2.5], &couplings),
            coupled(&[0.5, 2.0, 7.0, 1.0], &[4.0, -2.0], &couplings),
        ];
        let penalty = Penalty::new(0.75).unwrap();
        let fitted = Ridge::fit_coupled(&instants, penalty).unwrap();
        let mut gradient = [0.0; 3];
        for instant in &instants {
            let residuals: Vec<f64> = (0..2)
                .map(|row| {
                    fitted.intercept()
                        + fitted.coefficients()[0] * instant.features[row * 2]
                        + fitted.coefficients()[1] * instant.features[row * 2 + 1]
                        - instant.realized[row]
                })
                .collect();
            let weighted = Cholesky::of(couplings.to_vec(), 2)
                .unwrap()
                .solve(residuals);
            for (row, weighted) in weighted.iter().enumerate() {
                gradient[0] += weighted * instant.features[row * 2];
                gradient[1] += weighted * instant.features[row * 2 + 1];
                gradient[2] += weighted;
            }
        }
        gradient[0] += penalty.get() * fitted.coefficients()[0];
        gradient[1] += penalty.get() * fitted.coefficients()[1];
        assert!(
            gradient.iter().all(|value| value.abs() < 1e-9),
            "{gradient:?}"
        );
        assert!(fitted.intercept().abs() > 0.1, "{fitted:?}");
    }

    #[test]
    fn test_a_coupled_fit_refuses_what_it_cannot_read() {
        let width = NonZeroUsize::MIN;
        let penalty = Penalty::new(1.0).unwrap();
        assert_eq!(Ridge::fit_coupled(&[], penalty), Err(RidgeRefusal::NoRows));
        let mismatched = Ridge::fit_coupled(
            &[
                coupled(&[1.0], &[0.5], &[1.0]),
                coupled(&[1.0, 2.0], &[0.5], &[1.0]),
            ],
            penalty,
        );
        assert_eq!(
            mismatched,
            Err(RidgeRefusal::Width {
                instant: 1,
                width: 2,
                expected: 1
            })
        );
        assert_eq!(
            mismatched.unwrap_err().to_string(),
            "instant 1 reads 2 inputs where the first reads 1"
        );
        assert_eq!(
            Ridge::fit_coupled(&[coupled(&[f64::INFINITY], &[0.5], &[1.0])], penalty),
            Err(RidgeRefusal::Infinite {
                row: 0,
                input: 0,
                value: f64::INFINITY
            })
        );
        assert_eq!(
            Ridge::fit_coupled(
                &[
                    coupled(&[1.0], &[0.5], &[1.0]),
                    coupled(&[1.0, f64::NAN], &[0.5, 0.5], &[1.0, 0.0, 0.0, 1.0]),
                ],
                penalty
            ),
            Err(RidgeRefusal::Missing { row: 2, input: 0 })
        );
        assert_eq!(
            Ridge::fit_coupled(
                &[coupled(&[1.0, 2.0], &[0.5, 0.5], &[1.0, 1.0, 1.0, 1.0])],
                penalty
            ),
            Err(RidgeRefusal::Couplings {
                instant: 0,
                cause: Unfactored {
                    input: 1,
                    pivot: 0.0
                }
            })
        );
        let shape = |couplings: [f64; 4]| {
            CoupledInstant::new(
                vec![1.0, 2.0],
                width,
                vec![0.5, 0.5],
                couplings.to_vec(),
                Weight::ONE,
            )
        };
        assert!(matches!(
            shape([1.0, f64::NAN, 0.0, 1.0]),
            Err(CoupledShape::Coupling { row: 0, column: 1, value }) if value.is_nan()
        ));
        assert_eq!(
            shape([1.0, 0.5, 0.25, 1.0]),
            Err(CoupledShape::Asymmetric { row: 0, column: 1 })
        );
        assert_eq!(
            CoupledInstant::new(vec![1.0], width, vec![0.5], vec![1.0, 0.0], Weight::ONE),
            Err(CoupledShape::Couplings {
                entries: 2,
                rows: 1
            })
        );
        assert_eq!(
            CoupledInstant::new(vec![1.0, 2.0], width, vec![0.5], vec![1.0], Weight::ONE),
            Err(CoupledShape::Features {
                values: 2,
                width: 1,
                rows: 1
            })
        );
        assert_eq!(
            CoupledInstant::new(
                vec![1.0],
                width,
                vec![f64::INFINITY],
                vec![1.0],
                Weight::ONE
            ),
            Err(CoupledShape::Realized {
                row: 0,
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
