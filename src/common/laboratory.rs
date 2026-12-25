//! The pieces a study composes: a dataset folds to a `Series`, a series summarizes to an `Estimate`, and an estimate is
//! judged against a cost, a haircut and a permutation null.

pub mod admission;
pub mod attribution;
pub mod blocks;
pub mod calibration;
pub mod dataset;
pub mod deflated;
pub mod entry;
pub mod estimate;
pub mod experiment;
pub mod folds;
pub mod forward;
pub mod haircut;
pub mod ledger;
pub mod panel;
pub mod permutation;
pub mod recovery;
pub mod residual;
pub mod risk_free;
pub mod sample;
pub mod sample_table;
pub mod score;
pub mod sequential;
pub mod series;
pub mod share;
pub mod sharpe;
pub mod synthetic;
pub mod time_of_day;
pub mod trades;
pub mod verdict;
pub mod volatility;

/// The largest reading magnitude a series admits; no measured quantity comes near it, and below it every sum, square
/// and Welch term stays finite.
pub const READING_BOUND: f64 = 1e50;
