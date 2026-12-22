//! Pure building blocks for fitting models: the matrix a learner reads, the losses every learner descends, and the
//! learners composed from them.

pub mod book_net;
pub mod boosting;
pub mod component;
pub mod execution;
pub mod loss;
pub mod matrix;
pub mod recipe;
pub mod registry;
pub mod ridge;
