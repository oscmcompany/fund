//! The event fold's parts: its validated inputs, when a read is taken, decayed sums, and the histories a lookback
//! reads.

pub mod decay;
pub mod event;
pub mod lookback;
pub mod timing;
