// SPDX-License-Identifier: Apache-2.0

//! Pure `no_std`, zero-allocation domain models for `fraktor-edge`.
//!
//! This crate declares zero external dependencies so its decision logic can be
//! translated to Lean 4 via Charon and Aeneas.

#![no_std]
#![deny(
  missing_docs,
  clippy::missing_safety_doc,
  clippy::missing_errors_doc,
  clippy::missing_panics_doc,
  clippy::doc_markdown,
  clippy::empty_docs,
  clippy::doc_lazy_continuation,
  clippy::suspicious_doc_comments,
  clippy::needless_doctest_main
)]

mod edge_credit_budget;
mod edge_profile;
mod edge_reconnect_backoff;
pub mod offline;
pub mod sequence;
pub mod session;
pub mod wire;

pub use edge_credit_budget::EdgeCreditBudget;
pub use edge_profile::EdgeProfile;
pub use edge_reconnect_backoff::EdgeReconnectBackoff;
