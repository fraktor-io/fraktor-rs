// SPDX-License-Identifier: Apache-2.0

//! Pure `#![no_std]`, zero-allocation value objects and judgments for HOCON configuration (#974).
//!
//! This crate has no dependencies and does not use `std` or `alloc`, so every non-wiring source
//! file can be extracted to Lean 4 with Charon and Aeneas.

#![no_std]

pub mod concat;
pub mod env;
pub mod include;
pub mod literal;
pub mod merge;
pub mod resolve;
pub mod text;
pub mod units;
