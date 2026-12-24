// SPDX-License-Identifier: Apache-2.0

//! Dual-mode model-based testing (MBT) replay harness supporting both
//! hash-verified cached ITF JSON traces (zero Node.js / `quint` process spawn)
//! and live `quint-connect` randomized exploration.

pub mod cache;
pub mod replay;
