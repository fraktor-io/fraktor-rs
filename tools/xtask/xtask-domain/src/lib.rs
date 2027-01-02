// SPDX-License-Identifier: Apache-2.0
//! Pure `#![no_std]` change-selection and dependency-graph domain for `tools/xtask`.
//!
//! # Architectural Boundary
//!
//! The Shared selector core (`selection`, `graph`, `derive`, `evidence`) has zero
//! external dependencies and MUST NOT depend on Tool-only target modules
//! (`release`, `merge_line`) or on the `xtask` CLI crate. Any modification to this
//! Shared core routes to `"both"` (Product + Tools CI), while isolated Tool-only
//! targets route to `"tools"`.

#![no_std]
extern crate alloc;

pub mod audit;
pub mod derive;
pub mod docs_change;
pub mod evidence;
pub mod evidence_policy;
pub mod graph;
pub mod light_check;
pub mod script_report;
pub mod script_source;
pub mod selection;
