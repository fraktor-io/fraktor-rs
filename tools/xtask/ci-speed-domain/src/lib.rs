// SPDX-License-Identifier: Apache-2.0
//! Decides whether CI got slower than a fixed baseline and tracks the notice about it (#2269).
//!
//! [`comparison::judge`] compares the 30 runs of the baseline with the 30 latest runs of one
//! metric. [`watch::step`] turns a sequence of those verdicts into at most one open notice. Neither
//! names a cause: a slowdown can come from a CI change, the product code, or busy runners.
//!
//! The master of both rules is `tools/xtask/specs/ci_speed.qnt`; `tools/lean/tooling/CiSpeed.lean` proves
//! them.
#![no_std]

pub mod comparison;
pub mod watch;
