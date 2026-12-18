// SPDX-License-Identifier: Apache-2.0
//! Pure decisions of `xtask safe-bypass-merge`: admission, queue guard, batch plan and the claim
//! lifecycle of one target. No I/O. The shell reads GitHub, builds these facts and acts on the
//! returned values.
#![no_std]

mod admission;
mod batch;
mod lifecycle;
mod queue;

pub use admission::{
  first_not_green, judge, Check, Core, CoreChecks, Head, Hold, Mergeable, OptionalCheck, Policy, PrSnapshot, PrState,
  Rejection, Threads, Verdict,
};
pub use batch::{plan, tally, Batch, BatchError, BatchPlan, Mode, Tally, MAX_TARGETS};
pub use lifecycle::{next, Action, Live};
pub use queue::{guard, DeferReason, QueueHead, QueueVerdict};
