// SPDX-License-Identifier: Apache-2.0
#![no_std]

extern crate alloc;

mod decision;
mod delivery;
mod evidence;
mod journal;
mod pr_readiness;
mod reconcile;
mod retry;
mod row;
mod status;
mod verdict;

pub use decision::{decide, request_failure, Input};
pub use delivery::{may_send, must_repair, observed, posted, Delivery};
pub use evidence::Evidence;
pub use journal::Journal;
pub use pr_readiness::{
  admits, aggregate, changes, compensate, confirmed, incomplete_review, next_status, quota_allows, relevant, slot_ms,
  valid_oid, Digest, Groups, Heads, Threads, Written, GRAPH_BATCH, LIST_ATTEMPTS, SLOT_MS, WRITE_LIMIT,
};
pub use reconcile::{reconcile_outcome, Reconcile, Scan};
pub use retry::{retry, timeout_ms, Attempt, Call, Failure};
pub use row::Row;
pub use status::{unavailable, unknown, Status};
pub use verdict::Verdict;
