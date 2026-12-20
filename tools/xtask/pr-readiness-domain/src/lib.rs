// SPDX-License-Identifier: Apache-2.0
#![no_std]

extern crate alloc;

mod ci;
mod decision;
mod delivery;
mod evidence;
mod journal;
mod merge_group;
mod pr_readiness;
mod reconcile;
mod retry;
mod row;
mod status;
mod verdict;

pub use ci::{
  combine, core, counted, counts, describe, gate, gate_job, main_state, merge_core, merge_group_core,
  merge_group_counts, merge_job, merge_run, require, required, state, worse, Core, Count, Gate, Job, Run, Suite,
  Workflow,
};
pub use decision::{
  decide, mergeability_input, refused_status, request_failure, retains, retryable_status, review_verdict, Input,
  Mergeability, ReviewTarget,
};
pub use delivery::{may_send, must_repair, observed, posted, Delivery};
pub use evidence::Evidence;
pub use journal::Journal;
pub use merge_group::{
  after_read as merge_group_after_read, decide as merge_group_decide, MergeGroupOutcome, MergeGroupRead,
  MERGE_GROUP_READS,
};
pub use pr_readiness::{
  admits, aggregate, changes, compensate, confirmed, incomplete_review, next_status, parse_mergeability, quota_allows,
  relevant, slot_ms, valid_oid, Digest, Groups, Heads, Threads, Written, GRAPH_BATCH, LIST_ATTEMPTS, SLOT_MS,
  WRITE_LIMIT,
};
pub use reconcile::{check_refusal, reconcile_outcome, refusal_fatal, Reconcile, Refusal, Scan};
pub use retry::{retry, timeout_ms, Attempt, Call, Failure};
pub use row::Row;
pub use status::{unavailable, unknown, Status};
pub use verdict::Verdict;
