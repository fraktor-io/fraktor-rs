// SPDX-License-Identifier: Apache-2.0

use crate::{QueueVerdict, Verdict};

/// Most targets one request may name.
pub const MAX_TARGETS: usize = 10;

/// Why a list of targets is not a batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchError {
  Empty,
  TooMany,
  Duplicate,
}

/// A non-empty list of at most `MAX_TARGETS` targets with pairwise distinct keys, in input order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Batch<T> {
  items: [T; MAX_TARGETS],
  len: usize,
}

impl<T: Copy> Batch<T> {
  /// Builds a batch, rejecting an empty list, more than `MAX_TARGETS` targets, or two targets
  /// with the same key.
  pub fn new<K: PartialEq>(targets: &[T], key: impl Fn(&T) -> K) -> Result<Self, BatchError> {
    let Some(&first) = targets.first() else {
      return Err(BatchError::Empty);
    };
    if targets.len() > MAX_TARGETS {
      return Err(BatchError::TooMany);
    }
    let duplicate =
      targets.iter().enumerate().any(|(index, target)| targets.iter().take(index).any(|seen| key(seen) == key(target)));
    if duplicate {
      return Err(BatchError::Duplicate);
    }
    let mut items = [first; MAX_TARGETS];
    items.iter_mut().zip(targets).for_each(|(slot, target)| *slot = *target);
    Ok(Self { items, len: targets.len() })
  }

  /// The targets in input order.
  #[must_use]
  pub fn as_slice(&self) -> &[T] {
    &self.items[..self.len]
  }
}

/// Whether the request merges or only reports.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
  DryRun,
  Execute,
}

/// Aggregate of the admission verdicts of a batch. Two flags and no counters, so there is no
/// arithmetic to overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Tally {
  pub any_admitted: bool,
  pub any_rejected: bool,
}

/// What the request does with the batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchPlan {
  Execute,
  WouldMerge,
  NothingToDo,
  Rejected,
  Deferred,
}

/// Adds one verdict to the tally. An already merged target counts as neither admitted nor
/// rejected, so re-dispatching a partly merged batch converges.
#[must_use]
pub fn tally(acc: Tally, verdict: Verdict) -> Tally {
  match verdict {
    | Verdict::Admit => Tally { any_admitted: true, any_rejected: acc.any_rejected },
    | Verdict::AlreadyMerged => acc,
    | Verdict::Reject(_) => Tally { any_admitted: acc.any_admitted, any_rejected: true },
  }
}

/// All or nothing: one rejection rejects the batch before any mutation, and a guarded queue
/// defers it.
#[must_use]
pub fn plan(tally: Tally, queue_verdict: QueueVerdict, mode: Mode) -> BatchPlan {
  if tally.any_rejected {
    return BatchPlan::Rejected;
  }
  if !tally.any_admitted {
    return BatchPlan::NothingToDo;
  }
  match queue_verdict {
    | QueueVerdict::Clear => {},
    | QueueVerdict::Defer(_) => return BatchPlan::Deferred,
  }
  match mode {
    | Mode::DryRun => BatchPlan::WouldMerge,
    | Mode::Execute => BatchPlan::Execute,
  }
}
