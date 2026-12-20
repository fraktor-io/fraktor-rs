// SPDX-License-Identifier: Apache-2.0

#[cfg(test)]
#[path = "sequence_shrinker_test.rs"]
mod tests;

use super::{ShrinkBudget, ShrinkReport, Shrinkable};

const PAIR_PASS_MAX_LEN: usize = 24;

/// Shrinks a failing sequence via delta-debugging (`ddmin`), pair deletion,
/// and optional element-level shrinking.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SequenceShrinker {
  budget: ShrinkBudget,
}

struct ShrinkState<T> {
  current: Vec<T>,
  failure: String,
  steps: usize,
  evaluations: usize,
  budget: ShrinkBudget,
}

impl<T> ShrinkState<T> {
  fn has_budget(&self) -> bool {
    self.evaluations < self.budget.max_evaluations() && self.steps < self.budget.max_steps()
  }

  fn try_candidate<F>(&mut self, candidate: Vec<T>, check: &mut F) -> bool
  where
    F: FnMut(&[T]) -> Result<(), String>,
  {
    if !self.has_budget() {
      return false;
    }
    self.evaluations += 1;
    if let Err(reason) = check(&candidate) {
      self.current = candidate;
      self.failure = reason;
      self.steps += 1;
      return true;
    }
    false
  }
}

fn chunk_ranges(len: usize, granularity: usize) -> Vec<(usize, usize)> {
  let parts = granularity.min(len);
  let base = len / parts;
  let remainder = len % parts;
  let mut ranges = Vec::with_capacity(parts);
  let mut start = 0;
  for index in 0..parts {
    let size = base + usize::from(index < remainder);
    let end = start + size;
    ranges.push((start, end));
    start = end;
  }
  ranges
}

fn complement<T: Clone>(items: &[T], start: usize, end: usize) -> Vec<T> {
  let mut out = Vec::with_capacity(items.len() - (end - start));
  out.extend_from_slice(&items[..start]);
  out.extend_from_slice(&items[end..]);
  out
}

fn remove_pair<T: Clone>(items: &[T], first: usize, second: usize) -> Vec<T> {
  let mut out = Vec::with_capacity(items.len() - 2);
  out.extend_from_slice(&items[..first]);
  out.extend_from_slice(&items[first + 1..second]);
  out.extend_from_slice(&items[second + 1..]);
  out
}

fn try_chunks<T: Clone, F>(state: &mut ShrinkState<T>, ranges: &[(usize, usize)], check: &mut F) -> bool
where
  F: FnMut(&[T]) -> Result<(), String>,
{
  for &(start, end) in ranges {
    if end - start >= state.current.len() {
      continue;
    }
    let slice = state.current[start..end].to_vec();
    if state.try_candidate(slice, check) {
      return true;
    }
  }
  false
}

fn try_complements<T: Clone, F>(state: &mut ShrinkState<T>, ranges: &[(usize, usize)], check: &mut F) -> bool
where
  F: FnMut(&[T]) -> Result<(), String>,
{
  for &(start, end) in ranges {
    let reduced = complement(&state.current, start, end);
    if state.try_candidate(reduced, check) {
      return true;
    }
  }
  false
}

fn ddmin_pass<T: Clone, F>(state: &mut ShrinkState<T>, check: &mut F) -> bool
where
  F: FnMut(&[T]) -> Result<(), String>,
{
  let mut improved_any = false;
  let mut granularity = 2;
  while state.current.len() >= 2 && state.has_budget() {
    let ranges = chunk_ranges(state.current.len(), granularity);
    if try_chunks(state, &ranges, check) {
      improved_any = true;
      granularity = 2;
      continue;
    }
    if try_complements(state, &ranges, check) {
      improved_any = true;
      granularity = granularity.saturating_sub(1).max(2);
      continue;
    }
    if granularity >= state.current.len() {
      break;
    }
    granularity = granularity.saturating_mul(2).min(state.current.len());
  }
  improved_any
}

fn pair_removal_pass<T: Clone, F>(state: &mut ShrinkState<T>, check: &mut F) -> bool
where
  F: FnMut(&[T]) -> Result<(), String>,
{
  let len = state.current.len();
  if !(2..=PAIR_PASS_MAX_LEN).contains(&len) {
    return false;
  }
  for first in 0..len {
    for second in (first + 1)..len {
      if !state.has_budget() {
        return false;
      }
      let candidate = remove_pair(&state.current, first, second);
      if state.try_candidate(candidate, check) {
        return true;
      }
    }
  }
  false
}

fn element_shrink_pass<T: Shrinkable, F>(state: &mut ShrinkState<T>, check: &mut F) -> bool
where
  F: FnMut(&[T]) -> Result<(), String>,
{
  let mut improved_any = false;
  let mut index = 0;
  while index < state.current.len() && state.has_budget() {
    let mut improved_index = false;
    let candidates = state.current[index].shrink_candidates();
    for simpler in candidates {
      let mut candidate = state.current.clone();
      candidate[index] = simpler;
      if state.try_candidate(candidate, check) {
        improved_any = true;
        improved_index = true;
        break;
      }
    }
    if !improved_index {
      index += 1;
    }
  }
  improved_any
}

impl SequenceShrinker {
  /// Creates a sequence shrinker governed by `budget`.
  #[must_use]
  pub const fn new(budget: ShrinkBudget) -> Self {
    Self { budget }
  }

  /// Returns the configured shrink budget.
  #[must_use]
  pub const fn budget(&self) -> ShrinkBudget {
    self.budget
  }

  /// Shrinks `failing` by deleting subsequences without modifying individual elements.
  #[must_use]
  pub fn shrink<T, F>(&self, failing: Vec<T>, initial_failure: String, mut check: F) -> ShrinkReport<Vec<T>>
  where
    T: Clone,
    F: FnMut(&[T]) -> Result<(), String>,
  {
    let original = failing.clone();
    let mut state =
      ShrinkState { current: failing, failure: initial_failure, steps: 0, evaluations: 0, budget: self.budget };
    if !state.current.is_empty() && state.try_candidate(Vec::new(), &mut check) {
      return ShrinkReport::new(original, state.current, state.steps, state.evaluations, state.failure);
    }
    while state.has_budget() {
      let shrank_ddmin = ddmin_pass(&mut state, &mut check);
      let shrank_pair = pair_removal_pass(&mut state, &mut check);
      if !shrank_ddmin && !shrank_pair {
        break;
      }
    }
    ShrinkReport::new(original, state.current, state.steps, state.evaluations, state.failure)
  }

  /// Shrinks `failing` by alternating subsequence deletion (`ddmin` + pair deletion)
  /// with element-level [`Shrinkable`] simplification until fixpoint or budget exhaustion.
  #[must_use]
  pub fn shrink_with_elements<T, F>(
    &self,
    failing: Vec<T>,
    initial_failure: String,
    mut check: F,
  ) -> ShrinkReport<Vec<T>>
  where
    T: Shrinkable,
    F: FnMut(&[T]) -> Result<(), String>,
  {
    let original = failing.clone();
    let mut state =
      ShrinkState { current: failing, failure: initial_failure, steps: 0, evaluations: 0, budget: self.budget };
    if !state.current.is_empty() && state.try_candidate(Vec::new(), &mut check) {
      return ShrinkReport::new(original, state.current, state.steps, state.evaluations, state.failure);
    }
    while state.has_budget() {
      let shrank_ddmin = ddmin_pass(&mut state, &mut check);
      let shrank_pair = pair_removal_pass(&mut state, &mut check);
      let shrank_elements = element_shrink_pass(&mut state, &mut check);
      if !shrank_ddmin && !shrank_pair && !shrank_elements {
        break;
      }
    }
    ShrinkReport::new(original, state.current, state.steps, state.evaluations, state.failure)
  }
}
