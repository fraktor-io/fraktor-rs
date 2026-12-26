// SPDX-License-Identifier: Apache-2.0

//! Retained results, kept apart by the scope that they hold in.

#[cfg(test)]
#[path = "memo_tables_test.rs"]
mod tests;

use alloc::{collections::BTreeMap, vec::Vec};
use core::mem;

use fraktor_config_domain::resolve::MemoScope;

use crate::resolve::{
  evaluation_key::EvaluationKey, layer::Layer, layer_stack::LayerStack, resolved_slot::ResolvedSlot, retained::Retained,
};

/// Results by the evaluation that found them. The first result of an evaluation holds.
#[derive(Debug, Default)]
pub(crate) struct RetainedResults<'a> {
  results: BTreeMap<EvaluationKey, Retained<'a>>,
  /// Keys of `results`, oldest first.
  order: Vec<EvaluationKey>,
}

impl<'a> RetainedResults<'a> {
  fn get(&self, key: EvaluationKey) -> Option<&Retained<'a>> {
    self.results.get(&key)
  }

  fn insert(&mut self, key: EvaluationKey, result: Retained<'a>) -> &Retained<'a> {
    let order = &mut self.order;
    self.results.entry(key).or_insert_with(|| {
      order.push(key);
      result
    })
  }

  /// Drops all results but the oldest `len`.
  fn truncate(&mut self, len: usize) {
    for key in self.order.drain(len.min(self.order.len())..) {
      self.results.remove(&key);
    }
  }
}

/// State of the memo tables before an attempt to publish final values.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Savepoint {
  document: usize,
  restricted: usize,
  pending: usize,
}

#[derive(Debug)]
struct PendingResult<'a> {
  key: EvaluationKey,
  restricted: bool,
  head: usize,
  result: Retained<'a>,
}

/// Memo tables of one resolution.
///
/// `document` holds only results of unrestricted evaluations. A result under a restriction goes to
/// `restricted`, where its key names the restriction, so no other lookup can read it.
#[derive(Debug, Default)]
pub(crate) struct MemoTables<'a> {
  document: RetainedResults<'a>,
  restricted: RetainedResults<'a>,
  pending: Vec<PendingResult<'a>>,
}

impl<'a> MemoTables<'a> {
  pub(crate) fn completed(&self, key: EvaluationKey) -> Option<&Retained<'a>> {
    self.document.get(key).or_else(|| self.restricted.get(key))
  }

  /// Returns the completed value of the merge stack `id`.
  pub(crate) fn completed_slot(&self, id: u32) -> Option<ResolvedSlot> {
    match self.completed(EvaluationKey::Stack(id)) {
      | Some(Retained::Slot(slot)) => Some(slot.clone()),
      | _ => None,
    }
  }

  /// Returns `true` when the value of `stack` does not wait for an active evaluation.
  fn is_final(&self, stack: &LayerStack<'a>) -> bool {
    match stack.layers.as_slice() {
      | [Layer::Copied(inner)] => self.is_final(inner),
      | [Layer::Resolved { .. }] => true,
      | _ => self.completed(EvaluationKey::Stack(stack.id)).is_some(),
    }
  }

  /// Returns a result that waits for a cycle to end, with the active evaluation it waits for.
  pub(crate) fn pending(&self, key: EvaluationKey) -> Option<(usize, &Retained<'a>)> {
    self.pending.iter().find(|entry| entry.key == key).map(|entry| (entry.head, &entry.result))
  }

  pub(crate) fn mark(&self) -> usize {
    self.pending.len()
  }

  /// Drops the pending results of an evaluation that failed.
  pub(crate) fn roll_back(&mut self, mark: usize) {
    self.pending.truncate(mark);
  }

  pub(crate) fn savepoint(&self) -> Savepoint {
    Savepoint {
      document: self.document.order.len(),
      restricted: self.restricted.order.len(),
      pending: self.pending.len(),
    }
  }

  /// Drops every result found since `savepoint`: the published values and all that read them.
  pub(crate) fn withdraw(&mut self, savepoint: Savepoint) {
    self.document.truncate(savepoint.document);
    self.restricted.truncate(savepoint.restricted);
    self.pending.truncate(savepoint.pending);
  }

  /// Takes the restricted results away, so that the next evaluation reads only final values.
  pub(crate) fn set_restricted_aside(&mut self) -> RetainedResults<'a> {
    mem::take(&mut self.restricted)
  }

  /// Puts the restricted results back and drops the ones that were found in the meantime.
  pub(crate) fn restore_restricted(&mut self, earlier: RetainedResults<'a>) {
    self.restricted = earlier;
  }

  /// Retains `result` as [`MemoScope::decide`] tells and returns the result that now holds.
  pub(crate) fn retain(
    &mut self,
    key: EvaluationKey,
    result: Retained<'a>,
    restricted: bool,
    head: Option<usize>,
    own: usize,
    mark: usize,
  ) -> Retained<'a> {
    match MemoScope::decide(restricted, head, own, result.has_value()) {
      | MemoScope::Document => {
        self.settle_pending(mark);
        self.document.insert(key, result).clone()
      },
      | MemoScope::Restricted => {
        self.settle_pending(mark);
        self.restricted.insert(key, result).clone()
      },
      | MemoScope::Pending => {
        if let Some(head) = head {
          self.hand_over(mark, head);
          self.pending.push(PendingResult { key, restricted, head, result: result.clone() });
        }
        result
      },
      | MemoScope::Discard => {
        if let Some(head) = head {
          self.hand_over(mark, head);
        }
        result
      },
    }
  }

  /// Retains the value that an unrestricted definition gives to the target of its substitution.
  ///
  /// `source` is the merge stack that gave `value`. A value that still waits for an active evaluation
  /// is not retained, so the target finds its own value later. Returns `false` in that case.
  pub(crate) fn define(&mut self, key: EvaluationKey, source: &LayerStack<'a>, value: ResolvedSlot) -> bool {
    let is_final = self.is_final(source);
    if is_final {
      self.document.insert(key, Retained::Slot(value));
    }
    is_final
  }

  /// Lets the results inside an unfinished evaluation wait for `head`, as the evaluation itself does.
  /// Its own index is free after its end, and the next evaluation takes it.
  fn hand_over(&mut self, mark: usize, head: usize) {
    for entry in &mut self.pending[mark..] {
      entry.head = entry.head.min(head);
    }
  }

  fn settle_pending(&mut self, mark: usize) {
    for entry in self.pending.drain(mark..) {
      let table = if entry.restricted { &mut self.restricted } else { &mut self.document };
      table.insert(entry.key, entry.result);
    }
  }
}
