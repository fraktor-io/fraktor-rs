// SPDX-License-Identifier: Apache-2.0

//! Retained results, kept apart by the scope that they hold in.

#[cfg(test)]
#[path = "memo_tables_test.rs"]
mod tests;

use alloc::{collections::BTreeMap, vec::Vec};

use fraktor_config_domain::resolve::MemoScope;

use crate::resolve::{
  evaluation_key::EvaluationKey, layer::Layer, layer_stack::LayerStack, resolved_slot::ResolvedSlot, retained::Retained,
};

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
  document: BTreeMap<EvaluationKey, Retained<'a>>,
  restricted: BTreeMap<EvaluationKey, Retained<'a>>,
  pending: Vec<PendingResult<'a>>,
}

impl<'a> MemoTables<'a> {
  pub(crate) fn completed(&self, key: EvaluationKey) -> Option<&Retained<'a>> {
    self.document.get(&key).or_else(|| self.restricted.get(&key))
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
        self.document.entry(key).or_insert(result).clone()
      },
      | MemoScope::Restricted => {
        self.settle_pending(mark);
        self.restricted.entry(key).or_insert(result).clone()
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
  /// is not retained, so the target finds its own value later. Returns `true` for a retained value.
  pub(crate) fn define(&mut self, key: EvaluationKey, source: &LayerStack<'a>, value: ResolvedSlot) -> bool {
    let is_final = self.is_final(source);
    if is_final {
      self.document.entry(key).or_insert(Retained::Slot(value));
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
      table.entry(entry.key).or_insert(entry.result);
    }
  }
}
