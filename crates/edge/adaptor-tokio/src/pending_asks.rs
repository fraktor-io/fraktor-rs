// SPDX-License-Identifier: Apache-2.0

//! Asks that wait for an answer of the edge device.

use std::collections::VecDeque;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_edge_kernel::message::EdgeActorId;

/// Reply handle of an ask, with the number of its message.
struct PendingAsk {
  number: u64,
  target: EdgeActorId,
  sender: ActorRef,
}

/// Finds the ask that a message of the edge device answers.
///
/// The wire has no correlation identifier, so a device answers the asks of one target in the order in
/// which it got them.
///
/// Messages are numbered as the session accepts them. The session sends and evicts from the front of
/// its queue, so the queue always holds the messages accepted last. Its length therefore tells which
/// asks have been sent and which one an eviction has lost.
///
/// An ask that runs is never given up, because its answer would then go to another one. Asks that
/// have ended, for instance by their timeout, are removed.
#[derive(Default)]
pub(crate) struct PendingAsks {
  accepted: u64,
  waiting: VecDeque<PendingAsk>,
}

impl PendingAsks {
  /// Records that the session has accepted a message of `sender` for `target`.
  pub(crate) fn accept(&mut self, target: EdgeActorId, sender: ActorRef) {
    let number = self.accepted;
    self.accepted += 1;
    if sender.path().to_string_without_address().starts_with("/temp/") {
      self.waiting.retain(|ask| !ask.sender.is_terminated());
      self.waiting.push_back(PendingAsk { number, target, sender });
    }
  }

  /// Forgets the ask, if it was one, whose message the session has just evicted from its queue, which
  /// now holds `queued` messages.
  pub(crate) fn evict(&mut self, queued: usize) {
    let kept = self.sent(queued);
    self.waiting.retain(|ask| ask.number + 1 != kept);
  }

  /// Returns how many of the accepted messages have left the session's queue, which holds `queued`
  /// messages.
  pub(crate) fn sent(&self, queued: usize) -> u64 {
    self.accepted.saturating_sub(u64::try_from(queued).unwrap_or(u64::MAX))
  }

  /// Removes and returns the oldest ask of `target` that still runs, among the first `sent` messages.
  pub(crate) fn take_answered(&mut self, target: EdgeActorId, sent: u64) -> Option<ActorRef> {
    let answered =
      self.waiting.iter().position(|ask| ask.number < sent && ask.target == target && !ask.sender.is_terminated())?;
    self.waiting.remove(answered).map(|ask| ask.sender)
  }

  /// Forgets all asks.
  pub(crate) fn clear(&mut self) {
    self.waiting.clear();
  }
}
