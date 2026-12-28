// SPDX-License-Identifier: Apache-2.0

//! Asks that wait for an answer of the edge device.

use std::collections::VecDeque;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_edge_kernel::message::EdgeActorId;
use fraktor_edge_kernel_domain::sequence::EdgeAskSequence;

/// Reply handle of an ask, with the number of its message.
struct PendingAsk {
  number: u64,
  target: EdgeActorId,
  sender: ActorRef,
}

/// Finds the ask that a message of the edge device answers. [`EdgeAskSequence`] has the rule.
///
/// An ask that the device never answers keeps its place until the next connection.
#[derive(Default)]
pub(crate) struct PendingAsks {
  sequence: EdgeAskSequence,
  waiting: VecDeque<PendingAsk>,
}

impl PendingAsks {
  /// Records that the session has accepted a message of `sender` for `target`.
  pub(crate) fn accept(&mut self, target: EdgeActorId, sender: ActorRef) {
    let number = self.sequence.accept();
    if sender.path().to_string_without_address().starts_with("/temp/") {
      self.waiting.push_back(PendingAsk { number, target, sender });
    }
  }

  /// Forgets the ask, if it was one, whose message the session has just evicted from its queue, which
  /// now holds `queued` messages.
  pub(crate) fn evict(&mut self, queued: usize) {
    let evicted = self.sequence.evicted(count(queued));
    self.waiting.retain(|ask| Some(ask.number) != evicted);
  }

  /// Returns how many of the accepted messages have left the session's queue, which holds `queued`
  /// messages.
  pub(crate) fn sent(&self, queued: usize) -> u64 {
    self.sequence.sent(count(queued))
  }

  /// Records that the session uses a new connection, before which `sent` messages had left its queue.
  pub(crate) fn begin_connection(&mut self, sent: u64) {
    self.sequence.begin_connection(sent);
    self.waiting.retain(|ask| ask.number >= sent || !ask.sender.is_terminated());
  }

  /// Removes and returns the ask that a message from `target` answers, if `sent` messages had left the
  /// queue before it arrived.
  ///
  /// The ask may have ended. What it is told then goes to dead letters.
  pub(crate) fn take_answered(&mut self, target: EdgeActorId, sent: u64) -> Option<ActorRef> {
    let sequence = self.sequence;
    let expects = |ask: &PendingAsk| sequence.expects_answer(ask.number, sent, ask.sender.is_terminated());
    let answered = self.waiting.iter().position(|ask| ask.target == target && expects(ask))?;
    self.waiting.remove(answered).map(|ask| ask.sender)
  }

  /// Forgets all asks.
  pub(crate) fn clear(&mut self) {
    self.waiting.clear();
  }
}

fn count(messages: usize) -> u64 {
  u64::try_from(messages).unwrap_or(u64::MAX)
}
