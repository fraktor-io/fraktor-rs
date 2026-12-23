// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Sans-IO outbound reliable system-message delivery stage (`SystemMessageDelivery`)
//! (`SystemMessageDelivery.scala:51-326`, `Association.scala:584-606,709-735`).

use alloc::{
  collections::{BTreeSet, VecDeque},
  vec::Vec,
};

use fraktor_remote_kernel_domain::{
  association_state::AssociationIncarnation,
  system_message::{DeliveryPhase, DeliveryWindow, ReplyKind, SeqNo},
};

use super::{AdmittedReply, DeliveryCallback, DeliveryDecision, OfferOutcome};
use crate::kernel::system_message::{SystemMessageEnvelope, SystemMessageReply};

/// Sans-IO outbound state machine for Artery reliable system-message delivery.
///
/// Allocates monotonic incarnation-scoped sequence numbers via [`DeliveryWindow`], retains
/// unacknowledged envelopes until released by cumulative `Ack`/`Nack` replies, schedules
/// ordered resends, enforces buffer overflow quarantine and give-up deadlines, and preserves
/// state across idle transport stops while isolating async reply callbacks from reentrant resends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SystemMessageDelivery<T> {
  peer: u64,
  peer_incarnation: u32,
  quarantined: BTreeSet<u64>,
  incarnation: u32,
  phase: DeliveryPhase,
  window: DeliveryWindow,
  unacknowledged: VecDeque<SystemMessageEnvelope<T>>,
  resend_queue: VecDeque<SystemMessageEnvelope<T>>,
  idle: bool,
  ack_age: u32,
  give_up_age: u32,
  dead_letters: Vec<T>,
  quarantine_on_stop: bool,
  decision: DeliveryDecision,
  waiting_replies: VecDeque<AdmittedReply>,
  reply_capacity: usize,
  callback: DeliveryCallback,
  clear_notices: BTreeSet<u32>,
}

impl<T> SystemMessageDelivery<T> {
  /// Creates an open delivery stage for `peer` with the given buffer capacity, reply queue capacity,
  /// and give-up tick threshold.
  #[must_use]
  pub const fn new(peer: u64, capacity: u64, reply_capacity: usize, give_up_age: u32) -> Self {
    Self {
      peer,
      peer_incarnation: AssociationIncarnation::INITIAL_INCARNATION,
      quarantined: BTreeSet::new(),
      incarnation: AssociationIncarnation::INITIAL_INCARNATION,
      phase: DeliveryPhase::Open,
      window: DeliveryWindow::new(capacity),
      unacknowledged: VecDeque::new(),
      resend_queue: VecDeque::new(),
      idle: false,
      ack_age: 0,
      give_up_age,
      dead_letters: Vec::new(),
      quarantine_on_stop: false,
      decision: DeliveryDecision::None,
      waiting_replies: VecDeque::new(),
      reply_capacity,
      callback: DeliveryCallback::None,
      clear_notices: BTreeSet::new(),
    }
  }

  /// Current known remote peer UID.
  #[must_use]
  pub const fn peer(&self) -> u64 {
    self.peer
  }

  /// Whether the current peer UID has been marked quarantined by this stage or association. A UID
  /// stays quarantined when the peer has another one in between (`AssociationState.newIncarnation`,
  /// `ArteryTransport.scala:203-209`).
  #[must_use]
  pub fn peer_quarantined(&self) -> bool {
    self.quarantined.contains(&self.peer)
  }

  /// Number of the peer incarnation this stage observed last. The first one is
  /// [`AssociationIncarnation::INITIAL_INCARNATION`], and each new peer UID adds one.
  #[must_use]
  pub const fn incarnation(&self) -> u32 {
    self.incarnation
  }

  /// Current lifecycle phase (`Open`, `Draining`, or `Stopped`).
  #[must_use]
  pub const fn phase(&self) -> DeliveryPhase {
    self.phase
  }

  /// Pure sequence-number window (`acked`, `highest`, `capacity`).
  #[must_use]
  pub const fn window(&self) -> DeliveryWindow {
    self.window
  }

  /// Unacknowledged envelopes retained in monotonic sequence order.
  #[must_use]
  pub const fn unacknowledged(&self) -> &VecDeque<SystemMessageEnvelope<T>> {
    &self.unacknowledged
  }

  /// Next sequence number queued for resend, if a resend batch or idle-buffered send is active.
  #[must_use]
  pub fn retry_head(&self) -> Option<SeqNo> {
    self.resend_queue.front().map(SystemMessageEnvelope::seq_no)
  }

  /// Whether the underlying control transport is currently idle.
  #[must_use]
  pub const fn is_idle(&self) -> bool {
    self.idle
  }

  /// Elapsed unacknowledged ticks since the last accepted reply or first pending message.
  #[must_use]
  pub const fn ack_age(&self) -> u32 {
    self.ack_age
  }

  /// Payloads routed to dead letters on overflow, incarnation change, clear, expiration, or stop.
  #[must_use]
  pub fn dead_letters(&self) -> &[T] {
    &self.dead_letters
  }

  /// Whether stopping this stage required quarantining the peer because unacknowledged messages remained.
  #[must_use]
  pub const fn quarantine_on_stop(&self) -> bool {
    self.quarantine_on_stop
  }

  /// Last recorded reply-application or expiration decision.
  #[must_use]
  pub const fn decision(&self) -> DeliveryDecision {
    self.decision
  }

  /// Replies admitted into the stage's async callback queue awaiting [`Self::begin_reply`].
  #[must_use]
  pub const fn waiting_replies(&self) -> &VecDeque<AdmittedReply> {
    &self.waiting_replies
  }

  /// Current in-flight reply callback state.
  #[must_use]
  pub const fn callback(&self) -> DeliveryCallback {
    self.callback
  }

  /// Pending `ClearSystemMessageDelivery(incarnation)` notices awaiting [`Self::clear_delivery`].
  #[must_use]
  pub const fn clear_notices(&self) -> &BTreeSet<u32> {
    &self.clear_notices
  }

  /// Returns `true` while an async reply callback is currently executing.
  #[must_use]
  pub const fn in_callback(&self) -> bool {
    !matches!(self.callback, DeliveryCallback::None)
  }

  /// Offers a new system message payload to the delivery stage.
  pub fn offer(&mut self, payload: T) -> OfferOutcome<T>
  where
    T: Clone,
  {
    if !self.phase.accepts_offers() || self.in_callback() {
      return OfferOutcome::Rejected;
    }
    if self.window.is_full() {
      self.quarantine_peer();
      self.dead_letters.push(payload);
      return OfferOutcome::OverflowQuarantined;
    }
    if self.incarnation != self.peer_incarnation {
      self.clear_queues();
    }
    if self.is_deadline_expired() {
      self.discard_and_stop();
      self.decision = DeliveryDecision::Expired;
      return OfferOutcome::Expired;
    }
    let was_empty = self.window.is_empty();
    let send_now = !self.idle && self.resend_queue.is_empty();
    let Some((next_window, seq)) = self.window.try_allocate() else {
      return OfferOutcome::Rejected;
    };
    self.window = next_window;
    let envelope = SystemMessageEnvelope::new(seq, payload);
    self.unacknowledged.push_back(envelope.clone());
    if was_empty {
      self.ack_age = 0;
    }
    if send_now {
      OfferOutcome::Sent(envelope)
    } else {
      self.resend_queue.push_back(envelope);
      OfferOutcome::Buffered(seq)
    }
  }

  /// Admits an inbound `Ack` or `Nack` into the bounded callback queue if its UID matches the current peer.
  ///
  /// Returns `true` when the reply was accepted into `waiting_replies`, or `false` when the stage is
  /// stopped, the reply queue is full, or the reply UID does not match `self.peer`.
  pub fn defer_reply(&mut self, reply: SystemMessageReply) -> bool {
    if self.phase.is_stopped() || self.waiting_replies.len() >= self.reply_capacity {
      return false;
    }
    if !DeliveryWindow::is_reply_uid_valid(self.peer, reply.uid()) {
      return false;
    }
    self.waiting_replies.push_back(AdmittedReply::new(reply, self.peer));
    true
  }

  /// Begins executing the next queued reply callback, capturing the current `retry_head`.
  pub fn begin_reply(&mut self) -> Option<AdmittedReply> {
    if self.phase.is_stopped() || self.in_callback() {
      return None;
    }
    let admitted = self.waiting_replies.pop_front()?;
    self.callback = DeliveryCallback::Applying { admitted, retry_head: self.retry_head() };
    Some(admitted)
  }

  /// Completes the active reply callback, releasing only the acknowledged prefix `(acked, seq]`.
  pub fn complete_reply(&mut self) -> Option<DeliveryDecision> {
    let DeliveryCallback::Applying { admitted, .. } = self.callback else {
      return None;
    };
    let before = self.window.acked();
    let highest = self.window.highest();
    let reply = admitted.reply();
    let (next_window, advanced) = self.window.apply_reply(reply.seq_no());
    self.window = next_window;
    while self.unacknowledged.front().is_some_and(|env| env.seq_no().is_at_most(next_window.acked())) {
      self.unacknowledged.pop_front();
    }
    if reply.kind() == ReplyKind::Ack || reply.seq_no().is_at_most(highest) {
      self.ack_age = 0;
    }
    self.callback = DeliveryCallback::None;
    let decision = DeliveryDecision::AppliedReply { before, highest, seq: reply.seq_no() };
    self.decision = decision;
    if self.phase.on_reply_drained(advanced, self.window.is_empty()).is_stopped() {
      self.stop_stage_clean();
    }
    Some(decision)
  }

  /// Handles a resend timer tick: ends delivery if expired, otherwise queues all unacknowledged envelopes.
  pub fn resend_tick(&mut self) -> bool
  where
    T: Clone,
  {
    if !self.phase.is_running() || self.in_callback() || self.window.is_empty() {
      return false;
    }
    let expired = self.is_deadline_expired();
    if !self.resend_queue.is_empty() && !expired {
      return false;
    }
    if expired {
      self.discard_and_stop();
      self.decision = DeliveryDecision::Expired;
      return true;
    }
    for env in &self.unacknowledged {
      self.resend_queue.push_back(env.clone());
    }
    true
  }

  /// Emits the next envelope from the active resend queue. If the peer incarnation changed, the queues
  /// are cleared first; the envelope taken from the queue is still sent, with its old sequence number,
  /// although it went to the dead letters too (`tryResend`, `SystemMessageDelivery.scala:215-236`).
  ///
  /// Returns `None` while stopped, idle, inside a reply callback, or empty.
  pub fn resend(&mut self) -> Option<SystemMessageEnvelope<T>> {
    if !self.phase.is_running() || self.idle || self.in_callback() {
      return None;
    }
    let envelope = self.resend_queue.pop_front()?;
    if self.incarnation != self.peer_incarnation {
      self.clear_queues();
    }
    Some(envelope)
  }

  /// Marks the control transport as idle without discarding unacknowledged messages.
  pub fn idle_transport(&mut self) -> bool {
    if !self.phase.is_running() || self.idle {
      return false;
    }
    self.idle = true;
    true
  }

  /// Resumes the control transport from an idle stop.
  pub fn resume_transport(&mut self) -> bool {
    if !self.phase.is_running() || !self.idle {
      return false;
    }
    self.idle = false;
    true
  }

  /// Notifies the stage that its upstream source completed normally.
  pub fn upstream_finished(&mut self) -> bool {
    if self.in_callback() {
      return false;
    }
    let Some(next_phase) = self.phase.on_upstream_finished(!self.window.is_empty()) else {
      return false;
    };
    if next_phase.is_stopped() {
      self.stop_stage_clean();
    } else {
      self.phase = next_phase;
    }
    true
  }

  /// Advances the unacknowledged age counter by one tick up to `give_up_age`.
  pub fn wait_without_ack(&mut self) -> bool {
    if !self.phase.is_running() || self.window.is_empty() || self.ack_age >= self.give_up_age {
      return false;
    }
    self.ack_age += 1;
    true
  }

  /// Abruptly stops the stage, dead-lettering any remaining unacknowledged envelopes and recording
  /// `quarantine_on_stop` if unacknowledged messages were present.
  pub fn stop(&mut self) -> bool {
    if self.phase.is_stopped() {
      return false;
    }
    self.discard_and_stop();
    true
  }

  /// Enqueues a `ClearSystemMessageDelivery` notice because `uid` was quarantined
  /// (`Association.scala:554-606`): for the current incarnation if `uid` is the current peer, and for
  /// the one before it otherwise.
  ///
  /// Returns `false` when stopped, when the current peer is quarantined already, or when the same
  /// notice still waits.
  pub fn request_clear(&mut self, uid: u64) -> bool {
    if self.phase.is_stopped() || (uid == self.peer && self.peer_quarantined()) {
      return false;
    }
    if uid == self.peer {
      self.quarantine_peer();
      return true;
    }
    self.clear_notices.insert(self.peer_incarnation - 1)
  }

  /// Processes a pending `ClearSystemMessageDelivery(incarnation)` notice, clearing queues only when
  /// `incarnation <= self.incarnation` (`SystemMessageDelivery.scala:278-283`).
  pub fn clear_delivery(&mut self, incarnation: u32) -> bool {
    if self.phase.is_stopped() || self.in_callback() || !self.clear_notices.remove(&incarnation) {
      return false;
    }
    if DeliveryWindow::should_clear_for_incarnation(self.incarnation, incarnation) {
      self.clear_queues();
    }
    true
  }

  /// Records that the association transitioned to a new peer incarnation with the UID `next_peer`.
  ///
  /// The stage preserves queued replies and detects the incarnation change lazily on the next
  /// `offer` or `resend`.
  pub fn new_incarnation(&mut self, next_peer: u64) -> bool {
    if self.phase.is_stopped() || next_peer == self.peer {
      return false;
    }
    self.peer = next_peer;
    self.peer_incarnation = self.peer_incarnation.saturating_add(1);
    self.idle = false;
    self.decision = DeliveryDecision::None;
    true
  }

  const fn is_deadline_expired(&self) -> bool {
    !self.window.is_empty() && self.ack_age >= self.give_up_age
  }

  fn clear_queues(&mut self) {
    for env in self.unacknowledged.drain(..) {
      self.dead_letters.push(env.into_payload());
    }
    self.resend_queue.clear();
    let (cleared, _discarded) = self.window.clear();
    self.window = cleared;
    self.incarnation = self.peer_incarnation;
    self.ack_age = 0;
    self.decision = DeliveryDecision::None;
  }

  fn stop_stage_clean(&mut self) {
    self.phase = DeliveryPhase::Stopped;
    self.resend_queue.clear();
    self.waiting_replies.clear();
    self.callback = DeliveryCallback::None;
    self.clear_notices.clear();
  }

  fn discard_and_stop(&mut self) {
    let had_pending = !self.window.is_empty();
    self.clear_queues();
    self.stop_stage_clean();
    self.quarantine_on_stop = had_pending;
  }

  fn quarantine_peer(&mut self) {
    if self.quarantined.insert(self.peer) {
      self.clear_notices.insert(self.peer_incarnation);
    }
  }
}
