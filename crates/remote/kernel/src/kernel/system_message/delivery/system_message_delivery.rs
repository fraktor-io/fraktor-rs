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
//! (`SystemMessageDelivery.scala:51-326`, `Association.scala:289-330,392-476,549-620,709-735,793-798`).

use alloc::{
  collections::{BTreeSet, VecDeque},
  vec::Vec,
};
use core::mem;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_remote_domain::{
  artery_control_stage::{incarnation_step, IncarnationStep},
  association_state::AssociationIncarnation,
  system_message::{DeliveryPhase, DeliveryWindow, ReplyKind, SeqNo},
};

use super::{AdmittedReply, DeliveryDecision, DeliveryItem, QueuedControl, SendRefusal, TakeOutcome};
use crate::kernel::system_message::{SystemMessageEnvelope, SystemMessageReply};

/// Sans-IO outbound state machine for Artery reliable system-message delivery.
///
/// System messages and clear notices wait in one control queue and are handled in their order, as on the
/// control stream of an `Association`. The stage takes an entry when the transport can take an envelope
/// and no resend is running ([`Self::take_next`]).
///
/// Allocates monotonic incarnation-scoped sequence numbers via [`DeliveryWindow`], retains
/// unacknowledged envelopes until released by cumulative `Ack`/`Nack` replies, schedules
/// ordered resends, enforces buffer overflow quarantine and give-up deadlines, and preserves
/// state across idle transport stops.
///
/// Before the handshake the UID of the peer is not known. System messages then wait in the control queue,
/// and nothing quarantines the peer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SystemMessageDelivery<T> {
  peer: Option<u64>,
  peer_incarnation: u32,
  quarantined: BTreeSet<u64>,
  incarnation: u32,
  phase: DeliveryPhase,
  window: DeliveryWindow,
  unacknowledged: DropOneByOne<VecDeque<SystemMessageEnvelope<T>>>,
  resend_queue: DropOneByOne<VecDeque<DeliveryItem<T>>>,
  idle: bool,
  ack_age: u32,
  give_up_age: u32,
  dead_letters: DropOneByOne<Vec<T>>,
  quarantine_on_stop: bool,
  decision: DeliveryDecision,
  waiting_replies: VecDeque<AdmittedReply>,
  control_queue: DropOneByOne<VecDeque<QueuedControl<T>>>,
  queue_capacity: usize,
  demand: bool,
}

impl<T> SystemMessageDelivery<T> {
  /// Creates an open delivery stage with the UID of the `peer`, which is `None` before the handshake, the
  /// given buffer capacity (`system-message-buffer-size`),
  /// control queue capacity (`outbound-control-queue-size`), and give-up tick threshold.
  #[must_use]
  pub const fn new(peer: Option<u64>, capacity: u64, queue_capacity: usize, give_up_age: u32) -> Self {
    Self {
      peer,
      peer_incarnation: AssociationIncarnation::INITIAL_INCARNATION,
      quarantined: BTreeSet::new(),
      incarnation: AssociationIncarnation::INITIAL_INCARNATION,
      phase: DeliveryPhase::Open,
      window: DeliveryWindow::new(capacity),
      unacknowledged: DropOneByOne(VecDeque::new()),
      resend_queue: DropOneByOne(VecDeque::new()),
      idle: false,
      ack_age: 0,
      give_up_age,
      dead_letters: DropOneByOne(Vec::new()),
      quarantine_on_stop: false,
      decision: DeliveryDecision::None,
      waiting_replies: VecDeque::new(),
      control_queue: DropOneByOne(VecDeque::new()),
      queue_capacity,
      demand: true,
    }
  }

  /// UID of the remote peer, or `None` before the handshake.
  #[must_use]
  pub const fn peer(&self) -> Option<u64> {
    self.peer
  }

  /// Whether the current peer UID has been marked quarantined by this stage or association. A UID
  /// stays quarantined when the peer has another one in between (`AssociationState.newIncarnation`,
  /// `ArteryTransport.scala:203-209`). A peer without a known UID is never quarantined (158-163).
  #[must_use]
  pub fn peer_quarantined(&self) -> bool {
    self.peer.is_some_and(|uid| self.quarantined.contains(&uid))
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
    &self.unacknowledged.0
  }

  /// Next sequence number queued for resend, if a resend batch or idle-buffered send is active. Messages
  /// without a number are passed over.
  #[must_use]
  pub fn retry_head(&self) -> Option<SeqNo> {
    self.resend_queue.iter().find_map(|item| match item {
      | DeliveryItem::Sequenced(envelope) => Some(envelope.seq_no()),
      | DeliveryItem::Unsequenced(_) => None,
    })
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

  /// Payloads routed to dead letters on overflow, incarnation change, clear, expiration, or
  /// the end of the stage or its control queue, and not taken yet with [`Self::take_dead_letters`].
  #[must_use]
  pub fn dead_letters(&self) -> &[T] {
    &self.dead_letters
  }

  /// Hands over the payloads routed to dead letters, oldest first, and keeps none of them. Pekko sends
  /// them to the dead letters at once (`SystemMessageDelivery.scala:268-273,311-315`), so the caller takes
  /// them after every call that can route some. They do not pile up over the restarts of the stage then.
  #[must_use = "the payloads are gone from the stage"]
  pub fn take_dead_letters(&mut self) -> Vec<T> {
    mem::take(&mut self.dead_letters).into_inner()
  }

  /// Whether the caller has to quarantine the peer because system messages were still unacknowledged or
  /// in the control queue when the stage or its queue ended. Without a known UID, [`Self::request_clear`]
  /// has nothing to quarantine.
  #[must_use]
  pub const fn quarantine_on_stop(&self) -> bool {
    self.quarantine_on_stop
  }

  /// Last recorded reply-application or expiration decision.
  #[must_use]
  pub const fn decision(&self) -> DeliveryDecision {
    self.decision
  }

  /// Replies admitted into the stage's async callback queue awaiting [`Self::apply_reply`].
  #[must_use]
  pub const fn waiting_replies(&self) -> &VecDeque<AdmittedReply> {
    &self.waiting_replies
  }

  /// System messages and clear notices that [`Self::take_next`] has not handled yet, oldest first.
  #[must_use]
  pub const fn control_queue(&self) -> &VecDeque<QueuedControl<T>> {
    &self.control_queue.0
  }

  /// Whether the stage has asked for the next entry of the control queue already. It then takes one
  /// even while a resend is running or the transport is idle.
  #[must_use]
  pub const fn has_demand(&self) -> bool {
    self.demand
  }

  /// Puts a system message at the end of the control queue (`Association.scala:391-412`).
  ///
  /// # Errors
  ///
  /// Returns the reason with `payload` when the peer is quarantined, the control stream has ended, or
  /// the queue is full. A full queue quarantines the peer if its UID is known. Otherwise only `payload` is
  /// refused (`Association.scala:393-396,549-552,614-620`).
  pub fn send(&mut self, payload: T) -> Result<(), (SendRefusal, T)> {
    if self.peer_quarantined() {
      return Err((SendRefusal::Quarantined, payload));
    }
    if !self.phase.accepts_offers() {
      return Err((SendRefusal::Ended, payload));
    }
    if self.control_queue.len() >= self.queue_capacity {
      self.quarantine_peer();
      return Err((SendRefusal::QueueFull, payload));
    }
    self.control_queue.push_back(QueuedControl::System(payload));
    Ok(())
  }

  /// Handles the oldest entry of the control queue (`onPush`, `SystemMessageDelivery.scala:243-293`).
  /// Call it when the transport can take an envelope, and when an entry arrives.
  ///
  /// Returns `None` without taking an entry while the stage may not ask for one: before the
  /// handshake (`OutboundHandshake.onPull`, `Handshake.scala:134-165`), after the upstream finished, or
  /// while a resend or the idle transport holds the outlet
  /// (`onPull`, `SystemMessageDelivery.scala:319-326`). The stage asks again at once after a clear notice
  /// or an overflow, so the entry behind one does not wait for the outlet. Also returns `None` when the
  /// queue is empty; the stage then takes the next entry when it comes.
  pub fn take_next(&mut self) -> Option<TakeOutcome<T>>
  where
    T: Clone,
  {
    if self.peer.is_none() || !self.phase.accepts_offers() {
      return None;
    }
    if !self.demand && (self.idle || !self.resend_queue.is_empty()) {
      return None;
    }
    self.demand = true;
    Some(match self.control_queue.pop_front()? {
      | QueuedControl::System(payload) => self.push_system(payload, !self.idle),
      | QueuedControl::Clear(incarnation) => TakeOutcome::ClearHandled {
        cleared: self.clear_into(incarnation, self.peer_incarnation, &mut DropOneByOne::default()),
      },
    })
  }

  /// Admits a message already pulled by the stream. A retry may have taken the outlet
  /// since the pull (SystemMessageDelivery.scala:259-267).
  pub(crate) fn push_system(&mut self, payload: T, outlet_available: bool) -> TakeOutcome<T>
  where
    T: Clone,
  {
    if self.window.is_full() {
      return self.overflow(payload);
    }
    self.demand = false;
    self.observe_incarnation_into(self.peer_incarnation, &mut DropOneByOne::default());
    if self.is_deadline_expired() {
      self.discard_and_stop();
      self.decision = DeliveryDecision::Expired;
      return TakeOutcome::Expired;
    }
    let was_empty = self.window.is_empty();
    let send_now = outlet_available && self.resend_queue.is_empty();
    let Some((next_window, seq)) = self.window.try_allocate() else {
      return self.overflow(payload);
    };
    self.window = next_window;
    let envelope = SystemMessageEnvelope::new(seq, payload);
    self.unacknowledged.push_back(envelope.clone());
    if was_empty {
      self.ack_age = 0;
    }
    if send_now {
      TakeOutcome::Sent(envelope)
    } else {
      self.resend_queue.push_back(DeliveryItem::Sequenced(envelope));
      TakeOutcome::Buffered(seq)
    }
  }

  /// Queues a message without a sequence number behind the resends. It needs no acknowledgement, so a
  /// clear drops it (`SystemMessageDelivery.scala:284-291,302-309`).
  pub(crate) fn queue_unsequenced(&mut self, payload: T) {
    self.resend_queue.push_back(DeliveryItem::Unsequenced(payload));
  }

  /// Whether an entry waits in the resend queue.
  pub(crate) fn is_resending(&self) -> bool {
    !self.resend_queue.is_empty()
  }

  /// Notes the incarnation of the association before a system message is numbered. If numbers were given
  /// out for another one, the stage is cleared (`SystemMessageDelivery.scala:246-254`).
  pub(crate) fn observe_incarnation_into(&mut self, current: u32, released: &mut Vec<DeliveryItem<T>>) {
    self.peer_incarnation = current;
    match incarnation_step(self.window.highest() != SeqNo::ZERO, self.incarnation, current) {
      | IncarnationStep::Adopt if self.incarnation != current => self.adopt_incarnation(),
      | IncarnationStep::Keep | IncarnationStep::Adopt => {},
      | IncarnationStep::Clear => released.extend(self.clear_queues()),
    }
  }

  /// Handles a clear notice for `incarnation` while the association is at `current`, and returns whether
  /// it cleared the stage (`SystemMessageDelivery.scala:278-283,302-309`).
  pub(crate) fn clear_into(&mut self, incarnation: u32, current: u32, released: &mut Vec<DeliveryItem<T>>) -> bool {
    self.peer_incarnation = current;
    let clears = DeliveryWindow::should_clear_for_incarnation(self.incarnation, incarnation);
    if clears {
      released.extend(self.clear_queues());
    }
    clears
  }

  fn overflow(&mut self, payload: T) -> TakeOutcome<T> {
    self.demand = true;
    self.quarantine_peer();
    self.dead_letters.push(payload);
    TakeOutcome::OverflowQuarantined
  }

  /// Admits an inbound `Ack` or `Nack` into the callback queue if its UID matches the current peer. The queue
  /// has no limit, like the asynchronous callbacks of a Pekko stage.
  ///
  /// Returns `true` when the reply was accepted into `waiting_replies`, or `false` when the stage is
  /// stopped or the reply UID is not the one of the peer. Before the handshake no message is unacknowledged,
  /// so a reply would have nothing to release.
  pub fn defer_reply(&mut self, reply: SystemMessageReply) -> bool {
    if self.phase.is_stopped() {
      return false;
    }
    let Some(peer) = self.peer.filter(|&peer| DeliveryWindow::is_reply_uid_valid(peer, reply.uid())) else {
      return false;
    };
    self.waiting_replies.push_back(AdmittedReply::new(reply, peer));
    true
  }

  /// Applies the oldest waiting reply and releases only the acknowledged prefix `(acked, seq]`. Like a
  /// callback of the Pekko stage, the whole reply is applied in one call, so no signal can fall into the
  /// middle of it (`SystemMessageDelivery.scala:179-213`). It neither starts nor advances a resend.
  ///
  /// Returns `None` when no reply waits.
  pub fn apply_reply(&mut self) -> Option<DeliveryDecision> {
    let reply = self.waiting_replies.pop_front()?.reply();
    Some(self.apply_admitted_into(reply, &mut DropOneByOne::default()))
  }

  /// Applies a reply whose UID was checked when it arrived, and hands the envelopes it lets go of to
  /// `released`. A caller that holds a lock frees them after it, because the destructor of a payload is
  /// foreign code.
  pub(crate) fn apply_admitted_into(
    &mut self,
    reply: SystemMessageReply,
    released: &mut Vec<DeliveryItem<T>>,
  ) -> DeliveryDecision {
    let before = self.window.acked();
    let highest = self.window.highest();
    let (next_window, advanced) = self.window.apply_reply(reply.seq_no());
    self.window = next_window;
    while self.unacknowledged.front().is_some_and(|env| env.seq_no().is_at_most(next_window.acked())) {
      released.extend(self.unacknowledged.pop_front().map(DeliveryItem::Sequenced));
    }
    if reply.kind() == ReplyKind::Ack || reply.seq_no().is_at_most(highest) {
      self.ack_age = 0;
    }
    let decision = DeliveryDecision::AppliedReply { before, highest, seq: reply.seq_no() };
    self.decision = decision;
    if self.phase.on_reply_drained(advanced, self.window.is_empty()).is_stopped() {
      released.extend(self.stop_stage_clean());
    }
    decision
  }

  /// Handles a resend timer tick: ends delivery if expired, otherwise queues all unacknowledged envelopes.
  pub fn resend_tick(&mut self) -> bool
  where
    T: Clone,
  {
    if !self.phase.is_running() || self.window.is_empty() {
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
    for env in self.unacknowledged.iter() {
      self.resend_queue.push_back(DeliveryItem::Sequenced(env.clone()));
    }
    true
  }

  /// Emits the next entry from the active resend queue. If the peer incarnation changed, the queues
  /// are cleared first; the entry taken from the queue is still sent, a system message
  /// with its old sequence number although it went to the dead letters too (`tryResend`, `SystemMessageDelivery.scala:215-236`).
  ///
  /// Returns `None` while stopped, idle, or empty.
  pub fn resend(&mut self) -> Option<DeliveryItem<T>> {
    self.resend_into(self.peer_incarnation, &mut DropOneByOne::default())
  }

  /// [`Self::resend`] for the `current` incarnation of the association that hands the entries it lets go
  /// of to `released`.
  pub(crate) fn resend_into(&mut self, current: u32, released: &mut Vec<DeliveryItem<T>>) -> Option<DeliveryItem<T>> {
    self.peer_incarnation = current;
    if !self.phase.is_running() || self.idle {
      return None;
    }
    let item = self.resend_queue.pop_front()?;
    if self.incarnation != current {
      released.extend(self.clear_queues());
    }
    Some(item)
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

  /// Notifies the stage that its upstream source completed normally. The control queue ends with it:
  /// system messages that still wait there go to the dead letters, and the caller has to quarantine the
  /// peer for them (`SendQueue.scala:112-125`, `Association.scala:793-798`).
  pub fn upstream_finished(&mut self) -> bool {
    self.upstream_finished_into(&mut DropOneByOne::default())
  }

  /// [`Self::upstream_finished`] that hands the envelopes it lets go of to `released`.
  pub(crate) fn upstream_finished_into(&mut self, released: &mut Vec<DeliveryItem<T>>) -> bool {
    let Some(next_phase) = self.phase.on_upstream_finished(!self.window.is_empty()) else {
      return false;
    };
    self.end_control_queue();
    if next_phase.is_stopped() {
      released.extend(self.stop_stage_clean());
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
    self.stop_into(&mut DropOneByOne::default())
  }

  /// [`Self::stop`] that hands the envelopes it lets go of to `released`.
  pub(crate) fn stop_into(&mut self, released: &mut Vec<DeliveryItem<T>>) -> bool {
    if self.phase.is_stopped() {
      return false;
    }
    released.extend(self.discard_and_stop());
    true
  }

  /// Starts a new stage after this one stopped, as Pekko does for the next message that the association
  /// gets (`Association.scala:965-1000`). Numbering starts over, and what the association knows about the
  /// peer stays: its incarnation and the quarantined UIDs.
  ///
  /// Returns `false` without changing anything while the stage still runs.
  pub fn restart(&mut self) -> bool {
    if !self.phase.is_stopped() {
      return false;
    }
    self.clear_queues();
    self.phase = DeliveryPhase::Open;
    self.idle = false;
    self.demand = true;
    self.quarantine_on_stop = false;
    true
  }

  /// Puts a `ClearSystemMessageDelivery` notice at the end of the control queue because `uid` was
  /// quarantined (`Association.scala:554-620`): for the current incarnation if `uid` is the current peer,
  /// and for the one before it otherwise. A notice for an earlier UID is queued every time. Before the
  /// handshake the quarantine is ignored, whatever its UID is.
  ///
  /// Returns whether the notice was queued. It is not when the control stream has ended, when the
  /// queue is full, when the current peer is quarantined already, or before the handshake. The
  /// quarantine of the current peer is recorded in any case.
  pub fn request_clear(&mut self, uid: u64) -> bool {
    match self.peer {
      | Some(peer) if peer == uid => self.quarantine_peer(),
      // The count starts at 1 and only grows.
      | Some(_) => self.queue_clear(self.peer_incarnation - 1),
      | None => false,
    }
  }

  /// Records the UID that a handshake with the peer brought (`Association.scala:289-330`). The first UID
  /// belongs to the first incarnation, and every other UID starts a new one.
  ///
  /// This is state of the association, so a stopped stage takes it too and stays stopped. The stage
  /// preserves queued replies and detects the incarnation change lazily on the next
  /// `take_next` or `resend`.
  ///
  /// Returns `false` when the handshake with `peer` was completed already.
  pub fn complete_handshake(&mut self, peer: u64) -> bool {
    if self.peer == Some(peer) {
      return false;
    }
    if self.peer.replace(peer).is_some() {
      self.peer_incarnation = self.peer_incarnation.saturating_add(1);
      self.idle = false;
      self.decision = DeliveryDecision::None;
    }
    true
  }

  const fn is_deadline_expired(&self) -> bool {
    !self.window.is_empty() && self.ack_age >= self.give_up_age
  }

  /// Routes the unacknowledged payloads to the dead letters and returns the copies queued for resend.
  fn clear_queues(&mut self) -> DropOneByOne<VecDeque<DeliveryItem<T>>> {
    for env in self.unacknowledged.drain(..) {
      self.dead_letters.push(env.into_payload());
    }
    let released = mem::take(&mut self.resend_queue);
    let (cleared, _discarded) = self.window.clear();
    self.window = cleared;
    self.adopt_incarnation();
    released
  }

  const fn adopt_incarnation(&mut self) {
    self.incarnation = self.peer_incarnation;
    self.ack_age = 0;
    self.decision = DeliveryDecision::None;
  }

  fn stop_stage_clean(&mut self) -> DropOneByOne<VecDeque<DeliveryItem<T>>> {
    self.phase = DeliveryPhase::Stopped;
    self.waiting_replies.clear();
    mem::take(&mut self.resend_queue)
  }

  fn discard_and_stop(&mut self) -> DropOneByOne<VecDeque<DeliveryItem<T>>> {
    let had_pending = !self.window.is_empty();
    let released = self.clear_queues();
    self.end_control_queue();
    self.stop_stage_clean();
    self.quarantine_on_stop |= had_pending;
    released
  }

  fn end_control_queue(&mut self) {
    for entry in self.control_queue.drain(..) {
      if let QueuedControl::System(payload) = entry {
        self.dead_letters.push(payload);
        self.quarantine_on_stop = true;
      }
    }
  }

  fn quarantine_peer(&mut self) -> bool {
    self.peer.is_some_and(|uid| self.quarantined.insert(uid)) && self.queue_clear(self.peer_incarnation)
  }

  fn queue_clear(&mut self, incarnation: u32) -> bool {
    let queued = self.phase.accepts_offers() && self.control_queue.len() < self.queue_capacity;
    if queued {
      self.control_queue.push_back(QueuedControl::Clear(incarnation));
    }
    queued
  }
}
