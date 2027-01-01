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

//! Unified per-remote-address Artery `Association` state managed by [`super::AssociationRegistry`]
//! (`Association.scala:140-520`, `ArteryTransport.scala:107-229`).

use alloc::{
  boxed::Box,
  collections::{BTreeSet, VecDeque},
  vec,
  vec::Vec,
};
use core::time::Duration;

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_remote_domain::{
  association_state::{
    AssociationIncarnation, IncarnationTransition, OutboundMessageKind, OutboundSendDecision, RemoteUidState,
    UidQuarantineStatus,
  },
  handshake::HandshakePhase,
  outbound_stream::IdleAssociation,
};

use super::{OutboundDispatch, RoutedSend, RoutedSendOutcome};
use crate::kernel::{
  control::{HandshakeReq, UniqueAddress},
  control_junction::{InboundControlJunction, OutboundControlAction, OutboundControlJunction},
  handshake::HandshakeSettings,
  large_message::{LargeMessageError, LargeMessageRouter},
  queue_distribution::ActorSelectionQueueDistributor,
  system_message::delivery::{SendRefusal, SystemMessageDelivery},
};

#[cfg(test)]
#[path = "remote_association_test.rs"]
mod tests;

pub(super) fn duration_nanos(duration: Duration) -> u64 {
  u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

const DEFAULT_CONTROL_BUFFER_SIZE: usize = 64;
const DEFAULT_SYS_MSG_CAPACITY: u64 = 1024;
const DEFAULT_SYS_MSG_QUEUE_CAPACITY: usize = 1024;
const DEFAULT_SYS_MSG_GIVE_UP_AGE: u32 = 10;

/// Unified sans-IO runtime state for one remote peer address inside [`super::AssociationRegistry`].
///
/// Composes the shared incarnation/quarantine state ([`AssociationIncarnation`]), multi-stream
/// outbound routing ([`LargeMessageRouter`]), control-stream junctions
/// ([`OutboundControlJunction`], [`InboundControlJunction`]), and reliable system-message delivery
/// ([`SystemMessageDelivery`]).
#[derive(Debug)]
pub struct RemoteAssociation<M> {
  id: u32,
  remote: Address,
  incarnation: AssociationIncarnation,
  known_uids: BTreeSet<u64>,
  quarantined: BTreeSet<u64>,
  harmless_quarantined: BTreeSet<u64>,
  phase: HandshakePhase,
  outbound_queue: DropOneByOne<VecDeque<M>>,
  router: LargeMessageRouter<M>,
  outbound_control: OutboundControlJunction<M>,
  inbound_control: InboundControlJunction,
  system_delivery: SystemMessageDelivery<M>,
  last_used_nanos: u64,
  retry_deadline_nanos: Option<u64>,
  timeout_deadline_nanos: Option<u64>,
}

impl<M> RemoteAssociation<M> {
  pub(super) fn new(id: u32, remote: Address, now_nanos: u64) -> Self {
    Self {
      id,
      remote,
      incarnation: AssociationIncarnation::new(),
      known_uids: BTreeSet::new(),
      quarantined: BTreeSet::new(),
      harmless_quarantined: BTreeSet::new(),
      phase: HandshakePhase::Start,
      outbound_queue: DropOneByOne::default(),
      router: LargeMessageRouter::with_defaults(),
      outbound_control: OutboundControlJunction::new(DEFAULT_CONTROL_BUFFER_SIZE),
      inbound_control: InboundControlJunction::new(),
      system_delivery: SystemMessageDelivery::new(
        None,
        DEFAULT_SYS_MSG_CAPACITY,
        DEFAULT_SYS_MSG_QUEUE_CAPACITY,
        DEFAULT_SYS_MSG_GIVE_UP_AGE,
      ),
      last_used_nanos: now_nanos,
      retry_deadline_nanos: None,
      timeout_deadline_nanos: None,
    }
  }

  /// Replaces the multi-stream outbound router (e.g. with configured priority/large destinations
  /// and lane budgets).
  pub fn set_router(&mut self, router: LargeMessageRouter<M>) {
    self.router = router;
  }

  /// Read-only view of the multi-stream outbound router (`Control`, `Ordinary`, `Large`).
  #[must_use]
  pub const fn router(&self) -> &LargeMessageRouter<M> {
    &self.router
  }

  /// Mutable view of the multi-stream outbound router (`Control`, `Ordinary`, `Large`).
  pub const fn router_mut(&mut self) -> &mut LargeMessageRouter<M> {
    &mut self.router
  }

  /// Side-channel outbound control junction (`Control.scala:195-258`).
  pub const fn outbound_control_mut(&mut self) -> &mut OutboundControlJunction<M> {
    &mut self.outbound_control
  }

  /// Side-channel inbound control junction (`Control.scala:121-179`).
  pub const fn inbound_control_mut(&mut self) -> &mut InboundControlJunction {
    &mut self.inbound_control
  }

  /// Reliable system-message delivery stage attached to this association's control stream.
  #[must_use]
  pub const fn system_delivery(&self) -> &SystemMessageDelivery<M> {
    &self.system_delivery
  }

  /// Mutable reliable system-message delivery stage attached to this association's control stream.
  pub const fn system_delivery_mut(&mut self) -> &mut SystemMessageDelivery<M> {
    &mut self.system_delivery
  }

  /// Monotonic association identifier assigned by [`super::AssociationRegistry`].
  #[must_use]
  pub const fn id(&self) -> u32 {
    self.id
  }

  /// Remote peer address owned by this association.
  #[must_use]
  pub const fn remote(&self) -> &Address {
    &self.remote
  }

  /// Current incarnation counter (`>= 1`).
  #[must_use]
  pub const fn incarnation(&self) -> u32 {
    self.incarnation.incarnation()
  }

  /// Active peer UID, if a handshake has completed.
  #[must_use]
  pub const fn peer_uid(&self) -> Option<u64> {
    self.incarnation.peer_uid()
  }

  /// All peer UIDs established via handshake on this association.
  #[must_use]
  pub const fn known_uids(&self) -> &BTreeSet<u64> {
    &self.known_uids
  }

  /// Current outbound handshake phase.
  #[must_use]
  pub const fn phase(&self) -> HandshakePhase {
    self.phase
  }

  /// All peer UIDs quarantined on this association (retained across incarnations,
  /// `ArteryTransport.scala:158-163,203-209`).
  #[must_use]
  pub const fn quarantined_uids(&self) -> &BTreeSet<u64> {
    &self.quarantined
  }

  /// Number of buffered side-channel control messages awaiting downstream demand.
  #[must_use]
  pub fn pending_control(&self) -> usize {
    self.outbound_control.buffered_len()
  }

  /// Number of system messages queued in [`SystemMessageDelivery`] awaiting transmission.
  #[must_use]
  pub fn pending_system_messages(&self) -> usize {
    self.system_delivery.control_queue().len()
  }

  /// Whether the active peer UID is currently quarantined (`AssociationState.isQuarantined`).
  #[must_use]
  pub fn is_quarantined(&self) -> bool {
    self.incarnation.peer_uid().is_some_and(|uid| self.quarantined.contains(&uid))
  }

  /// Quarantine classification for `uid` on this association.
  #[must_use]
  pub fn quarantine_status(&self, uid: u64) -> UidQuarantineStatus {
    if !self.quarantined.contains(&uid) {
      UidQuarantineStatus::NotQuarantined
    } else if self.harmless_quarantined.contains(&uid) {
      UidQuarantineStatus::HarmlessQuarantined
    } else {
      UidQuarantineStatus::Quarantined
    }
  }

  /// Classified UID state (`UidUnknown`, `UidKnown`, or `UidQuarantined`).
  #[must_use]
  pub fn uid_state(&self) -> RemoteUidState {
    let status = self.incarnation.peer_uid().map_or(UidQuarantineStatus::NotQuarantined, |u| self.quarantine_status(u));
    self.incarnation.uid_state(status)
  }

  /// Routes an outbound envelope `message` using the pure [`OutboundSendDecision`] policy
  /// (`Association.scala:398-508`), enforcing quarantine gating/piercing, reliable
  /// [`SystemMessageDelivery`] for system messages, and stream frame budgets for every lane.
  ///
  /// Only a [`ControlMessage`](OutboundMessageKind::ControlMessage) enters the small side channel of the
  /// [`OutboundControlJunction`] (`sendControl`, `Association.scala:333-347`). The other messages of the
  /// control stream wait in the normal control queue of the router (`Association.scala:434-491`).
  ///
  /// Returns [`RoutedSendOutcome::Refused`] when the message is dropped because the active peer
  /// UID is quarantined and the kind does not pierce quarantine (or when `SystemMessageDelivery`
  /// refuses a system message due to quarantine/queue overflow). The refusal gives the message and the
  /// reason back, and a message of the side channel comes back with the action of the control junction,
  /// so the caller can emit it or report its drop.
  ///
  /// # Errors
  ///
  /// Returns [`LargeMessageError::FrameExceedsBudget`] when `payload_len` exceeds the target
  /// stream's frame budget.
  pub fn send_routed(&mut self, send: RoutedSend<'_, M>) -> Result<RoutedSendOutcome<M>, Box<LargeMessageError>> {
    let RoutedSend { kind, path, path_uid, selection, payload_len, message } = send;
    let lane_hash = if kind == OutboundMessageKind::ActorSelectionOrdinary {
      u64::from(
        ActorSelectionQueueDistributor::path_hash_from_elements(selection).cast_unsigned() & i32::MAX.cast_unsigned(),
      )
    } else {
      path_uid
    };
    let route = self.router.evaluate_route(kind, self.is_quarantined(), path, lane_hash);
    let OutboundSendDecision::Route { queue_index, .. } = route else {
      return Ok(RoutedSendOutcome::Refused { reason: SendRefusal::Quarantined, message });
    };
    let decision = self.router.decision_for_queue_index(queue_index);
    if payload_len > decision.max_frame_size() {
      return Err(Box::new(LargeMessageError::FrameExceedsBudget {
        stream_id: decision.stream_id(),
        payload_len,
        max_frame_size: decision.max_frame_size(),
      }));
    }
    if kind == OutboundMessageKind::SystemMessage {
      match self.system_delivery.send(message) {
        | Ok(()) => return Ok(RoutedSendOutcome::Queued(decision)),
        | Err((reason, message)) => {
          if self.system_delivery.peer_quarantined() {
            if let Some(uid) = self.incarnation.peer_uid() {
              self.quarantined.insert(uid);
            }
          }
          return Ok(RoutedSendOutcome::Refused { reason, message });
        },
      }
    }
    if kind == OutboundMessageKind::ControlMessage {
      let action = self.outbound_control.send_control_message(message);
      return Ok(RoutedSendOutcome::Control { decision, action });
    }
    self.router.enqueue_for_decision(decision, payload_len, message)?;
    Ok(RoutedSendOutcome::Queued(decision))
  }

  /// Injects a side-channel control message into the outbound control junction
  /// (`Association.scala:332-343`); control messages pierce quarantine.
  pub fn send_control(&mut self, message: M) -> OutboundControlAction<M> {
    self.outbound_control.send_control_message(message)
  }

  /// The peer with the UID of its last completed handshake (`AssociationState.uniqueRemoteAddress`).
  #[must_use]
  pub fn unique_remote_address(&self) -> Option<UniqueAddress> {
    self.incarnation.peer_uid().map(|uid| UniqueAddress::new(self.remote.clone(), uid))
  }

  /// Puts `hint` into every queue in use behind the messages that wait there, and returns the
  /// number of queues. The peer acknowledges the hint of each queue (`Association.scala:523-546`). A quarantined association gets none.
  pub fn send_termination_hint(&mut self, hint: &M) -> u32
  where
    M: Clone,
  {
    if self.is_quarantined() {
      return 0;
    }
    self.router.enqueue_to_all(hint)
  }

  pub(super) fn apply_handshake_uid(&mut self, uid: u64, now_nanos: u64) -> (IncarnationTransition, Vec<M>) {
    let (next, transition) = self.incarnation.complete_handshake(uid);
    self.incarnation = next;
    self.known_uids.insert(uid);
    self.system_delivery.complete_handshake(uid);
    if transition.renews_last_used() || matches!(transition, IncarnationTransition::InitialRegistration) {
      self.last_used_nanos = now_nanos;
    }
    let mut flushed = Vec::new();
    if self.phase.is_running() {
      let next_phase = self.phase.on_peer_known();
      if next_phase != self.phase {
        self.phase = next_phase;
        self.retry_deadline_nanos = None;
        self.timeout_deadline_nanos = None;
      }
      if self.phase == HandshakePhase::Completed {
        flushed.extend(self.outbound_queue.drain(..));
      }
    }
    (transition, flushed)
  }

  /// Pekko quarantines the current UID only. A request for another one is ignored, except that the system
  /// messages for the incarnation before the current one are cleared (`Association.scala:554-615`).
  pub(super) fn quarantine_uid(&mut self, uid: u64, harmless: bool, now_nanos: u64) {
    if self.peer_uid() == Some(uid) && self.quarantined.insert(uid) {
      if harmless {
        self.harmless_quarantined.insert(uid);
      }
      // `newQuarantined` starts a new timestamp (`ArteryTransport.scala:211-221`).
      self.last_used_nanos = now_nanos;
    }
    self.system_delivery.request_clear(uid);
  }

  /// Records a use at `now_nanos` (`lastUsedTimestamp`).
  pub(super) const fn touch(&mut self, now_nanos: u64) {
    self.last_used_nanos = now_nanos;
  }

  /// Whether the registry removes this association, because it was not used for `after_nanos` and its
  /// current UID is quarantined or unknown (`Association.scala:1215-1262`).
  pub(super) fn is_unused(&self, now_nanos: u64, after_nanos: u64) -> bool {
    IdleAssociation::at(now_nanos, self.last_used_nanos, self.uid_state()).is_removable(after_nanos)
  }

  /// Takes the user messages that wait for the handshake.
  pub fn drain_waiting(&mut self) -> Vec<M> {
    self.outbound_queue.drain(..).collect()
  }

  pub(super) fn enqueue_outbound(
    &mut self,
    local: &UniqueAddress,
    settings: HandshakeSettings,
    message: M,
    now_nanos: u64,
  ) -> OutboundDispatch<M> {
    if matches!(
      self.router.evaluate_route(OutboundMessageKind::UserMessage, self.is_quarantined(), "", 0),
      OutboundSendDecision::DropQuarantined
    ) {
      return OutboundDispatch::new(self.id, None, Vec::new());
    }
    if !self.phase.is_running() {
      self.phase = HandshakePhase::Start;
      self.retry_deadline_nanos = None;
      self.timeout_deadline_nanos = None;
    }
    match self.phase {
      | HandshakePhase::Start => {
        self.last_used_nanos = now_nanos;
        let req = HandshakeReq::new(local.clone(), self.remote.clone());
        let next = self.phase.on_first_pull(self.incarnation.peer_uid().is_some()).unwrap_or(HandshakePhase::Completed);
        self.phase = next;
        if next == HandshakePhase::Completed {
          self.retry_deadline_nanos = None;
          self.timeout_deadline_nanos = None;
          OutboundDispatch::new(self.id, Some(req), vec![message])
        } else {
          self.retry_deadline_nanos = Some(now_nanos.saturating_add(duration_nanos(settings.retry_interval)));
          self.timeout_deadline_nanos = Some(now_nanos.saturating_add(duration_nanos(settings.timeout)));
          self.outbound_queue.push_back(message);
          OutboundDispatch::new(self.id, Some(req), Vec::new())
        }
      },
      | HandshakePhase::Waiting => {
        self.outbound_queue.push_back(message);
        OutboundDispatch::new(self.id, None, Vec::new())
      },
      | HandshakePhase::Completed => {
        self.last_used_nanos = now_nanos;
        OutboundDispatch::new(self.id, None, vec![message])
      },
      | HandshakePhase::TimedOut | HandshakePhase::Stopped => OutboundDispatch::new(self.id, None, Vec::new()),
    }
  }

  pub(super) fn on_tick(
    &mut self,
    local: &UniqueAddress,
    settings: HandshakeSettings,
    now_nanos: u64,
  ) -> (Option<HandshakeReq>, Vec<M>, bool) {
    if self.phase != HandshakePhase::Waiting {
      return (None, Vec::new(), false);
    }
    if self.timeout_deadline_nanos.is_some_and(|deadline| now_nanos >= deadline) {
      if let Some(next) = self.phase.on_deadline() {
        self.phase = next;
      }
      self.retry_deadline_nanos = None;
      self.timeout_deadline_nanos = None;
      let dead_letters = self.outbound_queue.drain(..).collect();
      return (None, dead_letters, true);
    }
    if self.retry_deadline_nanos.is_some_and(|deadline| now_nanos >= deadline) {
      self.retry_deadline_nanos = Some(now_nanos.saturating_add(duration_nanos(settings.retry_interval)));
      self.last_used_nanos = now_nanos;
      return (Some(HandshakeReq::new(local.clone(), self.remote.clone())), Vec::new(), false);
    }
    (None, Vec::new(), false)
  }
}
