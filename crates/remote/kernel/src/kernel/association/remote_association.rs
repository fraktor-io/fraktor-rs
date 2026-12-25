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

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel_domain::{
  association_state::{
    AssociationIncarnation, IncarnationTransition, OutboundMessageKind, OutboundSendDecision, RemoteUidState,
    UidQuarantineStatus,
  },
  handshake::HandshakePhase,
};

use super::OutboundDispatch;
use crate::kernel::{
  control::{HandshakeReq, UniqueAddress},
  control_junction::{InboundControlJunction, OutboundControlAction, OutboundControlJunction},
  flush::flush_on_shutdown::{FlushOnShutdownCoordinator, FlushShutdownState},
  handshake::HandshakeSettings,
  large_message::{LargeMessageError, LargeMessageRouter, StreamLaneDecision},
  system_message::delivery::SystemMessageDelivery,
};

fn duration_nanos(duration: Duration) -> u64 {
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
/// ([`OutboundControlJunction`], [`InboundControlJunction`]), reliable system-message delivery
/// ([`SystemMessageDelivery`]), and flush-on-shutdown coordination
/// ([`FlushOnShutdownCoordinator`]).
#[derive(Debug)]
pub struct RemoteAssociation<M> {
  id: u32,
  remote: Address,
  incarnation: AssociationIncarnation,
  known_uids: BTreeSet<u64>,
  quarantined: BTreeSet<u64>,
  harmless_quarantined: BTreeSet<u64>,
  phase: HandshakePhase,
  outbound_queue: VecDeque<M>,
  router: LargeMessageRouter<M>,
  outbound_control: OutboundControlJunction<M>,
  inbound_control: InboundControlJunction,
  system_delivery: SystemMessageDelivery<M>,
  flush_coordinator: FlushOnShutdownCoordinator,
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
      outbound_queue: VecDeque::new(),
      router: LargeMessageRouter::with_defaults(),
      outbound_control: OutboundControlJunction::new(DEFAULT_CONTROL_BUFFER_SIZE),
      inbound_control: InboundControlJunction::new(),
      system_delivery: SystemMessageDelivery::new(
        None,
        DEFAULT_SYS_MSG_CAPACITY,
        DEFAULT_SYS_MSG_QUEUE_CAPACITY,
        DEFAULT_SYS_MSG_GIVE_UP_AGE,
      ),
      flush_coordinator: FlushOnShutdownCoordinator::new(),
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
  /// (`Association.scala:398-508`), enforcing quarantine gating/piercing and stream frame budgets.
  ///
  /// Returns `Ok(None)` when the message is dropped because the active peer UID is quarantined
  /// and `kind` does not pierce quarantine.
  ///
  /// # Errors
  ///
  /// Returns [`LargeMessageError::FrameExceedsBudget`] when `payload_len` exceeds the target
  /// stream's frame budget.
  pub fn send_routed(
    &mut self,
    kind: OutboundMessageKind,
    path: &str,
    path_uid: u64,
    payload_len: usize,
    message: M,
  ) -> Result<Option<StreamLaneDecision>, Box<LargeMessageError>> {
    if self.is_quarantined() && !kind.pierces_quarantine() {
      return Ok(None);
    }
    let decision = match kind {
      | OutboundMessageKind::SystemMessage
      | OutboundMessageKind::ControlMessage
      | OutboundMessageKind::ClearSystemMessageDelivery
      | OutboundMessageKind::DaemonMsgCreate
      | OutboundMessageKind::ActorSelectionPriority => self.router.enqueue_control(payload_len, message)?,
      | OutboundMessageKind::ActorSelectionOrdinary => {
        let route =
          OutboundSendDecision::evaluate(kind, false, false, false, false, self.router.outbound_lanes(), path_uid);
        let queue_index = match route {
          | OutboundSendDecision::Route { queue_index, .. } => queue_index,
          | OutboundSendDecision::DropQuarantined => LargeMessageRouter::<M>::ORDINARY_QUEUE_INDEX,
        };
        let lane_decision = self.router.decision_for_queue_index(queue_index);
        self.router.enqueue_for_decision(lane_decision, payload_len, message)?
      },
      | OutboundMessageKind::UserMessage => self.router.enqueue(path, path_uid, payload_len, message)?,
    };
    Ok(Some(decision))
  }

  /// Injects a side-channel control message into the outbound control junction
  /// (`Association.scala:332-343`); control messages pierce quarantine.
  pub fn send_control(&mut self, message: M) -> OutboundControlAction<M> {
    self.outbound_control.send_control_message(message)
  }

  /// Initiates flush-on-shutdown for this association's active peer UID (`FlushOnShutdown.scala:43-101`).
  pub fn initiate_flush(&mut self, expected_acks: u32) -> bool {
    let Some(uid) = self.incarnation.peer_uid() else {
      return false;
    };
    !self.flush_coordinator.initiate_shutdown(&[(uid, expected_acks)]).is_empty()
  }

  /// Records a `FlushAck` for this association's active peer UID.
  pub fn on_flush_ack(&mut self) -> FlushShutdownState {
    match self.incarnation.peer_uid() {
      | Some(uid) => self.flush_coordinator.on_flush_ack(uid),
      | None => self.flush_coordinator.state(),
    }
  }

  /// Signals that the flush-on-shutdown timeout elapsed.
  pub fn on_flush_timeout(&mut self) -> FlushShutdownState {
    self.flush_coordinator.on_timeout()
  }

  /// Current flush-on-shutdown lifecycle state.
  #[must_use]
  pub const fn flush_state(&self) -> FlushShutdownState {
    self.flush_coordinator.state()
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

  pub(super) fn quarantine_uid(&mut self, uid: u64, harmless: bool) {
    self.quarantined.insert(uid);
    if harmless {
      self.harmless_quarantined.insert(uid);
    }
    self.system_delivery.request_clear(uid);
  }

  pub(super) fn enqueue_outbound(
    &mut self,
    local: &UniqueAddress,
    settings: HandshakeSettings,
    message: M,
    now_nanos: u64,
  ) -> OutboundDispatch<M> {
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
