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

//! Per-remote-address association state managed by [`super::AssociationRegistry`].

use alloc::{
  collections::{BTreeSet, VecDeque},
  vec,
  vec::Vec,
};
use core::time::Duration;

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel_domain::{
  association_state::{AssociationIncarnation, IncarnationTransition, RemoteUidState, UidQuarantineStatus},
  handshake::HandshakePhase,
};

use super::OutboundDispatch;
use crate::kernel::{
  control::{HandshakeReq, UniqueAddress},
  handshake::HandshakeSettings,
};

fn duration_nanos(duration: Duration) -> u64 {
  u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

/// Sans-IO runtime state for one remote peer address inside [`super::AssociationRegistry`].
///
/// Delegates incarnation transitions and UID state classification to
/// [`AssociationIncarnation`] and outbound phase transitions to [`HandshakePhase`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteAssociation<M> {
  id: u32,
  remote: Address,
  incarnation: AssociationIncarnation,
  quarantined: BTreeSet<u64>,
  harmless_quarantined: BTreeSet<u64>,
  phase: HandshakePhase,
  outbound_queue: VecDeque<M>,
  last_used_nanos: u64,
  retry_deadline_nanos: Option<u64>,
  timeout_deadline_nanos: Option<u64>,
}

impl<M> RemoteAssociation<M> {
  pub(super) const fn new(id: u32, remote: Address, now_nanos: u64) -> Self {
    Self {
      id,
      remote,
      incarnation: AssociationIncarnation::new(),
      quarantined: BTreeSet::new(),
      harmless_quarantined: BTreeSet::new(),
      phase: HandshakePhase::Start,
      outbound_queue: VecDeque::new(),
      last_used_nanos: now_nanos,
      retry_deadline_nanos: None,
      timeout_deadline_nanos: None,
    }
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

  /// Current outbound handshake phase.
  #[must_use]
  pub const fn phase(&self) -> HandshakePhase {
    self.phase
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

  pub(super) fn apply_handshake_uid(&mut self, uid: u64, now_nanos: u64) -> (IncarnationTransition, Vec<M>) {
    let (next, transition) = self.incarnation.complete_handshake(uid);
    self.incarnation = next;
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
