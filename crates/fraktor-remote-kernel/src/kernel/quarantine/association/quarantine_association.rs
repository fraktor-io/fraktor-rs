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

//! Artery quarantine state machine and per-association UID quarantine registry
//! (`ArteryTransport.scala:108-229,961-991`,
//! `Association.scala:289-341,399-411,549-678,1210-1263`).

use alloc::collections::BTreeSet;

use fraktor_remote_kernel_domain::quarantine::QuarantineStreamState;

use super::{QuarantineNotice, QuarantineSendOutcome};
use crate::kernel::quarantine::inbound_quarantine_check::{
  InboundEnvelopeOrigin, InboundPacket, InboundQuarantineCheck, InboundQuarantineDecision, InboundQuarantineEnvelope,
  QuarantineOriginPolicy,
};

/// Sans-IO quarantine state machine for one remote address association.
///
/// Tracks the current peer UID and incarnation, retains per-UID quarantine and harmless markers
/// across idle lane stops and new-UID handshakes until registry removal, gates ordinary sends
/// (including reentrant sends during quarantine event publication), and evaluates parked inbound
/// envelopes against their originating association policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuarantineAssociation {
  uid: Option<u64>,
  incarnation: u64,
  known: BTreeSet<u64>,
  quarantined: BTreeSet<u64>,
  harmless: BTreeSet<u64>,
  streams: QuarantineStreamState,
  stop_armed: bool,
  unused_ticks: u32,
  remove_after: u32,
  parked_frame: Option<InboundQuarantineEnvelope>,
  notice: QuarantineNotice,
}

impl Default for QuarantineAssociation {
  fn default() -> Self {
    Self::new(Self::DEFAULT_REMOVE_AFTER)
  }
}

impl QuarantineAssociation {
  /// Threshold of unused ticks required before registry removal.
  pub const DEFAULT_REMOVE_AFTER: u32 = 2;

  /// Creates a fresh active association with no established peer UID.
  #[must_use]
  pub const fn new(remove_after: u32) -> Self {
    Self {
      uid: None,
      incarnation: 1,
      known: BTreeSet::new(),
      quarantined: BTreeSet::new(),
      harmless: BTreeSet::new(),
      streams: QuarantineStreamState::Active,
      stop_armed: false,
      unused_ticks: 0,
      remove_after,
      parked_frame: None,
      notice: QuarantineNotice::None,
    }
  }

  /// Current peer UID, or `None` before the first handshake or after removal.
  #[must_use]
  pub const fn uid(&self) -> Option<u64> {
    self.uid
  }

  /// Current association incarnation counter (starts at 1 and increments on peer UID change).
  #[must_use]
  pub const fn incarnation(&self) -> u64 {
    self.incarnation
  }

  /// All peer UIDs established via handshake on this association instance.
  #[must_use]
  pub const fn known(&self) -> &BTreeSet<u64> {
    &self.known
  }

  /// All peer UIDs quarantined on this association instance.
  #[must_use]
  pub const fn quarantined(&self) -> &BTreeSet<u64> {
    &self.quarantined
  }

  /// Subset of [`Self::quarantined`] marked as harmless (graceful shutdown).
  #[must_use]
  pub const fn harmless(&self) -> &BTreeSet<u64> {
    &self.harmless
  }

  /// Current outbound stream lifecycle state.
  #[must_use]
  pub const fn streams(&self) -> QuarantineStreamState {
    self.streams
  }

  /// Whether the `stop-quarantined-after-idle` timer is currently armed.
  #[must_use]
  pub const fn stop_armed(&self) -> bool {
    self.stop_armed
  }

  /// Unused ticks elapsed since the last handshake or quarantine transition.
  #[must_use]
  pub const fn unused_ticks(&self) -> u32 {
    self.unused_ticks
  }

  /// Parked inbound envelope awaiting [`Self::check_inbound`].
  #[must_use]
  pub const fn parked_frame(&self) -> Option<&InboundQuarantineEnvelope> {
    self.parked_frame.as_ref()
  }

  /// Current quarantine event publication state.
  #[must_use]
  pub const fn notice(&self) -> QuarantineNotice {
    self.notice
  }

  /// Whether the current peer UID is quarantined (gating ordinary outbound sends).
  #[must_use]
  pub fn is_gated(&self) -> bool {
    self.uid.is_some_and(|uid| self.quarantined.contains(&uid))
  }

  /// Whether `uid` is recorded as quarantined (`AssociationState.isQuarantined`).
  #[must_use]
  pub fn is_quarantined(&self, uid: u64) -> bool {
    self.quarantined.contains(&uid)
  }

  /// Whether `uid` is quarantined as harmless (`AssociationState.quarantinedButHarmless`).
  #[must_use]
  pub fn quarantined_but_harmless(&self, uid: u64) -> bool {
    self.harmless.contains(&uid)
  }

  /// Builds the live [`QuarantineOriginPolicy`] for `uid` on this association.
  #[must_use]
  pub fn current_policy(&self, uid: u64) -> QuarantineOriginPolicy {
    QuarantineOriginPolicy::new(
      self.known.contains(&uid),
      self.quarantined.contains(&uid),
      self.harmless.contains(&uid),
    )
  }

  /// Completes a handshake with `uid`, preserving all existing quarantine and harmless markers.
  pub fn handshake(&mut self, uid: u64) -> bool {
    if self.streams == QuarantineStreamState::Removed || uid == 0 {
      return false;
    }
    let changed = self.uid.is_some_and(|current| current != uid);
    self.uid = Some(uid);
    if changed {
      self.incarnation += 1;
      self.stop_armed = false;
    }
    self.known.insert(uid);
    self.unused_ticks = 0;
    true
  }

  /// Requests quarantine of `uid`, installing markers before entering pending notice.
  pub fn request_quarantine(&mut self, uid: u64, harmless: bool) -> bool {
    if self.notice != QuarantineNotice::None {
      return false;
    }
    let should_mark =
      self.streams != QuarantineStreamState::Removed && uid != 0 && self.uid == Some(uid) && !self.is_gated();
    if should_mark {
      self.quarantined.insert(uid);
      if harmless {
        self.harmless.insert(uid);
      }
      self.notice = QuarantineNotice::Pending { uid };
      self.stop_armed = true;
      self.unused_ticks = 0;
    }
    true
  }

  /// Begins publishing the pending quarantine event, returning `(uid, harmless)`.
  pub fn begin_notice(&mut self) -> Option<(u64, bool)> {
    match self.notice {
      | QuarantineNotice::Pending { uid } => {
        let harmless = self.harmless.contains(&uid);
        self.notice = QuarantineNotice::Publishing { uid, harmless };
        Some((uid, harmless))
      },
      | QuarantineNotice::None | QuarantineNotice::Publishing { .. } => None,
    }
  }

  /// Finishes publishing the in-flight quarantine event.
  pub fn finish_notice(&mut self) -> bool {
    match self.notice {
      | QuarantineNotice::Publishing { .. } => {
        self.notice = QuarantineNotice::None;
        true
      },
      | QuarantineNotice::None | QuarantineNotice::Pending { .. } => false,
    }
  }

  /// Offers an ordinary outbound message, dropping it if removed, unknown, or quarantined.
  pub fn offer_ordinary(&mut self) -> QuarantineSendOutcome {
    if self.streams != QuarantineStreamState::Removed && !self.is_gated() {
      if let Some(uid) = self.uid {
        self.streams = QuarantineStreamState::Active;
        return QuarantineSendOutcome::OrdinarySent(uid);
      }
    }
    QuarantineSendOutcome::Dropped
  }

  /// Sends a piercing probe (`ActorSelectionMessage`) on the outbound path.
  pub fn send_probe(&mut self) -> QuarantineSendOutcome {
    if self.streams == QuarantineStreamState::Removed {
      return QuarantineSendOutcome::Dropped;
    }
    self.streams = QuarantineStreamState::Active;
    self.stop_armed = self.is_gated();
    QuarantineSendOutcome::ProbeSent
  }

  /// Sends a control message on the control lane (`Association.scala:333-341`).
  pub fn send_control(&mut self) -> QuarantineSendOutcome {
    if self.streams == QuarantineStreamState::Removed {
      return QuarantineSendOutcome::Dropped;
    }
    self.streams = QuarantineStreamState::Active;
    self.stop_armed = self.is_gated();
    QuarantineSendOutcome::ControlSent
  }

  /// Parks an inbound packet on the current association before `InboundQuarantineCheck`,
  /// rejecting it once the association has been removed from the registry.
  pub fn defer_inbound(&mut self, packet: InboundPacket) -> bool {
    if !self.streams.admits_inbound(self.parked_frame.is_some()) {
      return false;
    }
    self.parked_frame = Some(InboundQuarantineEnvelope::current(packet));
    true
  }

  /// Runs [`InboundQuarantineCheck`] on the parked envelope against its originating policy.
  pub fn check_inbound(&mut self) -> Option<InboundQuarantineDecision> {
    let envelope = self.parked_frame.take()?;
    let policy = match envelope.origin() {
      | InboundEnvelopeOrigin::CurrentAssociation => self.current_policy(envelope.packet().origin_uid()),
      | InboundEnvelopeOrigin::RemovedAssociation(policy) => policy,
    };
    Some(InboundQuarantineCheck::check(policy, envelope))
  }

  /// Advances the unused-association counter by one tick up to `remove_after`.
  pub fn tick_unused(&mut self) -> bool {
    if self.streams == QuarantineStreamState::Removed || self.unused_ticks >= self.remove_after {
      return false;
    }
    self.unused_ticks += 1;
    true
  }

  /// Stops idle outbound lanes for a quarantined association while preserving markers.
  pub fn stop_idle_lanes(&mut self) -> bool {
    if self.streams != QuarantineStreamState::Active || !self.stop_armed || !self.is_gated() {
      return false;
    }
    self.streams = QuarantineStreamState::Idle;
    self.stop_armed = false;
    true
  }

  /// Removes an unused quarantined or unknown association once `unused_ticks >= remove_after`,
  /// detaching any parked inbound envelope with its frozen origin policy.
  pub fn remove_unused(&mut self) -> bool {
    if self.streams == QuarantineStreamState::Removed
      || !(self.is_gated() || self.uid.is_none())
      || self.unused_ticks < self.remove_after
    {
      return false;
    }
    let detached = self.parked_frame.take().map(|envelope| {
      let policy = self.current_policy(envelope.packet().origin_uid());
      envelope.detach(policy)
    });
    let elapsed = self.unused_ticks;
    *self = Self {
      streams: QuarantineStreamState::Removed,
      unused_ticks: elapsed,
      parked_frame: detached,
      ..Self::new(self.remove_after)
    };
    true
  }

  /// Recreates a fresh active association after removal, keeping any detached parked frame.
  pub fn recreate(&mut self) -> bool {
    if self.streams != QuarantineStreamState::Removed {
      return false;
    }
    let parked_frame = self.parked_frame.take();
    *self = Self { parked_frame, ..Self::new(self.remove_after) };
    true
  }
}
