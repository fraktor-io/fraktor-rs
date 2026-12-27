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

//! The peer of an association (`AssociationState`, `ArteryTransport.scala:135-250`).

use alloc::collections::BTreeSet;

use fraktor_remote_kernel_domain::{
  association_state::{InboundDeliveryDecision, UidQuarantineStatus},
  handshake::HandshakeAcceptance,
};

use super::{last_used::LastUsed, RefusedOrigin};

/// The current UID of the peer, every UID it completed a handshake with, the UIDs quarantine retired,
/// and when the association was last used.
///
/// The peer stays known by its earlier UIDs (`Association.scala:1178-1205`) for as long as this state
/// lives. When the transport removes an unused association (`Association.scala:1240-1264`), its owner
/// drops the state, and all UIDs are unknown to the association that replaces it.
///
/// A clone keeps its own UIDs, but stands for the same association: a use that one
/// clone records is seen by all of them (`ArteryTransport.scala:223-229`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AssociationState {
  peer_uid: Option<u64>,
  known: BTreeSet<u64>,
  retired: BTreeSet<u64>,
  last_used: LastUsed,
}

impl AssociationState {
  /// An association whose peer is not known yet.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// An association that already knows its peer's UID (`uniqueRemoteAddress` completed).
  #[must_use]
  pub fn with_peer(uid: u64) -> Self {
    Self { peer_uid: Some(uid), known: BTreeSet::from([uid]), ..Self::default() }
  }

  /// The peer's UID, once a handshake completed.
  #[must_use]
  pub const fn peer_uid(&self) -> Option<u64> {
    self.peer_uid
  }

  /// Every UID that completed a handshake, the current one and the earlier ones, retired or not.
  #[must_use]
  pub const fn known(&self) -> &BTreeSet<u64> {
    &self.known
  }

  /// The UIDs quarantine retired.
  #[must_use]
  pub const fn retired(&self) -> &BTreeSet<u64> {
    &self.retired
  }

  /// When the association was last used (`lastUsedTimestamp`); `0` before the first use.
  #[must_use]
  pub fn last_used_nanos(&self) -> u64 {
    self.last_used.get().unwrap_or(0)
  }

  /// Records a use at `now_nanos`.
  pub fn touch(&self, now_nanos: u64) {
    self.last_used.set(now_nanos);
  }

  /// Gives an association without any use yet its creation time (`ArteryTransport.scala:111`).
  pub(crate) fn touch_if_unused(&self, now_nanos: u64) {
    self.last_used.set_if_unused(now_nanos);
  }

  /// Registers `uid` as the current one of the peer (`completeHandshake`, `Association.scala:289-330`).
  /// The earlier UIDs stay known (`setUID`, `Association.scala:1184-1205`).
  pub fn register(&mut self, uid: u64) {
    self.peer_uid = Some(uid);
    self.known.insert(uid);
  }

  /// Whether registering `uid` replaces an earlier peer, retired or not, and so renews the
  /// timestamp.
  #[must_use]
  pub const fn is_replaced_by(&self, uid: u64) -> bool {
    HandshakeAcceptance::renews(self.peer_uid, uid)
  }

  /// Quarantines the current peer: its UID is marked retired while `peer_uid` stays set
  /// (`newQuarantined`, `ArteryTransport.scala:211-221`).
  pub fn retire_peer(&mut self) {
    if let Some(uid) = self.peer_uid {
      self.retired.insert(uid);
    }
  }

  /// Whether `uid` is the current one of the peer and not retired.
  pub(crate) fn is_live_peer(&self, uid: u64) -> bool {
    self.peer_uid == Some(uid) && !self.retired.contains(&uid)
  }

  /// Whether a message from `origin_uid`, other than one of the handshake, is delivered: the peer has or
  /// had this UID (`isKnownOrigin`, `Handshake.scala:330-335`), and it is not retired
  /// (`InboundQuarantineCheck.scala:43-76`).
  #[must_use]
  pub fn is_known_origin(&self, origin_uid: u64) -> bool {
    self.delivery(origin_uid).is_delivered()
  }

  fn delivery(&self, origin_uid: u64) -> InboundDeliveryDecision {
    let status = if self.retired.contains(&origin_uid) {
      UidQuarantineStatus::Quarantined
    } else {
      UidQuarantineStatus::NotQuarantined
    };
    InboundDeliveryDecision::evaluate(self.known.contains(&origin_uid).then_some(status))
  }

  /// Why a message from `origin_uid` is not delivered; `None` when it is.
  #[must_use]
  pub(crate) fn refusal(&self, origin_uid: u64) -> Option<RefusedOrigin> {
    match self.delivery(origin_uid) {
      | InboundDeliveryDecision::Deliver => None,
      | InboundDeliveryDecision::DropUnknownOrigin => Some(RefusedOrigin::Unknown),
      | InboundDeliveryDecision::DropQuarantined | InboundDeliveryDecision::DropHarmlessQuarantined => {
        Some(RefusedOrigin::Quarantined)
      },
    }
  }
}
