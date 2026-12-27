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

use fraktor_remote_kernel_domain::handshake::HandshakeAcceptance;

use super::{last_used::LastUsed, RefusedOrigin};

/// The peer UID the handshake established, the UIDs quarantine retired, and when the
/// association was last used.
///
/// A clone keeps its own peer and retired UIDs, but stands for the same association: a use that one
/// clone records is seen by all of them (`ArteryTransport.scala:223-229`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AssociationState {
  peer_uid: Option<u64>,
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
    Self { peer_uid: Some(uid), ..Self::default() }
  }

  /// The peer's UID, once a handshake completed.
  #[must_use]
  pub const fn peer_uid(&self) -> Option<u64> {
    self.peer_uid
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

  /// Registers `uid` as the peer (`completeHandshake`, `Association.scala:289-330`).
  pub const fn register(&mut self, uid: u64) {
    self.peer_uid = Some(uid);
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

  /// Whether a user message from `origin_uid` comes from the registered peer (`isKnownOrigin`).
  #[must_use]
  pub fn is_known_origin(&self, origin_uid: u64) -> bool {
    HandshakeAcceptance::delivers(origin_uid, self.peer_uid, self.retired.contains(&origin_uid))
  }

  /// Why a user message from `origin_uid` is not delivered; `None` when it is.
  #[must_use]
  pub(crate) fn refusal(&self, origin_uid: u64) -> Option<RefusedOrigin> {
    if self.is_known_origin(origin_uid) {
      None
    } else if self.retired.contains(&origin_uid) {
      Some(RefusedOrigin::Quarantined)
    } else {
      Some(RefusedOrigin::Unknown)
    }
  }
}
