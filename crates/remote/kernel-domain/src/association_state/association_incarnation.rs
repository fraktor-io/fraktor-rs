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

//! Pure incarnation and peer-UID state of an association (`ArteryTransport.scala:107-209`,
//! `Association.scala:289-330`).

use super::{IncarnationTransition, RemoteUidState, UidQuarantineStatus};

/// Pure value object tracking an association's incarnation counter and active peer UID.
///
/// Matches Pekko's `AssociationState` (`ArteryTransport.scala:107-209`):
/// - Starts at `incarnation = 1` with `peer_uid = None`.
/// - First `complete_handshake(uid)` sets `peer_uid = Some(uid)` without incrementing
///   `incarnation` (`completeUniqueRemoteAddress`).
/// - Repeating `complete_handshake` with the same `uid` is idempotent.
/// - Completing with a different `uid` (including a delayed old-UID `HandshakeRsp` after a
///   newer incarnation) transitions to `incarnation.saturating_add(1)` and `peer_uid = Some(uid)`
///   (`newIncarnation`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AssociationIncarnation {
  incarnation: u32,
  peer_uid: Option<u64>,
}

impl AssociationIncarnation {
  /// Initial incarnation number of a new association (`ArteryTransport.scala:110`).
  pub const INITIAL_INCARNATION: u32 = 1;

  /// Constructs an association whose peer UID is not known yet (`AssociationState.apply`).
  #[must_use]
  pub const fn new() -> Self {
    Self { incarnation: Self::INITIAL_INCARNATION, peer_uid: None }
  }

  /// Current incarnation counter (`>= 1`).
  #[must_use]
  pub const fn incarnation(&self) -> u32 {
    self.incarnation
  }

  /// Current registered peer UID, if a handshake has completed.
  #[must_use]
  pub const fn peer_uid(&self) -> Option<u64> {
    self.peer_uid
  }

  /// Classifies the current peer UID state (`uniqueRemoteAddressState`,
  /// `ArteryTransport.scala:150-156`).
  #[must_use]
  pub const fn uid_state(&self, quarantine_status: UidQuarantineStatus) -> RemoteUidState {
    match self.peer_uid {
      | None => RemoteUidState::UidUnknown,
      | Some(_) => match quarantine_status {
        | UidQuarantineStatus::NotQuarantined => RemoteUidState::UidKnown,
        | UidQuarantineStatus::HarmlessQuarantined | UidQuarantineStatus::Quarantined => RemoteUidState::UidQuarantined,
      },
    }
  }

  /// Applies `completeHandshake(peer)` for `uid` (`Association.scala:289-328`).
  #[must_use]
  pub const fn complete_handshake(&self, uid: u64) -> (Self, IncarnationTransition) {
    match self.peer_uid {
      | None => {
        (Self { incarnation: self.incarnation, peer_uid: Some(uid) }, IncarnationTransition::InitialRegistration)
      },
      | Some(current) if current == uid => (*self, IncarnationTransition::Unchanged),
      | Some(current) => (
        Self { incarnation: self.incarnation.saturating_add(1), peer_uid: Some(uid) },
        IncarnationTransition::NewIncarnation { previous_uid: current },
      ),
    }
  }
}

impl Default for AssociationIncarnation {
  fn default() -> Self {
    Self::new()
  }
}
