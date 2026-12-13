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

//! Which inbound handshakes complete an association (`Handshake.scala:242-335`, `Association.scala:289-328`).

use super::HandshakeKind;

/// The admission rules of `InboundHandshake` and `AssociationState`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HandshakeAcceptance;

impl HandshakeAcceptance {
  /// Whether an inbound handshake completes the association: a `HandshakeReq` must name the
  /// local address (`onHandshakeReq`), a `HandshakeRsp` counts on the control stream only, the
  /// sender must be the association's remote address. The transport registry checks UID ownership
  /// across associations (`Association.scala:1184-1204`).
  #[must_use]
  pub const fn completes(
    kind: HandshakeKind,
    control_stream: bool,
    targets_local_address: bool,
    from_peer_address: bool,
  ) -> bool {
    let handled = match kind {
      | HandshakeKind::Request => targets_local_address,
      | HandshakeKind::Response => control_stream,
    };
    handled && from_peer_address
  }

  /// Whether an inbound handshake records use of the association on receipt
  /// (`Handshake.scala:255-259`): a `HandshakeRsp` on the control stream from the peer's address,
  /// before any check of its UID.
  #[must_use]
  pub const fn records_use(kind: HandshakeKind, control_stream: bool, from_peer_address: bool) -> bool {
    matches!(kind, HandshakeKind::Response) && control_stream && from_peer_address
  }

  /// Whether a completion may register `uid`: a UID retired by quarantine stays retired.
  #[must_use]
  pub const fn registers(uid_retired: bool) -> bool {
    !uid_retired
  }

  /// Whether completing a handshake with `uid` renews the association's timestamp
  /// (`newIncarnation`, `Association.scala:295-309`, `ArteryTransport.scala:203-209`): only a
  /// different UID replacing a registered one, a quarantined one included, as `newQuarantined`
  /// keeps the old address.
  #[must_use]
  pub const fn renews(registered_uid: Option<u64>, any_retired: bool, uid: u64) -> bool {
    match registered_uid {
      | Some(registered) => registered != uid,
      | None => any_retired,
    }
  }

  /// Whether a user message from `origin_uid` is delivered (`isKnownOrigin`): it must come from
  /// the registered, non-retired peer UID; nothing is delivered before a peer is registered.
  #[must_use]
  pub const fn delivers(origin_uid: u64, peer_uid: Option<u64>, origin_retired: bool) -> bool {
    match peer_uid {
      | Some(peer) => origin_uid == peer && !origin_retired,
      | None => false,
    }
  }
}
