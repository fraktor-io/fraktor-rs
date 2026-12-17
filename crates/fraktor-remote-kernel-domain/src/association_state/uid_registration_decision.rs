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

//! Pure UID ownership judgment for `AssociationRegistry.setUID`
//! (`Association.scala:1184-1204`, `ArteryTransport.scala:775-799`).

/// Decision produced when binding a peer UID to a remote association in `associationsByUid`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UidRegistrationDecision {
  /// The UID had no remote association owner and is now bound to the target association.
  Registered,
  /// The UID is already owned by the same remote association (idempotent re-registration).
  AlreadyOwned,
  /// Another remote association already owns this UID (`UidCollisionException`): preserve the
  /// existing owner and send `Quarantined` to the colliding peer.
  Collision {
    /// Identifier of the existing remote association that retains ownership of the UID.
    existing_owner: u32,
  },
  /// Peer address matches the local system address (`ArteryTransport.scala:775`).
  RejectedSelfAddress,
}

impl UidRegistrationDecision {
  /// Evaluates `AssociationRegistry.setUID` (`Association.scala:1184-1204`,
  /// `ArteryTransport.scala:775-799`).
  ///
  /// Only remote associations occupy `associationsByUid`, so a peer at a distinct address
  /// presenting the same numeric UID as the local system is still admitted unless another
  /// remote association already owns that UID.
  #[must_use]
  pub const fn evaluate(same_as_local_address: bool, target_association: u32, existing_owner: Option<u32>) -> Self {
    if same_as_local_address {
      return Self::RejectedSelfAddress;
    }
    match existing_owner {
      | None => Self::Registered,
      | Some(owner) if owner == target_association => Self::AlreadyOwned,
      | Some(owner) => Self::Collision { existing_owner: owner },
    }
  }

  /// Whether `completeHandshake` may proceed on the target association.
  #[must_use]
  pub const fn permits_completion(&self) -> bool {
    matches!(self, Self::Registered | Self::AlreadyOwned)
  }

  /// Whether the transport must send `Quarantined` to the colliding peer
  /// (`ArteryTransport.scala:796-798`).
  #[must_use]
  pub const fn sends_quarantined(&self) -> bool {
    matches!(self, Self::Collision { .. })
  }
}
