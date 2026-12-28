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

//! Outcome of completing a handshake on an association (`Association.scala:289-330`).

/// Transition produced by [`super::AssociationIncarnation::complete_handshake`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncarnationTransition {
  /// First UID registration on an association whose peer UID was previously `None`.
  InitialRegistration,
  /// Re-registration of the already-active peer UID (no incarnation increment).
  Unchanged,
  /// Replacement of a previously registered UID (`newIncarnation`), including a delayed
  /// `HandshakeRsp` carrying an earlier UID after another UID was registered.
  NewIncarnation {
    /// The peer UID that was active before this transition.
    previous_uid: u64,
  },
}

impl IncarnationTransition {
  /// Whether this transition renews `lastUsedTimestamp` (`ArteryTransport.scala:203-209`).
  #[must_use]
  pub const fn renews_last_used(&self) -> bool {
    matches!(self, Self::NewIncarnation { .. })
  }
}
