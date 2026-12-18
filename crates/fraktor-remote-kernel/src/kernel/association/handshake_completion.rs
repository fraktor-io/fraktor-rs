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

//! Result of completing a peer UID handshake in [`super::AssociationRegistry`].

use fraktor_remote_kernel_domain::association_state::{IncarnationTransition, UidRegistrationDecision};

/// Combined UID registration and incarnation transition result for a handshake completion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HandshakeCompletion {
  registration: UidRegistrationDecision,
  transition: Option<IncarnationTransition>,
}

impl HandshakeCompletion {
  /// Constructs a completion record from its registration decision and optional incarnation transition.
  #[must_use]
  pub const fn new(registration: UidRegistrationDecision, transition: Option<IncarnationTransition>) -> Self {
    Self { registration, transition }
  }

  /// The registry UID registration judgment.
  #[must_use]
  pub const fn registration(&self) -> UidRegistrationDecision {
    self.registration
  }

  /// The incarnation transition applied when registration permitted completion.
  #[must_use]
  pub const fn transition(&self) -> Option<IncarnationTransition> {
    self.transition
  }

  /// Whether the transport must send `Quarantined` to the colliding peer.
  #[must_use]
  pub const fn sends_quarantined(&self) -> bool {
    self.registration.sends_quarantined()
  }
}
