// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The association around a delivery stage (`OutboundContext`, ArteryTransport.scala:246-283).

use fraktor_remote_kernel_domain::association_state::AssociationIncarnation;

/// Reads and reports what belongs to the association. The stage holds no lock during a call.
pub trait DeliveryContext<M>: Send + Sync {
  /// The incarnation and the UID of the peer now, read together (`associationState`).
  fn association(&self) -> AssociationIncarnation;
  /// Quarantines the current peer because of `reason`.
  fn quarantine(&self, reason: &str);
  /// Takes a system message that will not be acknowledged (`deadLetters`).
  fn dead_letter(&self, message: M);
}
