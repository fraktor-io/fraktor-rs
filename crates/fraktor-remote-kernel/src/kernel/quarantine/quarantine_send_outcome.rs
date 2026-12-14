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

//! Outbound send decision under quarantine (`Association.scala:333-341,399-411,468-476`).

/// Outcome of an outbound send attempt on a `QuarantineAssociation`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuarantineSendOutcome {
  /// Ordinary message accepted for the current active peer UID.
  OrdinarySent(u64),
  /// Piercing probe (`ActorSelectionMessage`) accepted on the outbound path.
  ProbeSent,
  /// Control message accepted on the control lane.
  ControlSent,
  /// Message dropped because the current UID is quarantined, unknown, or the association was
  /// removed.
  Dropped,
}
