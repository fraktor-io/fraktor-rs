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

//! Why the origin of a message does not get it delivered (`Handshake.scala:318-335`,
//! `InboundQuarantineCheck.scala:43-76`).

/// The check that refused a decoded message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefusedOrigin {
  /// No handshake completed yet, or the UID is not the one of the current peer. Pekko publishes
  /// `Dropped` for a UID that it never knew. It delivers the message of an earlier incarnation of the
  /// peer (`docs/pekko-differences/446-earlier-incarnations.yaml`).
  Unknown,
  /// The UID was quarantined. Pekko drops such a message without `Dropped`.
  Quarantined,
}
