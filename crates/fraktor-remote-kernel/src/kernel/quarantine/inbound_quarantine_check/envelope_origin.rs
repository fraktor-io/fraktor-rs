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

//! Association binding carried by a queued inbound envelope (`Codecs.scala:511-522`,
//! `InboundQuarantineCheck.scala:43-76`).

use super::QuarantineOriginPolicy;

/// Whether a queued inbound envelope still references the active association or a removed one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InboundEnvelopeOrigin {
  /// The envelope references the live association currently in the transport registry.
  CurrentAssociation,
  /// The originating association was removed while this envelope waited in the queue;
  /// its frozen policy still governs quarantine checking.
  RemovedAssociation(QuarantineOriginPolicy),
}
