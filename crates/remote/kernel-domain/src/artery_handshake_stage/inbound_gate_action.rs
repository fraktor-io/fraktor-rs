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

//! The successive inbound gates (Handshake.scala:247-335, InboundQuarantineCheck.scala:43-84).

/// Disposition of an inbound envelope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InboundGateAction {
  /// Pass to the next stage.
  Forward,
  /// Handle a request or a control-stream response before applying quarantine.
  CompleteHandshake,
  /// Publish a drop for an unregistered origin.
  DropUnauthenticated,
  /// Discard and check whether to notify the peer.
  DropAndNotifyQuarantined,
}
