// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Element passing through [`super::DuplicateHandshakeStage`].

use crate::kernel::control::HandshakeReq;

/// Either a `HandshakeReq` control message or a regular user message routed to an inbound lane.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoutedHandshakeItem<M> {
  /// Inbound `HandshakeReq` control message.
  HandshakeReq(HandshakeReq),
  /// Regular inbound user message.
  User(M),
}
