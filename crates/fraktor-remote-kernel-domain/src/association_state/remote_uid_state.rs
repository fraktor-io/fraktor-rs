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

//! Peer UID state of an association (`AssociationState.UniqueRemoteAddressState`,
//! `ArteryTransport.scala:125-128,150-156`).

/// Classification of the association's current remote UID.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoteUidState {
  /// Handshake has not completed yet (`UidUnknown`).
  UidUnknown,
  /// Handshake completed with a non-quarantined UID (`UidKnown`).
  UidKnown,
  /// Handshake completed, and the current peer UID is quarantined (`UidQuarantined`).
  UidQuarantined,
}
