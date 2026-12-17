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

//! Sans-IO flight recorder hooks for the Artery remote transport.

/// Records Artery lifecycle, security, and transport events without coupling to a logger.
pub trait RemoteFlightRecorderPort {
  /// Emitted for transport bind, start, stop, failure, and non-TLS warning events.
  fn transport_lifecycle(&self, event: &str, detail: &str);

  /// Emitted when an Artery handshake starts (`None`) or completes with `Some(remote_uid)`.
  fn handshake(&self, remote_address: &str, remote_uid: Option<u64>);

  /// Emitted when a peer UID enters quarantine.
  fn quarantine(&self, remote_address: &str, remote_uid: u64);

  /// Emitted when a compression table version advances.
  fn compression_table_updated(&self, origin_uid: u64, version: u8);

  /// Emitted when a transport connection encounters an I/O or framing error.
  fn transport_error(&self, remote_address: &str, reason: &str);
}
