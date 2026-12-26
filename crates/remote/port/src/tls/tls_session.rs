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

//! What the engine provider sees of a session (`javax.net.ssl.SSLSession`).

use alloc::vec::Vec;

/// A session whose handshake has succeeded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsSession {
  peer_certificates: Vec<Vec<u8>>,
}

impl TlsSession {
  /// A session with a peer that showed `peer_certificates`, in DER form and its own one first.
  #[must_use]
  pub const fn new(peer_certificates: Vec<Vec<u8>>) -> Self {
    Self { peer_certificates }
  }

  /// The certificates of the peer in DER form, its own one first. Empty when it showed none.
  #[must_use]
  pub fn peer_certificates(&self) -> &[Vec<u8>] {
    &self.peer_certificates
  }
}
