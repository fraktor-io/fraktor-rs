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

use alloc::{string::String, vec::Vec};

/// A session whose handshake has succeeded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsSession {
  protocol: String,
  cipher_suite: String,
  peer_certificates: Vec<Vec<u8>>,
}

impl TlsSession {
  /// A session with a peer that showed `peer_certificates`, in DER form and its own one first. `protocol` and
  /// `cipher_suite` have the names of the configuration (`reference.conf:1224-1235`).
  #[must_use]
  pub const fn new(protocol: String, cipher_suite: String, peer_certificates: Vec<Vec<u8>>) -> Self {
    Self { protocol, cipher_suite, peer_certificates }
  }

  /// The negotiated protocol, such as `TLSv1.3` (`getProtocol`).
  #[must_use]
  pub fn protocol(&self) -> &str {
    &self.protocol
  }

  /// The negotiated cipher suite, such as `TLS_AES_256_GCM_SHA384` (`getCipherSuite`).
  #[must_use]
  pub fn cipher_suite(&self) -> &str {
    &self.cipher_suite
  }

  /// The certificates of the peer in DER form, its own one first. Empty when it showed none.
  #[must_use]
  pub fn peer_certificates(&self) -> &[Vec<u8>] {
    &self.peer_certificates
  }
}
