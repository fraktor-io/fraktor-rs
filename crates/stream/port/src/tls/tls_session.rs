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

//! What the TLS stage shows its verifier of a session (`javax.net.ssl.SSLSession`).

use alloc::{string::String, vec::Vec};

/// A session whose handshake has succeeded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TlsSession {
  /// The negotiated protocol, such as `TLSv1.3` (`getProtocol`).
  pub protocol: String,
  /// The negotiated cipher suite, such as `TLS_AES_256_GCM_SHA384` (`getCipherSuite`).
  pub cipher_suite: String,
  /// The certificates of the peer in DER form, its own one first (`getPeerCertificates`). Empty when it
  /// showed none.
  pub peer_certificates: Vec<Vec<u8>>,
}
