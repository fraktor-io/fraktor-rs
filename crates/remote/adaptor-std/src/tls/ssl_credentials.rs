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

//! What the key store and the trust store of `config-ssl-engine` hold (`ConfigSSLEngineProvider.scala:114-138`).

use std::sync::Arc;

use rustls::{
  pki_types::{CertificateDer, PrivateKeyDer},
  RootCertStore,
};

/// The certificate and the key of this node, and the authorities that it trusts.
///
/// A node shows the same certificate as a server and as a client, and judges the certificates of both by the same
/// authorities.
#[derive(Debug)]
pub struct SslCredentials {
  /// The certificate of this node, followed by those between it and its authority.
  pub certificate_chain: Vec<CertificateDer<'static>>,
  /// The private key of the certificate of this node.
  pub private_key: PrivateKeyDer<'static>,
  /// The authorities whose certificates this node accepts.
  pub trusted: Arc<RootCertStore>,
}
