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

//! TLS of the `tls-tcp` transport: the engines of `rustls` and the handshake over a `std` socket
//! (Pekko `remote/artery/tcp/SSLEngineProvider.scala`, `ArteryTcpTransport.scala:122-150,247-265`).

mod any_name_verifier;
mod der_reader;
mod peer_subject_verifier;
mod rustls_engine_provider;
mod rustls_record_processor;
mod ssl_credentials;
mod ssl_settings;
mod std_tls_handshake;
#[cfg(test)]
mod tls_resources_test;
mod x509_readers;

pub use peer_subject_verifier::PeerSubjectVerifier;
pub use rustls_engine_provider::RustlsEngineProvider;
pub use ssl_credentials::SslCredentials;
pub use ssl_settings::SslSettings;
pub(crate) use std_tls_handshake::read_some;
pub use std_tls_handshake::StdTlsHandshake;
