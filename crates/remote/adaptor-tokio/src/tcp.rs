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

//! Tokio asynchronous TCP connection and listener adaptors.

pub mod stream;
mod tokio_tcp_connection;
mod tokio_tcp_listener;
mod tokio_tls_handshake;

pub use tokio_tcp_connection::TokioTcpConnection;
pub use tokio_tcp_listener::TokioTcpListener;
pub use tokio_tls_handshake::TokioTlsHandshake;
