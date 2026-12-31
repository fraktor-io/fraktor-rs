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

//! Real-socket Artery TCP transport: connection, listener, bind configuration, and errors
//! (Pekko `remote/artery/tcp/ArteryTcpTransport.scala`).

mod listener_wait;
mod std_tcp_connection;
mod std_tcp_listener;
pub mod stream;
mod tcp_bind_config;
mod tcp_bind_config_error;
mod tcp_transport_error;

pub use std_tcp_connection::StdTcpConnection;
pub use std_tcp_listener::StdTcpListener;
pub use tcp_bind_config::TcpBindConfig;
pub use tcp_bind_config_error::TcpBindConfigError;
pub use tcp_transport_error::TcpTransportError;
