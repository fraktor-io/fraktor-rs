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

//! Connections for a stream: the blocking calls run on threads of their own.

mod address_release;
mod event_queue;
mod held_listener;
mod std_bound_listener;
mod std_incoming_connection;
mod std_stream_connection;
mod std_tcp_connector;

use event_queue::EventQueue;
pub use std_bound_listener::StdBoundListener;
pub use std_incoming_connection::StdIncomingConnection;
use std_stream_connection::StdStreamConnection;
pub use std_tcp_connector::StdTcpConnector;
