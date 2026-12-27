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

//! TCP connections that a stream drives, one read and one write at a time (`actor/io/Tcp.scala`,
//! `impl/io/TcpStages.scala:252-520`).

mod connect_target;
mod connection_acceptor;
mod connection_close_command;
mod connection_event;
mod remote_tcp_connection_port;
mod remote_tcp_connector_port;
mod remote_tcp_incoming_port;
mod remote_tcp_listener_port;
mod remote_tcp_observer;

pub use connect_target::ConnectTarget;
pub use connection_acceptor::ConnectionAcceptor;
pub use connection_close_command::ConnectionCloseCommand;
pub use connection_event::ConnectionEvent;
pub use remote_tcp_connection_port::RemoteTcpConnectionPort;
pub use remote_tcp_connector_port::RemoteTcpConnectorPort;
pub use remote_tcp_incoming_port::RemoteTcpIncomingPort;
pub use remote_tcp_listener_port::RemoteTcpListenerPort;
pub use remote_tcp_observer::RemoteTcpObserver;
