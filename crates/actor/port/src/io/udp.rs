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

//! The port through which the UDP extensions reach the datagram sockets of the host.
//!
//! A socket belongs to an [`IoSelector`](super::IoSelector) of its [`UdpTransport`], which reports to an
//! [`IoEventSink`](super::IoEventSink) as for a TCP socket.

pub mod outcomes;
mod udp_open_request;
mod udp_socket_channel;
mod udp_socket_option;
mod udp_transport;

pub use udp_open_request::UdpOpenRequest;
pub use udp_socket_channel::UdpSocketChannel;
pub use udp_socket_option::UdpSocketOption;
pub use udp_transport::UdpTransport;
