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

//! The port through which the I/O extensions reach the sockets and files of the host.
//!
//! The host owns every socket. The kernel names a socket by a [`ChannelKey`](ids::ChannelKey) and learns
//! what happened to it from the [`IoEvent`]s that a selector posts to its [`IoEventSink`]. A request that a
//! method accepts with `Ok` ends with exactly one event: a success, a failure or a cancellation.

mod accepted_tcp_stream;
pub mod errors;
mod file_transfer_channel;
pub mod ids;
mod io_event;
mod io_event_sink;
mod io_selector;
pub mod options;
pub mod requests;
mod tcp_listener_channel;
mod tcp_stream_channel;
mod tcp_transport;
pub mod udp;

pub use accepted_tcp_stream::AcceptedTcpStream;
pub use file_transfer_channel::FileTransferChannel;
pub use io_event::IoEvent;
pub use io_event_sink::IoEventSink;
pub use io_selector::IoSelector;
pub use tcp_listener_channel::TcpListenerChannel;
pub use tcp_stream_channel::TcpStreamChannel;
pub use tcp_transport::TcpTransport;
