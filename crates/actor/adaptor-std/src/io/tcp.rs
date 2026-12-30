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

//! TCP on the sockets of the operating system.

mod opening;
mod std_accepted_stream;
mod std_listener_channel;
mod std_stream_channel;
mod std_tcp_transport;

pub(super) use opening::{complete_connect, listen, start_connect};
pub(super) use std_accepted_stream::StdAcceptedStream;
pub(super) use std_listener_channel::StdListenerChannel;
pub(super) use std_stream_channel::StdStreamChannel;
pub use std_tcp_transport::StdTcpTransport;
