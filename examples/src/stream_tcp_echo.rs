// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! An echo server and its client over one loopback connection (`StreamTcpDocSpec.scala:49-68`).

mod echo_connection;
mod echo_flows;
mod loopback_socket;

pub use echo_connection::EchoConnection;
pub use echo_flows::EchoFlows;
pub use loopback_socket::LoopbackSocket;
