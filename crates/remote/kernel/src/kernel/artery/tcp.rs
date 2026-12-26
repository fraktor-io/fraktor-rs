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

//! The TCP connections of the transport as streams (`ArteryTcpTransport.scala:122-153`, `244-265`).

mod connection_flows;
mod stream_connection;
mod stream_observer;
mod tls_record_feeder;

pub use connection_flows::ConnectionFlows;
use stream_connection::StreamConnection;
use stream_observer::StreamObserver;
use tls_record_feeder::TlsRecordFeeder;
