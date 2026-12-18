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

//! Tokio asynchronous adaptors for the Artery remote port traits (#447).

#![deny(missing_docs, clippy::missing_errors_doc, clippy::doc_markdown)]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

mod bind_config;
mod remote_clock;
mod remote_timer;
mod tcp_connection;
mod tcp_listener;
mod transport_error;
mod transport_kind;

pub use bind_config::TokioBindConfig;
pub use remote_clock::TokioRemoteClock;
pub use remote_timer::TokioRemoteTimer;
pub use tcp_connection::TokioTcpConnection;
pub use tcp_listener::TokioTcpListener;
pub use transport_error::TokioTransportError;
pub use transport_kind::TokioTransportKind;
