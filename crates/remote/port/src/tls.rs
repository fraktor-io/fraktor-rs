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

//! TLS of the `tls-tcp` transport: the provider of the engines, the record processor that a transport drives, and
//! what the provider sees of a session (`SSLEngineProvider.scala`).

mod remote_tls_engine_port;
mod tls_error;
mod tls_record_processor;
mod tls_session;

pub use remote_tls_engine_port::RemoteTlsEnginePort;
pub use tls_error::TlsError;
pub use tls_record_processor::TlsRecordProcessor;
pub use tls_session::TlsSession;
