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

//! TLS engine port driven by the TLS stage (`TLSActor.scala`): the engine, the result and status
//! of its `wrap` and `unwrap` calls, the handshake status it reports, and the session it negotiated.

mod tls_engine_port;
mod tls_engine_result;
mod tls_engine_status;
mod tls_handshake_status;
mod tls_session;

pub use tls_engine_port::TlsEnginePort;
pub use tls_engine_result::TlsEngineResult;
pub use tls_engine_status::TlsEngineStatus;
pub use tls_handshake_status::TlsHandshakeStatus;
pub use tls_session::TlsSession;
