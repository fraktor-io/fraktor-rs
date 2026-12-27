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

//! Pure judgments of the TLS stage (`TlsGraphStage.scala:178-476`, `io_tls_impl.qnt`).

mod record_header;
mod tls_drain_state;
mod tls_flush_step;
mod tls_flush_wrap;
mod tls_phase;
mod tls_transport_input;
mod tls_unwrap_handshake;
mod tls_unwrap_status;

#[cfg(test)]
#[path = "tls_test.rs"]
mod tests;

pub use record_header::RecordHeader;
pub use tls_drain_state::TlsDrainState;
pub use tls_flush_step::TlsFlushStep;
pub use tls_flush_wrap::TlsFlushWrap;
pub use tls_phase::TlsPhase;
pub use tls_transport_input::TlsTransportInput;
pub use tls_unwrap_handshake::TlsUnwrapHandshake;
pub use tls_unwrap_status::TlsUnwrapStatus;
