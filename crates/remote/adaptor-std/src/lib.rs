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

//! Standard-library adaptors for the Artery remote port traits (#447).

#![deny(
  missing_docs,
  clippy::missing_safety_doc,
  clippy::missing_errors_doc,
  clippy::missing_panics_doc,
  clippy::doc_markdown
)]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

mod recording_flight_recorder;
mod std_remote_clock;
pub mod tcp;
pub mod tls;
mod tracing_flight_recorder;
mod transport_kind;

pub use recording_flight_recorder::RecordingFlightRecorder;
pub use std_remote_clock::StdRemoteClock;
pub use tracing_flight_recorder::TracingFlightRecorder;
pub use transport_kind::TransportKind;
