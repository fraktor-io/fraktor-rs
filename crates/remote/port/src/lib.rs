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

//! The sans-IO boundary of the Artery remote kernel (#2404).
//!
//! The kernel drives these traits and never touches sockets, clocks, or threads itself; an
//! adaptor implements them with `std::net`, `tokio`, or a simulated network
//! (`docs/design/remote-port-plan.md` §1.1, §2.1).

#![no_std]
#![deny(
  missing_docs,
  clippy::missing_safety_doc,
  clippy::missing_errors_doc,
  clippy::missing_panics_doc,
  clippy::doc_markdown,
  clippy::empty_docs,
  clippy::doc_lazy_continuation,
  clippy::suspicious_doc_comments,
  clippy::needless_doctest_main
)]

extern crate alloc;

mod frame_decode_error;
mod frame_decoder_port;
mod frame_sink_port;
mod remote_clock_port;
mod remote_flight_recorder_port;
mod remote_serializer_port;
mod remote_timer_port;
mod remote_transport_port;
pub mod tcp;
mod timer_key;
pub mod tls;

pub use frame_decode_error::FrameDecodeError;
pub use frame_decoder_port::FrameDecoderPort;
pub use frame_sink_port::FrameSinkPort;
pub use remote_clock_port::RemoteClockPort;
pub use remote_flight_recorder_port::RemoteFlightRecorderPort;
pub use remote_serializer_port::RemoteSerializerPort;
pub use remote_timer_port::RemoteTimerPort;
pub use remote_transport_port::RemoteTransportPort;
pub use timer_key::TimerKey;
