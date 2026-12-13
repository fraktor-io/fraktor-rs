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

//! The inbound TCP framing stage (`TcpFraming.scala:73-131`).

mod chunk_outcome;
mod frame_progress;
mod framing_error;
mod framing_phase;
mod inbound_frame;
mod tcp_framing_decoder;

pub use chunk_outcome::ChunkOutcome;
pub use frame_progress::FrameProgress;
pub use framing_error::FramingError;
pub use framing_phase::FramingPhase;
pub use inbound_frame::InboundFrame;
pub use tcp_framing_decoder::TcpFramingDecoder;
