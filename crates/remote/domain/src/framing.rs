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

//! TCP connection header and frame length judgments (`TcpFraming.scala:34-131`).

mod frame_body_part;
mod frame_length;
mod frame_length_error;
mod frame_limits;
mod stream_id;
mod tcp_magic;
mod tls_record_part;

#[cfg(test)]
#[path = "framing_test.rs"]
mod tests;

pub use frame_body_part::FrameBodyPart;
pub use frame_length::FrameLength;
pub use frame_length_error::FrameLengthError;
pub use frame_limits::FrameLimits;
pub use stream_id::StreamId;
pub use tcp_magic::TcpMagic;
pub use tls_record_part::TlsRecordPart;
