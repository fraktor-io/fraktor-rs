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

mod length;
mod length_error;
mod limits;
mod stream_id;
mod tcp_magic;

#[cfg(test)]
#[path = "framing_test.rs"]
mod tests;

pub use length::FrameLength;
pub use length_error::FrameLengthError;
pub use limits::FrameLimits;
pub use stream_id::StreamId;
pub use tcp_magic::TcpMagic;
