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

//! A frame and the stream that it belongs to.

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_remote_kernel_domain::framing::StreamId;

/// The bytes of one message from the wire (`EnvelopeBuffer` with its `streamId`, `EnvelopeBufferPool.scala`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamFrame {
  /// The stream of the connection.
  pub stream: StreamId,
  /// The message, without the length in front of it.
  pub bytes: ByteString,
}
