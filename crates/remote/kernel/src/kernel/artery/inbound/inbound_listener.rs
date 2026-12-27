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

//! What the inbound streams tell their transport (`ArteryTcpTransport.scala:310-315`, `ArteryTransport.scala:609-641`).

use fraktor_stream_kernel::kernel::error::StreamError;

/// The transport behind [`InboundStreams`](super::InboundStreams).
pub trait InboundListener: Send + Sync {
  /// The streams have failed with `cause`, and they start again.
  fn restarts(&self, cause: &StreamError);

  /// The streams failed more often than `inbound-max-restarts` allows. The actor system terminates.
  fn terminate(&self, cause: &StreamError);

  /// A large message has come, although there are no large message destinations.
  fn large_message_dropped(&self);
}
