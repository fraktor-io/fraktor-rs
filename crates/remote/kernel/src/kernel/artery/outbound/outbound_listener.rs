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

//! What the outbound streams tell their association (`Association.scala:762-764`, `792-797`, `965-1100`).

use alloc::{string::String, vec::Vec};

use fraktor_remote_kernel_domain::framing::StreamId;
use fraktor_stream_kernel::kernel::error::StreamError;

/// The association behind [`OutboundStreams`](super::OutboundStreams).
pub trait OutboundListener<T>: Send + Sync {
  /// `stream` stopped with `pending` messages in its queue. They go to dead letters. System messages among
  /// them quarantine the peer.
  fn dropped(&self, stream: StreamId, pending: Vec<T>);

  /// `stream` has ended, and the next message starts it again. `cause` is the failure, if it failed.
  fn restarts(&self, stream: StreamId, cause: Option<&StreamError>);

  /// The control stream has ended with system messages that may be lost.
  fn quarantine(&self, reason: String);

  /// A stream failed more often than `outbound-max-restarts` allows. The actor system terminates.
  fn terminate(&self, stream: StreamId, cause: &StreamError);
}
