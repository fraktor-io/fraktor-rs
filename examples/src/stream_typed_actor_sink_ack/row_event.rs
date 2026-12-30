// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Messages of the row writer (`Protocol` of `#actor-sink-ref-with-backpressure`).

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_stream_kernel::kernel::error::StreamError;

use super::Accepted;

/// What a stream, or the disk, tells the row writer.
#[derive(Clone, Debug)]
pub enum RowEvent {
  /// Opens the stream. The first [`Accepted`] asks for the first row.
  Opened(ActorRef<Accepted>),
  /// Carries one row, which the writer acknowledges when it takes the next one.
  Row(ActorRef<Accepted>, String),
  /// The disk stored the full batch.
  Stored,
  /// The stream completed.
  Completed,
  /// The stream failed.
  Failed(StreamError),
}
