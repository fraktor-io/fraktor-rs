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

//! What the stage queues for the reader (`InputStreamSinkStage.StreamToAdapterMessage`).

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;

use crate::kernel::error::StreamError;

/// One entry of the queue the stage shares with the reader.
#[derive(Debug, Clone)]
pub(super) enum StreamToAdapterMessage {
  /// The stage started; always the first entry (`Initialized`).
  Initialized,
  /// A non-empty element from upstream (`Data`).
  Data(ByteString),
  /// Upstream completed (`Finished`).
  Finished,
  /// Upstream failed or the stage stopped without a completion signal (`Failed`).
  Failed(StreamError),
}
