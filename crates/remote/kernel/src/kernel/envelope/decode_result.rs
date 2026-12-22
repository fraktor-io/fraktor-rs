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

//! The outcome of the last decode.

use fraktor_remote_kernel_domain::envelope_header::FixedHeader;

use super::EnvelopeError;

/// What the stage made of the buffer it holds or held last.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodeResult {
  /// The buffer has not been decoded yet.
  Unread,
  /// The envelope was rejected and its buffer released.
  Rejected(EnvelopeError),
  /// The envelope was decoded; the fixed header as read.
  Decoded(FixedHeader),
}
