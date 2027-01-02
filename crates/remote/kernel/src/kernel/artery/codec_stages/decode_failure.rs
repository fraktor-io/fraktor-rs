// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The cause in the log of a message that is not read
//! (`remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:695-706`).

use core::fmt::{Display, Formatter, Result};

use alloc::string::String;

/// Why no message came out of a frame.
#[derive(Debug)]
pub(super) enum DecodeFailure {
  /// The manifest is a number that no table explains.
  UnknownManifest,
  /// The frame ends before its payload.
  NoPayload,
  /// The text of the serializer's error, which need not be `Send`.
  Serializer(String),
}

impl Display for DecodeFailure {
  fn fmt(&self, f: &mut Formatter<'_>) -> Result {
    match self {
      | Self::UnknownManifest => f.write_str("no table has the compressed manifest"),
      | Self::NoPayload => f.write_str("the frame has no payload"),
      | Self::Serializer(error) => write!(f, "the serializer did not read the message: {error}"),
    }
  }
}
