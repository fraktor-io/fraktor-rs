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

//! Observable events delivered from a parent substream stage to a substream consumer.

use crate::kernel::error::StreamError;

/// Event delivered by a substream to its [`SubstreamHandle`](super::SubstreamHandle).
#[derive(Debug)]
pub enum SubstreamEvent<T> {
  /// Element pushed into the substream.
  Element(T),
  /// Substream completed normally.
  Complete,
  /// Substream failed with an error.
  Fail(StreamError),
}
