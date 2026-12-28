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

//! Dispatcher a blocking IO stage runs on (`ActorAttributes.scala`, `FileIO.scala`).

/// Which dispatcher a file or stream converter stage uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DispatcherSelection {
  /// The default `pekko.stream.materializer.blocking-io-dispatcher`.
  BlockingIo,
  /// The dispatcher named by an `ActorAttributes.dispatcher` attribute.
  Attribute,
}

impl DispatcherSelection {
  /// An explicit dispatcher attribute overrides the blocking-io default.
  #[must_use]
  pub const fn select(has_override: bool) -> Self {
    if has_override {
      Self::Attribute
    } else {
      Self::BlockingIo
    }
  }
}
