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

//! The kind of a dispatcher.

use fraktor_actor_kernel_domain::dispatch::DispatcherKindTag;

/// The kind of a dispatcher.
///
/// Configuration verification currently only checks whether a kind is
/// `Balancing`; dispatcher execution belongs to #234.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum DispatcherKind {
  /// The default dispatcher.
  Default,
  /// A fork-join pool dispatcher.
  ForkJoin,
  /// A dispatcher that pins its actors to one thread.
  Pinned,
  /// A dispatcher that shares one mailbox between its actors.
  Balancing,
  /// A dispatcher that runs on the calling thread.
  CallingThread,
  /// A dispatcher the test kit drives by hand.
  Manual,
}

impl DispatcherKind {
  /// Converts to the pure domain tag used by `DefaultDispatcherPolicy`.
  #[must_use]
  pub(crate) const fn to_tag(self) -> DispatcherKindTag {
    match self {
      | Self::Default => DispatcherKindTag::Default,
      | Self::ForkJoin => DispatcherKindTag::ForkJoin,
      | Self::Pinned => DispatcherKindTag::Pinned,
      | Self::Balancing => DispatcherKindTag::Balancing,
      | Self::CallingThread => DispatcherKindTag::CallingThread,
      | Self::Manual => DispatcherKindTag::Manual,
    }
  }

  /// Converts from the pure domain tag used by `DefaultDispatcherPolicy`.
  #[must_use]
  pub(crate) const fn from_tag(tag: DispatcherKindTag) -> Self {
    match tag {
      | DispatcherKindTag::Default => Self::Default,
      | DispatcherKindTag::ForkJoin => Self::ForkJoin,
      | DispatcherKindTag::Pinned => Self::Pinned,
      | DispatcherKindTag::Balancing => Self::Balancing,
      | DispatcherKindTag::CallingThread => Self::CallingThread,
      | DispatcherKindTag::Manual => Self::Manual,
    }
  }
}
