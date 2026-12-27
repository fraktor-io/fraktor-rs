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

//! Which reference a path is resolved to.

use super::{AddressMatch, PathText};

/// The kind of reference that a resolution returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolveRoute {
  /// The reference that ignores its messages.
  Ignore,
  /// What the local provider finds for the elements of the path.
  Local,
  /// A remote reference.
  Remote,
  /// A reference that stands for no actor. A warning tells why.
  Empty,
  /// The dead letters.
  DeadLetters,
}

impl ResolveRoute {
  /// Resolves a text (`RemoteActorRefProvider.scala:588-614`).
  #[must_use]
  pub const fn of_text(text: PathText) -> Self {
    match text {
      | PathText::Ignore => Self::Ignore,
      | PathText::Path(address) => Self::of_path(address),
      | PathText::Invalid => Self::DeadLetters,
    }
  }

  /// Resolves a path by its address (`RemoteActorRefProvider.scala:617-634`).
  #[must_use]
  pub const fn of_path(address: AddressMatch) -> Self {
    match address {
      | AddressMatch::Own => Self::Local,
      | AddressMatch::Reachable => Self::Remote,
      | AddressMatch::Refused => Self::Empty,
    }
  }
}
