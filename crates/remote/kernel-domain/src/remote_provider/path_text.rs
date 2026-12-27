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

//! What a text says that is to be resolved.

use super::AddressMatch;

/// A text, as far as the resolution tells it apart (`RemoteActorRefProvider.scala:588-614`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathText {
  /// The path of the reference that ignores its messages.
  Ignore,
  /// The text of a path with an address.
  Path(AddressMatch),
  /// No path.
  Invalid,
}
