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

//! Work that waits for a system without threads.

/// Work that only a system without threads goes on with. The system lets it go when its
/// value is dropped, because a wake that comes later would have to do so on the stack of
/// the one that wakes.
pub(crate) trait PendingWork: Send + Sync {
  /// Whether nothing is left of the work.
  fn is_over(&self) -> bool;

  /// Lets the work go, unless a thread goes on with it.
  fn release(&self);
}
