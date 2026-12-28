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

//! Primary command disposition.

/// The operation requested by a command handler.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EffectKind {
  /// Append a batch, possibly empty.
  Persist {
    /// Number of events in the batch.
    event_count: usize,
  },
  /// Run only the continuations.
  PersistNothing,
  /// Publish the command as unhandled.
  Unhandled,
  /// Retain the command for a later turn.
  Stash,
}
