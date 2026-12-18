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

use crate::kernel::pattern::{temporary_reply::ReplyOutcome, temporary_reply::ReplyWatchers};

/// Where a temporary reply address hands its outcome.
pub(crate) trait ReplySink: Send + Sync {
  /// Hands over the outcome the address ended with and its `watchers`. The sink
  /// notifies `watchers` once the outcome is recorded, as Pekko's promise
  /// completes first and its `onComplete` then stops the `PromiseActorRef`,
  /// which tells the watchers (`pattern/AskSupport.scala` L654-678, L742-745).
  fn deliver(&self, outcome: ReplyOutcome, watchers: ReplyWatchers);

  /// Runs one notice to a watcher when the address ends, which may call user
  /// code.
  fn guard(&self, notice: &mut dyn FnMut());
}
