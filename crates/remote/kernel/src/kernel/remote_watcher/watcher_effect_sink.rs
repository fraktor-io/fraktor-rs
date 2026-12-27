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

//! Provider operations invoked by the remote watcher in mailbox order.

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, ActorContext};

use super::WatcherEffect;

/// Executes remote watch operations before the actor handles the next message.
pub trait WatcherEffectSink: Send + Sync {
  /// Executes a provider effect on behalf of the watcher. Use the receiving context to watch
  /// or unwatch the resolved target and as the source of probes. The actor schedules its own timers.
  fn apply(&self, context: &mut ActorContext<'_>, effect: WatcherEffect);

  /// Reports an unsafe watch (`true`) or unwatch (`false`) outside a cluster.
  fn warn_disabled(&self, watchee: &ActorRef, watcher: &ActorRef, watching: bool);
}
