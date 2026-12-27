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

//! What the remote daemon leaves to the provider of the actor system.

use fraktor_actor_kernel::kernel::actor::{actor_path::ActorPath, actor_ref::ActorRef, error::ActorCreationError};

use crate::kernel::serialization::remote_deployment::DaemonMsgCreate;

/// The part of the provider that the remote daemon works with.
///
/// The daemon calls it on the thread of whoever sent the message. As in Pekko, it holds its `terminating`
/// switch meanwhile (`RemoteDaemon.scala:147-165, 256-271`): the next creation, the end of a child or of a
/// supervisor, and the termination hook wait on other threads, so a host must not wait for them. The
/// actor system holds the daemon, so a host holds no strong handle on the system.
pub trait RemoteDaemonHost: Send + Sync + 'static {
  /// Creates the actor of `create` at `path`, supervised by `create.supervisor()`, as `provider.actorOf`
  /// does (`RemoteDaemon.scala:257-266`). `path` is below `/remote` and has the uid that the other node
  /// chose.
  ///
  /// # Errors
  ///
  /// [`ActorCreationError`] when the actor is refused. The daemon logs it, and creates nothing.
  fn create_child(&self, create: &DaemonMsgCreate, path: &ActorPath) -> Result<ActorRef, ActorCreationError>;

  /// Has `daemon` watch `supervisor`, which has its first child here (`RemoteDaemon.scala:270`). The end
  /// of the supervisor reaches the daemon as a death watch notification. When this unwinds, the daemon
  /// takes it that there is no watch, and undoes the creation of the child.
  fn watch_supervisor(&self, supervisor: &ActorRef, daemon: &ActorRef);

  /// Ends the watch of [`Self::watch_supervisor`], as the last child is gone (`RemoteDaemon.scala:151`).
  fn unwatch_supervisor(&self, supervisor: &ActorRef, daemon: &ActorRef);
}
