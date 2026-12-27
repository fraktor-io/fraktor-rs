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

//! What the remote provider hands to the `RemotingTerminator` (`RemoteActorRefProvider.scala:57-58`).

use alloc::boxed::Box;
use core::fmt;

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, ActorContext},
  pattern::pipe_to,
  sync::Arc,
};

use super::RemoteShutdownHandle;

type ShutdownPipe = dyn Fn(&ActorContext<'_>) + Send + Sync;

/// The message that starts the work of a [`RemotingTerminator`](super::RemotingTerminator)
/// (`RemoteActorRefProvider.Internals`).
///
/// The provider sends it once, when both the remote daemon and the transport exist
/// (`RemoteActorRefProvider.scala:250-269`).
#[derive(Clone)]
pub struct RemotingTerminatorInternals {
  shutdown_transport: Arc<ShutdownPipe>,
  remote_daemon: ActorRef,
}

impl RemotingTerminatorInternals {
  /// Names the transport to shut down, and the daemon whose children stop before that.
  #[must_use]
  pub fn new<T: RemoteShutdownHandle>(transport: Arc<T>, remote_daemon: ActorRef) -> Self {
    // `internals.transport.shutdown().pipeTo(self)` (`RemoteActorRefProvider.scala:92`).
    let shutdown = move |context: &ActorContext<'_>| {
      let own = context.self_ref();
      pipe_to(transport.shutdown(), &own, own.clone(), context.dispatcher());
    };
    Self { shutdown_transport: Arc::from(Box::new(shutdown) as Box<ShutdownPipe>), remote_daemon }
  }

  /// The daemon that stops the remotely deployed children.
  pub(super) const fn remote_daemon(&self) -> &ActorRef {
    &self.remote_daemon
  }

  /// Shuts the transport down, and sends the outcome to the actor of `context`.
  pub(super) fn shut_down_transport(&self, context: &ActorContext<'_>) {
    (self.shutdown_transport)(context);
  }
}

impl fmt::Debug for RemotingTerminatorInternals {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("RemotingTerminatorInternals").field("remote_daemon", &self.remote_daemon).finish_non_exhaustive()
  }
}
