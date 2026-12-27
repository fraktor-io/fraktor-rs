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

//! The handle of the remote daemon.

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::WeakActorSystem},
  sync::Arc,
};
use fraktor_actor_kernel_domain::actor::Address;

use super::{daemon_core::DaemonCore, RemoteDaemonHost};
use crate::kernel::serialization::remote_deployment::RemoteDeploymentAllowList;

/// Creates, finds, watches and stops the actors that other nodes deploy on this one
/// (`RemoteDaemon.scala:73-283`).
///
/// Its reference takes these messages:
///
/// - `DaemonMsgCreate` creates an actor, unless untrusted mode is on, the allow list does not have the
///   class, the path does not begin with `remote`, or the daemon terminates.
/// - `ActorSelectionMessage` goes to the child with the longest matching path, or on to an actor below it.
/// - `Identify` is answered with the daemon itself.
/// - `TerminationHook` stops every child. The terminator gets `TerminationHookDone` when none is left.
///
/// The daemon watches the supervisor of its children on the other node, and stops them when it ends.
pub struct RemoteSystemDaemon {
  core: Arc<DaemonCore>,
  actor_ref: ActorRef,
}

impl RemoteSystemDaemon {
  /// Registers the daemon of `system`, which reports to `terminator`.
  ///
  /// The reference is registered as `/system/remote` until a provider can put it at `/remote` (#453).
  /// The paths of its children are below `/remote`.
  ///
  /// # Panics
  ///
  /// Panics when `system` stops or is gone, as [`WeakActorSystem::function_ref`] does.
  #[must_use]
  pub fn start(
    system: &WeakActorSystem,
    terminator: ActorRef,
    allow_list: RemoteDeploymentAllowList,
    is_untrusted: bool,
    host: impl RemoteDaemonHost,
  ) -> Self {
    let core = Arc::new(DaemonCore::new(system.clone(), terminator, allow_list, is_untrusted, host));
    let receiver = Arc::clone(&core);
    let actor_ref = system.function_ref("remote", move |sender, message| receiver.receive(sender, &message));
    core.register(&actor_ref);
    Self { core, actor_ref }
  }

  /// The reference that other nodes send their deployments to.
  #[must_use]
  pub const fn actor_ref(&self) -> &ActorRef {
    &self.actor_ref
  }

  /// Stops the children whose supervisor is on `address`, a node that is gone
  /// (`RemoteDaemon.scala:230-234`).
  pub fn address_terminated(&self, address: &Address) {
    self.core.address_terminated(address);
  }
}
