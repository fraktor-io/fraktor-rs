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

//! The registration of a temporary actor under `/temp`.

use alloc::string::String;

use crate::kernel::actor::actor_ref::{ActorRef, WeakActorRef};
use crate::kernel::executor::ActorTree;
use crate::kernel::sync::{Arc, Weak};

#[cfg(test)]
#[path = "temp_actor_registration_test.rs"]
mod tests;

/// A temporary actor registered under `/temp` of its system, which
/// [`release`](Self::release) unregisters.
///
/// Pairs Pekko's `registerTempActor` and `unregisterTempActor`
/// (`ActorRefProvider.scala:610-618`), which `PromiseActorRef` calls once it
/// has its path and once it stops (`pattern/AskSupport.scala` L598-599,
/// L673). It holds the tree and the actor weakly, so that it keeps neither
/// the system nor the reply address alive.
pub(crate) struct TempActorRegistration {
  tree: Weak<ActorTree>,
  name: String,
  actor: WeakActorRef,
}

impl TempActorRegistration {
  /// Registers `actor` as the temporary actor `name` under `/temp` of the
  /// system whose tree is `tree`.
  pub(crate) fn register(tree: &Arc<ActorTree>, name: String, actor: &ActorRef) -> Self {
    let actor = actor.downgrade();
    tree.register_temp_actor(name.clone(), actor.clone());
    Self { tree: Arc::downgrade(tree), name, actor }
  }

  /// Unregisters the actor, unless another actor has been registered under
  /// its name since, or the system is gone.
  pub(crate) fn release(self) {
    if let Some(tree) = self.tree.upgrade() {
      tree.unregister_temp_actor(&self.name, &self.actor);
    }
  }
}
