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

//! Guardian actor `/system/Materializers` parenting system-level `StreamSupervisor` actors
//! (`MaterializerGuardian.scala:32-85`).

use fraktor_actor_kernel::kernel::{
  actor::{supervision::ActorError, Actor, ActorContext},
  message::Message,
};

/// Guardian actor `/system/Materializers` that parents the default and additional system-level
/// [`StreamSupervisor`](crate::kernel::stage_actor::StreamSupervisor) actors.
///
/// Runs on `INTERNAL_DISPATCHER_ID` (`SystemMaterializer.scala:65-71`) so default dispatcher
/// starvation cannot block materializer lifecycle management. Child supervisors are attached
/// directly via non-blocking `WeakActorSystem::try_spawn_child` so `no_std` and manually driven
/// actor systems never deadlock during startup.
pub(crate) struct MaterializerGuardian;

impl MaterializerGuardian {
  pub(crate) const fn new() -> Self {
    Self
  }
}

impl Actor for MaterializerGuardian {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    context.unhandled(message);
    Ok(())
  }
}
