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

//! The actor whose cell hosts the stage actors (`StreamSupervisor`, `ActorMaterializerImpl.scala`).

use fraktor_actor_kernel::kernel::{
  actor::{supervision::ActorError, Actor, ActorContext},
  message::Message,
};

use super::SupervisorAborts;
use crate::kernel::sync::{Arc, LockCell};

/// The stream supervisor actor; stage actors are function references on its cell.
pub(crate) struct StreamSupervisorActor {
  aborts: Arc<LockCell<SupervisorAborts>>,
}

impl StreamSupervisorActor {
  pub(crate) const fn new(aborts: Arc<LockCell<SupervisorAborts>>) -> Self {
    Self { aborts }
  }
}

impl Actor for StreamSupervisorActor {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.aborts.with(SupervisorAborts::reopen);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  /// Aborts the stages still running on this supervisor, as the interpreter actors below it abort
  /// their graphs when they stop with it (`ActorGraphInterpreter.scala:1074-1079`).
  fn post_stop(&mut self) -> Result<(), ActorError> {
    let hooks = self.aborts.with(SupervisorAborts::take_all);
    for hook in hooks {
      hook();
    }
    Ok(())
  }
}
