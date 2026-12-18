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

//! The test entry of an actor system that reads the FSM timers its scheduler holds.

use alloc::string::String;
use alloc::vec::Vec;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::actor_system_value::ActorSystem;
use crate::kernel::executor::Executor;

impl ActorSystem {
  /// Returns the names of the named FSM timers the scheduler holds a deadline
  /// for on `target`'s actor, sorted, also after the actor stopped.
  ///
  /// A test reads with it what reached the scheduler and what a stop or a
  /// cancel took back, which the machine's own table does not show once the
  /// machine is gone.
  pub fn scheduled_fsm_timer_names(&self, target: &ActorRef) -> Vec<String> {
    Executor::lend(&self.executor, |executor| executor.scheduled_fsm_timer_names(target))
  }
}
