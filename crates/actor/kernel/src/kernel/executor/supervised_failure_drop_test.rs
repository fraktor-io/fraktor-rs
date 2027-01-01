// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Actors that fail with a value of the user, and that their supervisor restarts (#3992).

use alloc::sync::Arc;
use std::panic::panic_any;

use fraktor_actor_port::WakeSignal;

use super::unreported_failure_drop_test::Faults;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::message::Message;
use crate::kernel::tests::ChannelBoundary;

/// How an actor fails at its first message.
#[derive(Clone, Copy, Eq, PartialEq)]
enum Way {
  Panic,
  Error,
  /// It panics, and has a child that stops before the restart goes on.
  PanicWithChild,
}

/// Fails at a number, and tells of every other message.
struct Failing {
  way: Way,
  faults: Faults,
}

impl Actor for Failing {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if self.way == Way::PanicWithChild {
      context.actor_of(Props::empty(), "child")?;
    }
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if !message.is::<usize>() {
      self.faults.notify();
      return Ok(());
    }
    match self.way {
      | Way::Error => Err(self.faults.make().into()),
      | Way::Panic | Way::PanicWithChild => panic_any(self.faults.make()),
    }
  }
}

/// An actor at the top of the system fails, and its guardian restarts it. A guardian lets go of the
/// failure at once, so the actor has it last.
fn restart(faults: &Faults, way: Way) {
  let mut system = ActorSystem::new("Supervised", Arc::new(ChannelBoundary::new()));
  let made = faults.clone();
  let actor = system.actor_of(Props::new(move || Failing { way, faults: made.clone() }));
  system.run_until_idle();
  actor.tell(Message::new(1_usize), actor.no_sender());
  actor.tell(Message::new("next"), actor.no_sender());
  system.run_until_idle();
}

pub(super) fn restart_by_panic(faults: &Faults) {
  restart(faults, Way::Panic);
}

pub(super) fn restart_by_error(faults: &Faults) {
  restart(faults, Way::Error);
}

pub(super) fn restart_behind_child(faults: &Faults) {
  restart(faults, Way::PanicWithChild);
}
