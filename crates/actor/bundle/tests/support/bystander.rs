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

//! A system beside the one that a replay breaks. It shows whether the process still works.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;

/// Counts what it receives.
struct Counter(Arc<AtomicUsize>);

impl Actor for Counter {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.fetch_add(1, Ordering::Relaxed);
    Ok(())
  }
}

/// A system that has nothing to do with the values whose drops panic.
pub struct Bystander {
  system: ActorSystem,
  counter: ActorRef,
  received: Arc<AtomicUsize>,
}

impl Bystander {
  pub fn new() -> Self {
    let received = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&received);
    let mut system = ActorSystem::new("Bystander", Arc::new(ChannelBoundary::new()));
    let counter = system.actor_of(Props::new(move || Counter(Arc::clone(&counted))));
    system.run_until_idle();
    Self { system, counter, received }
  }

  /// Returns whether an actor of the system still receives a message.
  pub fn runs(&mut self) -> bool {
    let before = self.received.load(Ordering::Relaxed);
    self.counter.tell((), self.counter.no_sender());
    self.system.run_until_idle();
    self.received.load(Ordering::Relaxed) == before + 1
  }
}
