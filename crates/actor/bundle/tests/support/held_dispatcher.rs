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

use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;

/// Keeps the thread it runs on until the other end of `release` is gone.
struct Gate {
  entered: mpsc::Sender<()>,
  release: Arc<Mutex<mpsc::Receiver<()>>>,
}

impl Actor for Gate {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.entered.send(()).expect("the test waits for the gate");
    let released = self.release.lock().expect("one gate reads its release").recv();
    assert!(released.is_err(), "a gate opens when its release is dropped");
    Ok(())
  }
}

/// Keeps the only thread of a dispatcher busy until it is dropped, so a mailbox
/// that the dispatcher has scheduled does not run.
pub struct HeldDispatcher {
  entered: mpsc::Receiver<()>,
  _release: mpsc::Sender<()>,
}

impl HeldDispatcher {
  /// Asks for the thread of `dispatcher`, behind every run that is due on it.
  pub fn queue(system: &mut ActorSystem, dispatcher: &str) -> Self {
    let (entered, held) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let released = Arc::new(Mutex::new(released));
    let gate = system.actor_of(
      Props::new(move || Gate { entered: entered.clone(), release: Arc::clone(&released) }).with_dispatcher(dispatcher),
    );
    gate.tell("hold", system.dead_letters());
    Self { entered: held, _release: release }
  }

  /// Waits at most `max` until it has the thread. The runs that were due before
  /// it are over then, and their actors are back in their mailboxes.
  pub fn wait(&self, max: Duration) {
    self.entered.recv_timeout(max).expect("the gate has the thread");
  }
}
