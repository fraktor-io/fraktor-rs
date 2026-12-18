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

//! Event recorder of the actor interop MBT replays: counts the warnings and the dead letters of
//! one sender that the system's event stream publishes.

use std::{
  format,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    dead_letter::DeadLetter,
    logging::{LogEvent, Warning},
  },
  event::EventClass,
};

use super::TestTime;

/// The text of the warning a function reference logs for an ignored `PoisonPill` or `Kill`.
const IGNORED_CONTROL: &str = "will be ignored, since it is not a real Actor";

static RECORDER_COUNTER: AtomicUsize = AtomicUsize::new(0);

/// Counts the warnings for ignored `PoisonPill` / `Kill` messages and the `DeadLetter`s of one sender.
pub(crate) struct EventRecorder {
  warnings: Arc<AtomicUsize>,
  dead_letters: Arc<AtomicUsize>,
  sender: Arc<Mutex<Option<ActorRef>>>,
}

impl EventRecorder {
  pub(crate) fn subscribe(system: &mut ActorSystem) -> Self {
    let warnings = Arc::new(AtomicUsize::new(0));
    let dead_letters = Arc::new(AtomicUsize::new(0));
    let sender: Arc<Mutex<Option<ActorRef>>> = Arc::new(Mutex::new(None));
    let (w, d, s) = (warnings.clone(), dead_letters.clone(), sender.clone());
    let dead_letter_recipient = system.dead_letters();
    let name = format!("eventRecorder-{}", RECORDER_COUNTER.fetch_add(1, Ordering::Relaxed));
    let reference = system.function_ref(&name, move |_sender, message| {
      if message
        .downcast_ref::<Warning>()
        .is_some_and(|warning| warning.message().is_some_and(|text| text.contains(IGNORED_CONTROL)))
      {
        w.fetch_add(1, Ordering::SeqCst);
      } else if let Some(letter) = message.downcast_ref::<DeadLetter>() {
        let matches = letter.recipient() == &dead_letter_recipient
          && s.lock().expect("sender").as_ref().is_some_and(|sender| letter.sender() == sender);
        if matches {
          d.fetch_add(1, Ordering::SeqCst);
        }
      }
    });
    let stream = system.event_stream();
    stream.subscribe(Some(reference.clone()), EventClass::of::<Warning>());
    stream.subscribe(Some(reference), EventClass::of::<DeadLetter>());
    Self { warnings, dead_letters, sender }
  }

  /// Counts the dead letters `sender` sent (a removed function reference hands them to the
  /// system's dead letters, which the `DeadLetter` names as the recipient).
  pub(crate) fn count_dead_letters_from(&self, sender: &ActorRef) {
    *self.sender.lock().expect("sender") = Some(sender.clone());
  }

  pub(crate) fn warnings(&self) -> usize {
    self.warnings.load(Ordering::SeqCst)
  }

  pub(crate) fn dead_letters(&self) -> usize {
    self.dead_letters.load(Ordering::SeqCst)
  }

  /// Drives `system` until `expected` dead letters arrived or a short dilated wait passed.
  pub(crate) fn settle(&self, system: &ActorSystem, dead_letters: usize, warnings: usize) {
    let deadline = Instant::now() + TestTime::dilated(Duration::from_millis(500));
    while (self.dead_letters() < dead_letters || self.warnings() < warnings) && Instant::now() < deadline {
      system.downgrade().run_until_idle();
      thread::sleep(TestTime::dilated(Duration::from_millis(1)));
    }
  }
}
