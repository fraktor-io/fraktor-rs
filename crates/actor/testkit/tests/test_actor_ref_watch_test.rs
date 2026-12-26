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

//! `TestActorRef.watch` and `unwatch` have reached the actor when they return.
//! They call the cell of the actor on the thread of the test
//! (`TestActorRef.scala:142`, `:151`, `dungeon/DeathWatch.scala:36-50, 68-80, 126-132`, #3052).

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, PoisonPill, Props, Terminated};
use fraktor_actor_kernel::kernel::dispatch::DEFAULT_DISPATCHER_ID;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actor_ref::TestActorRef;
use fraktor_testkit::test_actors::echo_actor_props;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

/// Keeps who ended, and whether the notice confirms its existence.
#[derive(Clone, Default)]
struct Watcher(Arc<Mutex<Vec<(ActorRef, bool)>>>);

impl Actor for Watcher {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(notice) = message.downcast_ref::<Terminated>() {
      self.0.lock().unwrap().push((notice.target().clone(), notice.existence_confirmed()));
    }
    Ok(())
  }
}

#[test]
fn a_test_actor_has_taken_a_watch_or_unwatch_when_the_call_returns() {
  let mut spec = FraktorSpec::new("TestActorRefWatch");
  let notices = Watcher::default();
  let watcher = TestActorRef::new(spec.system_mut(), {
    let notices = notices.clone();
    move || notices.clone()
  });
  let [watched, unwatched] =
    [(); 2].map(|()| TestActorRef::from_props(spec.system_mut(), echo_actor_props()).actor_ref());
  assert_eq!(watcher.watch(&watched), watched);
  assert_eq!(watcher.watch(&unwatched), unwatched);
  assert_eq!(watcher.unwatch(&unwatched), unwatched);
  for subject in [&unwatched, &watched] {
    spec.system_mut().stop(subject);
  }
  spec.system_mut().run_until_idle();
  assert_eq!(*notices.0.lock().unwrap(), [(watched, true)]);
  spec.terminate();
}

/// Watches its subject with a message of its own, and counts its messages.
struct CustomWatcher {
  subject: ActorRef,
  handled: Arc<Mutex<Vec<&'static str>>>,
}

impl Actor for CustomWatcher {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.handled.lock().unwrap().push("started");
    context.watch_with(&self.subject, "gone");
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.handled.lock().unwrap().extend(message.downcast_ref::<&'static str>().copied());
    Ok(())
  }
}

// `checkWatchingSame` throws the `IllegalStateException` at the caller
// (`dungeon/DeathWatch.scala:126-132`).
#[test]
fn a_watch_that_conflicts_with_watch_with_fails_the_caller_and_the_actor_goes_on() {
  let mut spec = FraktorSpec::new("TestActorRefWatchConflict");
  let subject = TestActorRef::from_props(spec.system_mut(), echo_actor_props()).actor_ref();
  let handled = Arc::new(Mutex::new(Vec::new()));
  let watcher = TestActorRef::new(spec.system_mut(), {
    let (subject, handled) = (subject.clone(), Arc::clone(&handled));
    move || CustomWatcher { subject: subject.clone(), handled: Arc::clone(&handled) }
  });

  let thrown = catch_unwind(AssertUnwindSafe(|| watcher.watch(&subject))).expect_err("the caller gets the error");
  let text = thrown.downcast_ref::<String>().expect("the error has a text");
  let expected = format!(
    "Watch({}, {subject}) termination message was not overwritten from [Some(gone)] to [None]. If this was intended, \
     unwatch first before using `watch` / `watchWith` with another message.",
    watcher.actor_ref()
  );
  assert_eq!(*text, expected);

  watcher.tell("next", spec.system().dead_letters());
  spec.system_mut().stop(&subject);
  spec.system_mut().run_until_idle();
  assert_eq!(*handled.lock().unwrap(), ["started", "next", "gone"], "the actor neither failed nor lost its watch");
  spec.terminate();
}

// An actor on another dispatcher has not run when the call returns, yet a stop
// sent right after it finds the watch.
#[test]
fn a_watch_on_another_dispatcher_is_in_place_when_the_call_returns() {
  let mut spec = FraktorSpec::new("TestActorRefWatchDispatcher");
  let notices = Watcher::default();
  let props = Props::new({
    let notices = notices.clone();
    move || notices.clone()
  });
  let watcher = TestActorRef::from_props(spec.system_mut(), props.with_dispatcher(DEFAULT_DISPATCHER_ID));
  let [watched, unwatched] =
    [(); 2].map(|()| TestActorRef::from_props(spec.system_mut(), echo_actor_props()).actor_ref());
  watcher.watch(&watched);
  watcher.watch(&unwatched);
  // The subjects end on the calling thread, before the watcher runs again.
  watcher.unwatch(&unwatched);
  unwatched.tell(PoisonPill, spec.system().dead_letters());
  watched.tell(PoisonPill, spec.system().dead_letters());
  assert!(unwatched.is_mailbox_closed() && watched.is_mailbox_closed(), "the subjects have ended");
  spec.system_mut().run_until_idle();
  assert_eq!(*notices.0.lock().unwrap(), [(watched, true)]);
  spec.terminate();
}

/// Says that it is busy, and goes on when it is told to.
struct Busy {
  entered: mpsc::Sender<()>,
  go_on: Arc<Mutex<mpsc::Receiver<()>>>,
  notices: Watcher,
}

impl Actor for Busy {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Terminated>() {
      return self.notices.receive(context, message);
    }
    self.entered.send(()).unwrap();
    self.go_on.lock().unwrap().recv().unwrap();
    Ok(())
  }
}

#[test]
fn a_watch_during_a_run_on_another_thread_is_in_place_when_the_call_returns() {
  let mut spec = FraktorSpec::new("TestActorRefWatchBusy");
  let subject = TestActorRef::from_props(spec.system_mut(), echo_actor_props()).actor_ref();
  let (entered, has_entered) = mpsc::channel();
  let (go_on, may_go_on) = mpsc::channel();
  let may_go_on = Arc::new(Mutex::new(may_go_on));
  let notices = Watcher::default();
  let watcher = TestActorRef::new(spec.system_mut(), {
    let notices = notices.clone();
    move || Busy { entered: entered.clone(), go_on: Arc::clone(&may_go_on), notices: notices.clone() }
  });
  let (busy, dead_letters) = (watcher.actor_ref(), spec.system().dead_letters());
  let runner = thread::spawn(move || busy.tell("work", dead_letters));
  has_entered.recv().unwrap();
  let releaser = thread::spawn(move || {
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(20)));
    go_on.send(()).unwrap();
  });
  watcher.watch(&subject);
  subject.tell(PoisonPill, spec.system().dead_letters());
  runner.join().unwrap();
  releaser.join().unwrap();
  spec.system_mut().run_until_idle();
  assert_eq!(*notices.0.lock().unwrap(), [(subject, true)]);
  spec.terminate();
}
