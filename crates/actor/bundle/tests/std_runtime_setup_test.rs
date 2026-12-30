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

//! Classic systems that `StdRuntimeSetup` starts on threads of their own, which no test
//! drives.
//!
//! The setups follow `ActorSystemSetup.scala:81-94`: the last one of a kind counts.

use std::fmt::Debug;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::{ManualRuntimeSetup, StdRuntimeSetup};
use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::Setup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::DispatcherPrerequisites;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::{WakeSignal, WakeSignalFactory};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

fn limit() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(20))
}

/// Answers with the name of its thread.
struct Answers(Sender<String>);

impl Actor for Answers {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    self.0.send(thread::current().name().unwrap_or_default().to_string()).expect("the test listens");
    Ok(())
  }
}

fn ask_thread(system: &mut ActorSystem) -> String {
  let (answer, answers) = channel();
  system.actor_of(Props::new(move || Answers(answer.clone()))).tell((), system.dead_letters());
  answers.recv_timeout(limit()).expect("the actor answers")
}

fn refusal<T: Debug>(drive: impl FnOnce() -> T) -> String {
  let refusal = catch_unwind(AssertUnwindSafe(drive)).expect_err("the system refuses its caller");
  *refusal.downcast::<String>().expect("a text")
}

#[test]
fn a_caller_cannot_drive_the_system() {
  let mut system = ActorSystem::create_with_setup("Undriven", StdRuntimeSetup).expect("the system starts");
  let weak = system.downgrade();
  let refusals = [
    refusal(|| system.run_until_idle()),
    refusal(|| system.run_one()),
    refusal(|| weak.run_until_idle()),
    refusal(|| weak.run_one()),
    weak.run_one_checked().expect_err("the system refuses its caller").to_string(),
  ];
  for refusal in refusals {
    assert!(refusal.contains("the actor system Undriven runs on the threads of its runtime"), "{refusal}");
    assert!(refusal.contains("ManualRuntimeSetup"), "{refusal}");
  }
  let thread = ask_thread(&mut system);
  assert!(thread.starts_with("Undriven-pekko.actor.default-dispatcher-"), "{thread}");
  system.close().expect("`close` only waits");
  assert!(system.when_terminated().is_completed());
}

/// Tells another actor that it runs, and waits until that one runs too.
struct Meets(Option<(Sender<()>, Receiver<()>, Sender<bool>)>);

impl Actor for Meets {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    let (here, there, met) = self.0.take().expect("one message");
    here.send(()).expect("the other actor waits");
    met.send(there.recv_timeout(limit()).is_ok()).expect("the test listens");
    Ok(())
  }
}

#[test]
fn an_actor_that_blocks_stops_no_other() {
  let mut system = ActorSystem::create_with_setup("Together", StdRuntimeSetup).expect("the system starts");
  let ((to_first, first), (to_second, second), (met, meetings)) = (channel(), channel(), channel());
  for ends in [(to_second, first, met.clone()), (to_first, second, met)] {
    let ends = Mutex::new(Some(ends));
    let actor = system.actor_of(Props::new(move || Meets(ends.lock().expect("one actor").take())));
    actor.tell((), system.dead_letters());
  }
  for _ in 0..2 {
    assert!(meetings.recv_timeout(limit()).expect("both actors run"), "the actors run at the same time");
  }
  system.terminate().try_await_result(limit()).expect("the system ends");
}

#[test]
fn one_setup_starts_several_systems() {
  let setup = StdRuntimeSetup;
  let mut systems = ["First", "Second"].map(|name| ActorSystem::create_with_setup(name, setup).expect(name));
  systems[0].terminate().try_await_result(limit()).expect("the first system ends");
  ask_thread(&mut systems[1]);
  systems[1].terminate().try_await_result(limit()).expect("the second system ends");
}

#[test]
fn an_invalid_name_is_an_error() {
  let error = ActorSystem::create_with_setup("not a name", StdRuntimeSetup).expect_err("the name is refused");
  assert!(error.to_string().contains("invalid ActorSystem name"), "{error}");
}

/// Counts the signals that a system asks it for.
struct Counted(Arc<AtomicUsize>);

impl WakeSignalFactory for Counted {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    self.0.fetch_add(1, Ordering::SeqCst);
    CondvarSignalFactory.new_signal()
  }
}

#[test]
fn the_prerequisites_of_the_application_go_ahead() {
  let own = |used: &Arc<AtomicUsize>| DispatcherPrerequisites::new(Arc::new(Counted(Arc::clone(used))));
  let uses = [(); 2].map(|()| Arc::default());
  let setups = [own(&uses[0]).and(StdRuntimeSetup), StdRuntimeSetup.and(own(&uses[1]))];
  for (setup, used) in setups.into_iter().zip(&uses) {
    let mut system = ActorSystem::create_with_setup("Ahead", setup).expect("the system starts");
    assert!(used.load(Ordering::SeqCst) > 0, "the system waits on the signals of the application");
    ask_thread(&mut system);
    system.terminate().try_await_result(limit()).expect("the system ends");
  }
}

#[test]
fn the_runtime_that_comes_last_is_the_only_one() {
  let last = ManualRuntimeSetup::new().and(StdRuntimeSetup);
  let mut system = ActorSystem::create_with_setup("Last", last).expect("the system starts");
  assert!(ask_thread(&mut system).starts_with("Last-pekko.actor.default-dispatcher-"));
  refusal(|| system.run_until_idle());
  system.terminate().try_await_result(limit()).expect("the system ends");
}
