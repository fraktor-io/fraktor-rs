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

//! Classic systems that `TokioRuntimeSetup` starts on real Tokio runtimes, which no
//! test drives.
//!
//! The setups follow `ActorSystemSetup.scala:81-94`: the last one of a kind counts.

use std::fmt::Debug;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary, TokioRuntimeSetup};
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::{ClockSetup, Setup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::runtime_setup::BoundaryRuntimeSetup;
use fraktor_actor_port::Clock;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use tokio::runtime::{Builder, Runtime};

fn limit() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(20))
}

/// A runtime with one worker that runs only inside `block_on`, and one with one and one with four threads.
fn runtimes() -> [(&'static str, Runtime); 3] {
  let threads = |workers| Builder::new_multi_thread().worker_threads(workers).enable_time().build();
  [
    ("current thread", Builder::new_current_thread().enable_time().build()),
    ("one worker", threads(1)),
    ("four workers", threads(4)),
  ]
  .map(|(name, runtime)| (name, runtime.expect("a runtime")))
}

/// Answers with the name of its thread, and whether it can use Tokio there.
struct Answers(Sender<(String, bool)>);

impl Actor for Answers {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    let name = thread::current().name().unwrap_or_default().to_string();
    self.0.send((name, TokioRuntimeSetup::try_current().is_ok())).expect("the test listens");
    Ok(())
  }
}

fn ask_thread(system: &mut ActorSystem) -> (String, bool) {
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
  for (case, runtime) in runtimes() {
    let mut system =
      ActorSystem::create_with_setup("Undriven", TokioRuntimeSetup::new(runtime.handle().clone())).expect(case);
    let weak = system.downgrade();
    let refusals = [
      ("run_until_idle", refusal(|| system.run_until_idle())),
      ("run_one", refusal(|| system.run_one())),
      ("weak run_until_idle", refusal(|| weak.run_until_idle())),
      ("weak run_one", refusal(|| weak.run_one())),
    ];
    for (drive, refusal) in refusals {
      assert!(refusal.contains("the actor system Undriven runs on the threads of its runtime"), "{drive}: {refusal}");
      assert!(refusal.contains("ManualRuntimeSetup"), "{drive}: {refusal}");
    }
    assert!(ask_thread(&mut system).1, "{case}: the system goes on after the refusals");
    system.close().unwrap_or_else(|error| panic!("{case}: {error:?}"));
    assert!(system.when_terminated().is_completed(), "{case}: `close` only waits");
  }
}

#[test]
fn current_takes_the_runtime_of_the_caller() {
  assert!(TokioRuntimeSetup::try_current().is_err(), "the test runs outside Tokio");
  assert!(catch_unwind(TokioRuntimeSetup::current).is_err(), "there is no runtime to take");

  for (case, runtime) in runtimes() {
    let both =
      runtime.block_on(async { [TokioRuntimeSetup::current(), TokioRuntimeSetup::try_current().expect(case)] });
    for setup in both {
      let mut system = ActorSystem::create_with_setup("Current", setup).expect(case);
      assert!(ask_thread(&mut system).1, "{case}: the actor is inside the runtime");
      system.terminate().try_await_result(limit()).expect(case);
    }
  }
}

#[test]
fn one_setup_starts_several_systems() {
  for (case, runtime) in runtimes() {
    let setup = TokioRuntimeSetup::new(runtime.handle().clone());
    let mut systems = ["First", "Second"].map(|name| ActorSystem::create_with_setup(name, setup.clone()).expect(case));
    systems[0].terminate().try_await_result(limit()).expect(case);
    assert!(ask_thread(&mut systems[1]).1, "{case}: the second system does not end with the first");
    systems[1].terminate().try_await_result(limit()).expect(case);
  }
}

#[test]
fn an_invalid_name_is_an_error() {
  let (_, runtime) = &runtimes()[0];
  let error = ActorSystem::create_with_setup("not a name", TokioRuntimeSetup::new(runtime.handle().clone()))
    .expect_err("the name is refused");
  assert!(error.to_string().contains("invalid ActorSystem name"), "{error}");
}

struct Frozen;

impl Clock for Frozen {
  fn monotonic(&self) -> Duration {
    Duration::from_secs(7)
  }
}

#[test]
fn the_setups_of_the_application_go_ahead() {
  let own_threads = || {
    let pool = Arc::new(ThreadPoolExecutorFactory::new(1.try_into().expect("one thread")));
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(3))
  };
  for (case, runtime) in runtimes() {
    let tokio = || TokioRuntimeSetup::new(runtime.handle().clone());
    let clock: Arc<dyn Clock> = Arc::new(Frozen);
    let clock_setup = || ClockSetup::new(Arc::clone(&clock));
    // The runtime is asked for its part once all setups are there, so their order says nothing.
    let before = clock_setup().and(std_dispatcher_prerequisites()).and(own_threads()).and(tokio());
    let after = tokio().and(own_threads()).and(std_dispatcher_prerequisites()).and(clock_setup());
    for setup in [before, after] {
      let mut system = ActorSystem::create_with_setup("Ahead", setup).expect(case);
      let used = system.settings().setup().get::<ClockSetup>().expect("a clock").clock();
      assert!(Arc::ptr_eq(&used, &clock), "{case}: the clock of the application stays");
      let dispatcher = system.lookup_dispatcher(DEFAULT_DISPATCHER_ID).expect("the default dispatcher");
      assert_eq!(dispatcher.throughput().messages(), 3, "{case}");
      let (thread, in_runtime) = ask_thread(&mut system);
      assert!(thread.starts_with("Ahead-pekko.actor.default-dispatcher-"), "{case}: {thread}");
      assert!(!in_runtime, "{case}: the executor of the application knows no Tokio");
      system.terminate().try_await_result(limit()).expect(case);
    }
  }
}

#[test]
fn the_runtime_that_comes_last_is_the_only_one() {
  for (case, runtime) in runtimes() {
    let boundary = Arc::new(ChannelBoundary::new());
    let on_boundary = || BoundaryRuntimeSetup::new(boundary.clone());
    let tokio = || TokioRuntimeSetup::new(runtime.handle().clone());

    let mut system = ActorSystem::create_with_setup("Last", on_boundary().and(tokio())).expect(case);
    assert!(ask_thread(&mut system).1, "{case}: Tokio runs the system");
    assert_eq!(Arc::strong_count(&boundary), 1, "{case}: nobody asked for the replaced boundary");
    refusal(|| system.run_until_idle());
    system.terminate().try_await_result(limit()).expect(case);

    let mut system = ActorSystem::create_with_setup("Last", tokio().and(on_boundary())).expect(case);
    system.run_until_idle();
    assert!(Arc::strong_count(&boundary) > 1, "{case}: the boundary runs the system");
  }
}

/// Where the owner drops a system.
#[derive(Clone, Copy, Debug)]
enum Home {
  Outside,
  InReceive,
  InBlockOn,
  InTask,
}

/// Its `post_stop` waits for a task of the runtime.
struct Held {
  gate: Arc<Mutex<Receiver<()>>>,
  stopped: Arc<AtomicBool>,
}

impl Actor for Held {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    let opened = self.gate.lock().expect("one actor waits here").recv_timeout(limit());
    self.stopped.store(opened.is_ok(), Ordering::SeqCst);
    Ok(())
  }
}

type Work = Box<dyn FnOnce() + Send>;

/// Does its work in `receive`.
struct Owner(Arc<Mutex<Option<Work>>>);

impl Actor for Owner {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    let work = self.0.lock().expect("one owner").take();
    work.expect("one message")();
    Ok(())
  }
}

#[test]
fn a_drop_never_waits_for_its_own_runtime() {
  for home in [Home::Outside, Home::InReceive, Home::InBlockOn, Home::InTask] {
    for (case, runtime) in runtimes() {
      let mut system =
        ActorSystem::create_with_setup("Dropped", TokioRuntimeSetup::new(runtime.handle().clone())).expect(case);
      let (opener, gate) = channel();
      let (gate, stopped) = (Arc::new(Mutex::new(gate)), Arc::new(AtomicBool::new(false)));
      let seen = Arc::clone(&stopped);
      system.actor_of(Props::new(move || Held { gate: Arc::clone(&gate), stopped: Arc::clone(&stopped) }));
      let work = Arc::new(Mutex::new(None));
      let in_actor = Arc::clone(&work);
      let owner = system.actor_of(Props::new(move || Owner(Arc::clone(&in_actor))));
      let (end, dead_letters) = (system.when_terminated(), system.dead_letters());
      let (tell_returned, returned) = channel();
      let drops = move || {
        drop(system);
        tell_returned.send(()).expect("the test listens");
      };

      match home {
        | Home::Outside => drops(),
        | Home::InReceive => {
          *work.lock().expect("one owner") = Some(Box::new(drops));
          owner.tell((), dead_letters);
        },
        | Home::InBlockOn => runtime.block_on(async { drops() }),
        | Home::InTask => runtime.block_on(runtime.spawn(async { drops() })).expect("the task ends"),
      }
      returned.recv_timeout(limit()).unwrap_or_else(|_| panic!("{case}, {home:?}: the drop returns"));
      assert!(!end.is_completed() && !seen.load(Ordering::SeqCst), "{case}, {home:?}: the actor is still held");

      let let_go = runtime.spawn(async move { opener.send(()) });
      runtime.block_on(let_go).expect("the task ends").expect("the actor waits");
      end.try_await_result(limit()).unwrap_or_else(|error| panic!("{case}, {home:?}: {error:?}"));
      assert!(seen.load(Ordering::SeqCst), "{case}, {home:?}: the actor stopped in order");
    }
  }
}
