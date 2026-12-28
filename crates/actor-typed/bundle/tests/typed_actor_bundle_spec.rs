// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Typed systems of [`TypedActorBundle`] on the threads of the standard library.

use std::{
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, StdLockFactory};
use fraktor_actor_kernel::kernel::{actor::setup::ActorSystemSetup, dispatch::DispatcherPrerequisites};
use fraktor_actor_port::sync::{LockFactory, RawLock};
use fraktor_actor_typed::TypedActorBundle;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

struct Greet {
  whom: String,
  reply_to: ActorRef<String>,
}

fn greeter() -> Behavior<Greet> {
  Behaviors::receive_message(|greet: Greet| {
    greet.reply_to.tell(format!("Hello, {}!", greet.whom));
    Behaviors::same()
  })
}

/// A guardian that greets each name through a child, and stops on an empty name.
fn guardian(replies: mpsc::Sender<String>) -> Behavior<String> {
  Behaviors::setup(move |ctx| {
    let greeter = ctx.spawn(greeter(), "greeter");
    let replies = replies.clone();
    let printer = ctx.spawn(
      Behaviors::receive_message(move |reply: String| {
        replies.send(reply).expect("the test waits for the reply");
        Behaviors::same()
      }),
      "printer",
    );
    Behaviors::receive_message(move |whom: String| {
      if whom.is_empty() {
        return Behaviors::stopped();
      }
      greeter.tell(Greet { whom, reply_to: printer.clone() });
      Behaviors::same()
    })
  })
}

/// Drives `system` until `answer` has a value. The system actors run on threads
/// of their own, so one `run_until_idle` may return before they are done.
fn drive_until<T: Send + 'static, R>(system: &mut ActorSystem<T>, mut answer: impl FnMut() -> Option<R>) -> R {
  let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(10));
  let since = Instant::now();
  loop {
    system.run_until_idle();
    if let Some(value) = answer() {
      return value;
    }
    assert!(since.elapsed() < limit, "the system gives no answer within {limit:?}");
    thread::yield_now();
  }
}

#[test]
fn create_runs_the_guardian_and_ends_the_system_with_it() {
  let (replies, received) = mpsc::channel();
  let mut system = TypedActorBundle::create(guardian(replies), "typed-bundle");

  assert_eq!(system.name(), "typed-bundle");
  assert_eq!(system.path().to_string(), "fraktor://typed-bundle/user");
  assert!(
    system.settings().setup().get::<DispatcherPrerequisites>().is_some(),
    "the dispatchers get the signals and the locks of the standard library"
  );
  system.tell(String::from("fraktor"));
  assert_eq!(drive_until(&mut system, || received.try_recv().ok()), "Hello, fraktor!");
  assert!(!system.when_terminated().is_completed(), "the system runs as long as its guardian");

  system.tell(String::new());
  let terminated = system.when_terminated();
  drive_until(&mut system, || terminated.is_completed().then_some(()));
}

struct CountingLocks {
  made: Arc<AtomicUsize>,
}

impl LockFactory for CountingLocks {
  fn new_lock(&self) -> Box<dyn RawLock> {
    self.made.fetch_add(1, Ordering::Relaxed);
    StdLockFactory.new_lock()
  }
}

#[test]
fn create_with_setup_keeps_the_prerequisites_of_the_caller() {
  let made = Arc::new(AtomicUsize::new(0));
  let prerequisites = DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory))
    .with_lock_factory(Arc::new(CountingLocks { made: Arc::clone(&made) }));
  let (replies, received) = mpsc::channel();
  let setup = ActorSystemSetup::empty().with_setup(prerequisites);
  let mut system = TypedActorBundle::create_with_setup(guardian(replies), "typed-bundle-setup", setup);

  assert!(made.load(Ordering::Relaxed) > 0, "the system takes the locks of the caller's factory");
  system.tell(String::from("setup"));
  assert_eq!(drive_until(&mut system, || received.try_recv().ok()), "Hello, setup!");
  system.close().expect("the system ends within its limit");
}
