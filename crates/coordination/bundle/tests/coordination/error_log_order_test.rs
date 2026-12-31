// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The error of a lease that could not be made is logged before another caller makes the lease
//! (#3985).
//!
//! In Pekko v2.0.0 `log.error` runs inside the function that `computeIfAbsent` calls
//! (`LeaseProvider.scala:65-96`), so the key is taken until the error is published.
//!
//! A subscriber of the errors runs on the thread that logs. The tests hold that thread there, and the
//! signals of the execution host tell when another caller sleeps, so no test waits for time to pass.

use std::{
  panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{self, Receiver, Sender},
    Arc, Mutex,
  },
  thread::{self, JoinHandle},
};

use fraktor_actor_kernel::kernel::{actor::logging::Error, event::EventClass};
use fraktor_coordination::lease::{
  provider::{LeaseProvider, LeaseProviderError},
  Lease, LeaseError,
};

use crate::{
  host::{watch_this_thread, SleepWatch, TestSystem},
  lease_provider_spec::{lease_of, provider, section, setup},
};

const CONFIG_PATH: &str = "lease-fails-once";

type Answer = Result<Arc<dyn Lease>, LeaseProviderError>;

/// What the callers, the implementation and the subscriber of the errors do, in this order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Event {
  /// The implementation makes the lease.
  Making,
  /// The error is being logged.
  Logging,
  /// The subscriber has the error.
  Logged,
  /// The second caller sleeps behind the first one.
  Asleep,
}

struct TellsOfSleep(Sender<Event>);

impl SleepWatch for TellsOfSleep {
  fn sleeps(&self, asleep: bool) {
    if asleep {
      // A test that has failed listens no more.
      self.0.send(Event::Asleep).unwrap_or_default();
    }
  }
}

/// A provider whose first lease fails, and a subscriber that runs `on_error` for each error.
struct Stage {
  system: TestSystem,
  tell: Sender<Event>,
  told: Receiver<Event>,
}

impl Stage {
  fn new(on_error: impl Fn(&LeaseProvider) + Send + Sync + 'static) -> Self {
    let (tell, told) = mpsc::channel();
    let calls = AtomicUsize::new(0);
    let making = tell.clone();
    let setup = setup(&Arc::default()).with_lease_config(CONFIG_PATH, section("FailsOnce", 100)).with_implementation(
      "FailsOnce",
      move |settings, _| {
        making.send(Event::Making).unwrap_or_default();
        if calls.fetch_add(1, Ordering::SeqCst) == 0 {
          return Err(LeaseError::Failed("the lease resource is down".to_owned()));
        }
        Ok(lease_of(settings))
      },
    );
    let mut system = TestSystem::new(setup);
    let (weak, logging) = (system.system.downgrade(), tell.clone());
    let subscriber = system.system.function_ref("holds-the-log", move |_, _| {
      logging.send(Event::Logging).unwrap_or_default();
      on_error(&LeaseProvider::get(&weak).expect("the provider"));
      logging.send(Event::Logged).unwrap_or_default();
    });
    assert!(system.system.event_stream().subscribe(Some(subscriber), EventClass::of::<Error>()), "it is new");
    Self { system, tell, told }
  }

  /// Looks the lease up on a thread of its own. The result is `None` when the lookup panics.
  fn look_up(&self) -> JoinHandle<Option<Answer>> {
    let (provider, tell) = (provider(&self.system), self.tell.clone());
    thread::spawn(move || {
      watch_this_thread(Arc::new(TellsOfSleep(tell)));
      catch_unwind(AssertUnwindSafe(|| get(&provider))).ok()
    })
  }

  fn next<const COUNT: usize>(&self) -> [Event; COUNT] {
    [(); COUNT].map(|()| self.told.recv().expect("the callers go on"))
  }

  /// As [`next`](Self::next), without the sleeps. A caller that was woken may sleep once more while the other
  /// one takes the failed lookup out of the table of the provider.
  fn next_awake<const COUNT: usize>(&self) -> [Event; COUNT] {
    let mut awake = self.told.iter().filter(|event| *event != Event::Asleep);
    [(); COUNT].map(|()| awake.next().expect("the callers go on"))
  }
}

fn get(provider: &LeaseProvider) -> Answer {
  provider.get_lease("a", CONFIG_PATH, "owner1")
}

fn is_creation_failure(answer: Option<Answer>) -> bool {
  matches!(answer, Some(Err(LeaseProviderError::CreationFailed { .. })))
}

#[test]
fn another_caller_makes_the_lease_only_after_the_error_is_logged() {
  let (go_on, may_go_on) = mpsc::channel::<()>();
  let may_go_on = Mutex::new(may_go_on);
  let mut stage = Stage::new(move |_| may_go_on.lock().expect("gate").recv().unwrap_or_default());

  let first = stage.look_up();
  assert_eq!(stage.next(), [Event::Making, Event::Logging]);
  let second = stage.look_up();
  assert_eq!(stage.next(), [Event::Asleep], "the second caller waits while the error is being logged");
  go_on.send(()).expect("the subscriber waits");
  assert_eq!(stage.next_awake(), [Event::Logged, Event::Making]);

  assert!(is_creation_failure(first.join().expect("first")));
  second.join().expect("second").expect("no panic").expect("the second caller makes the lease");
  assert_eq!(stage.system.errors(), ["the lease resource is down"]);
}

// A panic leaves `computeIfAbsent` as an exception of `log.error` does, and the key is free again.
#[test]
fn a_panic_while_the_error_is_logged_frees_the_key() {
  let (go_on, may_go_on) = mpsc::channel::<()>();
  let may_go_on = Mutex::new(may_go_on);
  let stage = Stage::new(move |_| {
    may_go_on.lock().expect("gate").recv().unwrap_or_default();
    // Unwinds as a panic does, and prints no message.
    resume_unwind(Box::new("the subscriber panics"));
  });

  let first = stage.look_up();
  assert_eq!(stage.next(), [Event::Making, Event::Logging]);
  let second = stage.look_up();
  assert_eq!(stage.next(), [Event::Asleep]);
  go_on.send(()).expect("the subscriber waits");
  assert_eq!(stage.next_awake(), [Event::Making], "the caller that slept makes the lease");

  assert!(first.join().expect("first").is_none(), "the panic reaches the caller");
  let made = second.join().expect("second").expect("no panic").expect("the second caller makes the lease");
  let found = get(&provider(&stage.system)).expect("the lease");
  assert!(Arc::ptr_eq(&made, &found), "the provider keeps the lease");
}

#[test]
fn a_panic_while_the_error_is_logged_lets_a_later_caller_make_the_lease() {
  let stage = Stage::new(|_| resume_unwind(Box::new("the subscriber panics")));
  let provider = provider(&stage.system);
  assert!(catch_unwind(AssertUnwindSafe(|| get(&provider))).is_err(), "the panic reaches the caller");
  let made = get(&provider).expect("the key is free");
  assert!(Arc::ptr_eq(&made, &get(&provider).expect("the lease")), "the provider keeps the lease");
}

// The subscriber runs inside the creation. `computeIfAbsent` refuses its lookup, and that refusal is not
// logged, because it is thrown before the function that logs.
#[test]
fn a_lookup_from_a_subscriber_of_the_error_is_refused_and_not_logged() {
  let answers = Arc::new(Mutex::new(Vec::new()));
  let seen = Arc::clone(&answers);
  let mut stage = Stage::new(move |provider| {
    let answer = get(provider).map(|_| ());
    seen.lock().expect("answers").push(answer);
  });
  assert!(is_creation_failure(Some(get(&provider(&stage.system)))));
  let answers = answers.lock().expect("answers");
  assert!(matches!(answers[..], [Err(LeaseProviderError::RecursiveLookup)]), "{answers:?}");
  assert_eq!(stage.next(), [Event::Making, Event::Logging, Event::Logged]);
  assert_eq!(stage.system.errors(), ["the lease resource is down"]);
}
