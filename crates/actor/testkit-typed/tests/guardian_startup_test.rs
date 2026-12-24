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

//! What a typed guardian sees of the start of its system (#2720).
//!
//! `GuardianStartupSpec.scala` sends its message once the constructor has returned.
//! An extension can send one before, and it can fail. The guardian has a cell by then,
//! which holds back every message until the system has started
//! (`GuardianStartupBehavior.scala:37-54`).

use std::{
  any::Any,
  convert::Infallible,
  iter,
  panic::{self, AssertUnwindSafe},
  sync::{
    mpsc::{self, Receiver, Sender},
    Arc,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{extension::ExtensionError, setup::ActorSystemSetup};
use fraktor_actor_typed::{
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
  extension::{Extension, ExtensionId, TypedExtensionsSetup},
};
use fraktor_testkit_typed::{TestException, TestKitSettings};

use crate::support::{dispatchers, setup};

struct Loaded;

impl Extension for Loaded {}

/// An extension that calls `F` while it is loaded.
struct OnLoad<F>(F);

impl<F> ExtensionId for OnLoad<F>
where
  F: Fn(&ActorSystem<Infallible>) -> Result<(), ExtensionError> + Send + Sync + 'static,
{
  type Ext = Loaded;

  fn create_extension(&self, system: &ActorSystem<Infallible>) -> Result<Loaded, ExtensionError> {
    (self.0)(system).map(|()| Loaded)
  }
}

/// Says that it has started, and then what `name` makes of each message.
fn guardian<T: Send + 'static>(told: Sender<String>, name: fn(T) -> String) -> Behavior<T> {
  Behaviors::setup(move |_| {
    told.send("started".to_owned()).expect("the test listens");
    let told = told.clone();
    Behaviors::receive_message(move |message| {
      told.send(name(message)).expect("the test listens");
      Behaviors::same()
    })
  })
}

/// Starts a system that loads an extension with `on_load`.
fn start<T: Send + 'static>(
  guardian: Behavior<T>,
  setup: ActorSystemSetup,
  on_load: impl Fn(&ActorSystem<Infallible>) -> Result<(), ExtensionError> + Send + Sync + 'static,
) -> Result<ActorSystem<T>, ExtensionError> {
  let setup = setup.with_setup(TypedExtensionsSetup::new().with_library_extension(OnLoad(on_load)));
  ActorSystem::try_with_setup(guardian, "GuardianStartup", Arc::new(ChannelBoundary::new()), setup)
}

/// Has `system` tell the test when it has ended.
fn tell_the_end(system: &ActorSystem<Infallible>, told: &Sender<String>) {
  let told = told.clone();
  let ended = move || told.send("ended".to_owned()).expect("the test listens");
  system.classic().register_on_termination(ended).expect("the system runs");
}

/// The next `count` things that the test is told, or fewer if no more can come.
fn next(told: &Receiver<String>, count: usize) -> Vec<String> {
  let limit = TestKitSettings::new().dilated(Duration::from_secs(10));
  iter::from_fn(|| told.recv_timeout(limit).ok()).take(count).collect()
}

#[test]
fn messages_from_the_start_come_first_and_in_their_order() {
  for setup in [ActorSystemSetup::empty(), setup(dispatchers())] {
    let (tell, told) = mpsc::channel();
    let started = start(guardian(tell, |number: u32| number.to_string()), setup, |system| {
      let guardian = system.guardian().unsafe_upcast::<u32>();
      (1..=3).for_each(|number| guardian.tell(number));
      Ok(())
    });
    let system = started.expect("the system starts");
    system.tell(4);
    system.classic().downgrade().run_until_idle();
    assert_eq!(next(&told, 5), ["started", "1", "2", "3", "4"]);
  }
}

#[test]
fn a_guardian_of_any_message_sees_nothing_of_the_start() {
  let (tell, told) = mpsc::channel();
  let name = |message: Box<dyn Any + Send>| message.downcast().map_or("something else".to_owned(), |text| *text);
  let started = start(guardian(tell, name), ActorSystemSetup::empty(), |system| {
    system.guardian().unsafe_upcast::<String>().tell("early".to_owned());
    Ok(())
  });
  let system = started.expect("the system starts");
  system.tell(Box::new("late".to_owned()));
  system.classic().downgrade().run_until_idle();
  drop(system);
  assert_eq!(next(&told, 4), ["started", "early", "late"]);
}

#[test]
fn a_system_that_does_not_start_ends_and_its_guardian_sees_nothing() {
  for setup in [ActorSystemSetup::empty(), setup(dispatchers())] {
    let (tell, told) = mpsc::channel();
    let end = tell.clone();
    let started = start(guardian(tell, |number: u32| number.to_string()), setup, move |system| {
      system.guardian().unsafe_upcast::<u32>().tell(1);
      tell_the_end(system, &end);
      Err(ExtensionError::new("RuntimeException", "the extension fails"))
    });
    assert!(started.is_err(), "the extension fails the start");
    assert_eq!(next(&told, 2), ["ended"]);
  }
}

/// `Start` runs the `setup` of the user, so what fails there is a guardian that
/// runs already. The constructor does not wait for it.
#[test]
fn a_guardian_whose_setup_fails_ends_its_system() {
  for setup in [ActorSystemSetup::empty(), setup(dispatchers())] {
    let (tell, told) = mpsc::channel();
    let fails = Behaviors::try_setup(|_| Err::<Behavior<u32>, _>(TestException::new("the setup fails").into()));
    let started = start(fails, setup, move |system| {
      tell_the_end(system, &tell);
      Ok(())
    });
    let system = started.expect("the system starts");
    system.classic().downgrade().run_until_idle();
    assert_eq!(next(&told, 1), ["ended"]);
  }
}

/// `GuardianStartupBehavior.StashCapacity` (`GuardianStartupBehavior.scala:35`).
#[test]
fn a_guardian_holds_back_a_thousand_messages_and_fails_at_one_more() {
  for sent in [1000, 1001] {
    let (tell, told) = mpsc::channel();
    let started = start(guardian(tell, |number: u32| number.to_string()), ActorSystemSetup::empty(), move |system| {
      let guardian = system.guardian().unsafe_upcast::<u32>();
      (1..=sent).for_each(|number| guardian.tell(number));
      Ok(())
    });
    let system = started.expect("the system starts");
    system.classic().downgrade().run_until_idle();
    let is_held = sent == 1000;
    assert_eq!(system.when_terminated().is_completed(), !is_held, "{sent} messages");
    drop(system);
    let all = iter::once("started".to_owned()).chain((1..=sent).map(|number| number.to_string()));
    assert_eq!(next(&told, 1002), if is_held { all.collect() } else { Vec::new() }, "{sent} messages");
  }
}

/// `Behavior.validateAsInitial` and the `require` of `ActorSystem.scala:305-306`.
#[test]
fn a_behavior_that_cannot_start_is_no_guardian() {
  type Make = fn() -> Behavior<u32>;
  let wrong: [(Make, &str); 3] = [
    (Behaviors::same, "cannot use Same as initial behavior"),
    (Behaviors::unhandled, "cannot use Unhandled as initial behavior"),
    (Behaviors::stopped, "the guardian behavior Stopped() has already stopped"),
  ];
  for (behavior, message) in wrong {
    let start = || ActorSystem::new(behavior(), "GuardianStartup", Arc::new(ChannelBoundary::new()));
    let refused = panic::catch_unwind(AssertUnwindSafe(start)).err().expect("the constructor refuses it");
    assert_eq!(refused.downcast_ref::<String>().map(String::as_str), Some(message));
  }
}
