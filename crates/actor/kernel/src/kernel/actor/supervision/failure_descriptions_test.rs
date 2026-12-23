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

extern crate std;

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;
use core::any::Any;
use core::fmt;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use fraktor_actor_port::supervision::RunOutcome;

use super::FailureDescriptions;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::logging::{Error, LogEvent};
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{ChannelBoundary, UnwindCatcher};

use crate::kernel::actor::supervision::{ActorError, DescribingCatcher, FailureCause};
use core::error;
use std::panic;
#[derive(Debug)]
struct Boom(&'static str);

impl fmt::Display for Boom {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.0)
  }
}

#[derive(Debug)]
struct Unlisted;

/// Panics with the payload its factory builds on every message.
struct Thrower(fn() -> Box<dyn Any + Send>);

impl Actor for Thrower {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    panic::resume_unwind((self.0)());
  }
}

/// The failure `Error` an actor that throws `payload` publishes, as
/// `(message, cause_name, is Boom)`, with `None` for a failure without a
/// message.
type Published = (Option<String>, Option<String>, bool);

fn published_failures(system: &mut ActorSystem, payload: fn() -> Box<dyn Any + Send>) -> Vec<Published> {
  let errors = Arc::new(Mutex::new(Vec::new()));
  let observed = Arc::clone(&errors);
  let listener = system.function_ref("errors", move |_: Option<&ActorRef>, message: Message| {
    if let Some(error) = message.downcast_ref::<Error>() {
      observed.lock().unwrap().push((
        error.message().map(String::from),
        error.cause_name().map(String::from),
        error.is_cause::<Boom>(),
      ));
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<Error>());
  let thrower = system.actor_of(Props::new(move || Thrower(payload)));
  system.run_until_idle();
  thrower.tell("fail", thrower.clone());
  system.run_until_idle();
  let recorded = errors.lock().unwrap().clone();
  system.terminate();
  recorded
}

fn listing_boom() -> ActorSystemSetup {
  ActorSystemSetup::empty().with_setup(FailureDescriptions::empty().with::<Boom>())
}

#[test]
fn a_listed_payload_gives_the_failure_its_text_and_type_name() {
  let mut system = ActorSystem::with_setup("listed", Arc::new(ChannelBoundary::new()), listing_boom());
  let errors = published_failures(&mut system, || Box::new(Boom("boom")));
  assert_eq!(
    errors,
    [(Some(String::from("boom")), Some(String::from(core::any::type_name::<Boom>())), true)],
    "a listed payload is described through Display and still answers its own type"
  );
}

#[test]
fn a_raised_actor_error_gives_the_failure_it_carries() {
  let mut system = ActorSystem::new("raised-actor-error", Arc::new(ChannelBoundary::new()));
  let errors = published_failures(&mut system, || Box::new(ActorError::custom(Boom("boom"))));
  assert_eq!(
    errors,
    [(Some(String::from("boom")), Some(String::from(core::any::type_name::<Boom>())), true)],
    "a raised ActorError reads as one a hook returned"
  );
}

#[test]
fn a_raised_actor_error_describes_the_listed_payload_it_caught() {
  let mut system = ActorSystem::with_setup("raised-caught", Arc::new(ChannelBoundary::new()), listing_boom());
  let errors = published_failures(&mut system, || Box::new(ActorError::from_panic_payload(Box::new(Boom("boom")))));
  assert_eq!(errors, [(Some(String::from("boom")), Some(String::from(core::any::type_name::<Boom>())), true)]);
}

#[test]
fn a_replacing_catcher_describes_a_listed_payload_too() {
  let mut system = ActorSystem::with_setup_and_failure_catcher(
    "listed-replaced",
    Arc::new(ChannelBoundary::new()),
    listing_boom(),
    Arc::new(UnwindCatcher),
  );
  let errors = published_failures(&mut system, || Box::new(Boom("boom")));
  assert_eq!(errors, [(Some(String::from("boom")), Some(String::from(core::any::type_name::<Boom>())), true)]);
}

#[test]
fn a_boxed_error_is_described_without_a_listing() {
  let mut system = ActorSystem::new("boxed-error", Arc::new(ChannelBoundary::new()));
  let errors = published_failures(&mut system, || {
    let error: Box<dyn error::Error + Send + Sync> = Box::from("boxed boom");
    Box::new(error)
  });
  assert_eq!(
    errors,
    [(
      Some(String::from("boxed boom")),
      Some(String::from(core::any::type_name::<Box<dyn core::error::Error + Send + Sync>>())),
      false
    )]
  );
}

#[derive(Debug)]
struct UndisplayableError;

impl fmt::Display for UndisplayableError {
  fn fmt(&self, _formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    panic!("the description itself fails")
  }
}

impl error::Error for UndisplayableError {}

#[test]
fn a_description_that_panics_leaves_the_failure_undescribed() {
  let mut system = ActorSystem::new("undisplayable", Arc::new(ChannelBoundary::new()));
  let errors = published_failures(&mut system, || {
    let error: Box<dyn error::Error + Send + Sync> = Box::new(UndisplayableError);
    Box::new(error)
  });
  assert_eq!(
    errors,
    [(None, Some(String::from(core::any::type_name::<Box<dyn Any + Send>>())), false)],
    "the failure still reaches supervision and is logged as it was before the description"
  );
}

#[test]
fn string_payloads_are_described_as_before() {
  let mut system = ActorSystem::with_setup("strings", Arc::new(ChannelBoundary::new()), listing_boom());
  let text = published_failures(&mut system, || Box::new("plain"));
  assert_eq!(text, [(Some(String::from("plain")), Some(String::from(core::any::type_name::<&str>())), false)]);
  let mut system = ActorSystem::with_setup("owned-strings", Arc::new(ChannelBoundary::new()), listing_boom());
  let owned = published_failures(&mut system, || Box::new(String::from("owned")));
  assert_eq!(owned, [(Some(String::from("owned")), Some(String::from(core::any::type_name::<String>())), false)]);
}

#[test]
fn an_unlisted_payload_keeps_no_text_and_the_erased_name() {
  let mut system = ActorSystem::with_setup("unlisted", Arc::new(ChannelBoundary::new()), listing_boom());
  let errors = published_failures(&mut system, || Box::new(Unlisted));
  assert_eq!(errors, [(None, Some(String::from(core::any::type_name::<Box<dyn Any + Send>>())), false)]);
}

#[test]
fn the_settings_name_the_listed_types() {
  let descriptions = FailureDescriptions::empty().with::<Boom>();
  assert_eq!(std::format!("{descriptions:?}"), std::format!("[{:?}]", core::any::type_name::<Boom>()));
}

#[derive(Debug)]
struct UndisplayableBoom;

impl fmt::Display for UndisplayableBoom {
  fn fmt(&self, _formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    panic!("the description itself fails")
  }
}

#[test]
fn the_system_describes_the_panic_payload_of_a_caught_failure() {
  let system = ActorSystem::with_setup("describe-listed", Arc::new(ChannelBoundary::new()), listing_boom());
  let caught = ActorError::from_panic_payload(Box::new(Boom("boom")));
  assert_eq!(std::format!("{caught}"), "<panic>", "a caught payload has no text until the system describes it");
  let cause = FailureCause::from(caught.clone());
  assert_eq!((cause.message(), cause.cause_type()), (None, Some(core::any::type_name::<Box<dyn Any + Send>>())));
  let described = system.downgrade().describe_failure(&caught).expect("a listed payload is described");
  assert_eq!(std::format!("{described}"), "boom");
  assert_eq!(described.cause_type(), core::any::type_name::<Boom>());
  assert!(described.is::<Boom>(), "the described failure still answers its own type");
  assert!(system.downgrade().describe_failure(&described).is_none(), "a described failure is described once");
}

#[test]
fn the_system_leaves_an_unlisted_payload_and_a_plain_error_undescribed() {
  let system = ActorSystem::with_setup("describe-unlisted", Arc::new(ChannelBoundary::new()), listing_boom());
  let weak = system.downgrade();
  assert!(weak.describe_failure(&ActorError::from_panic_payload(Box::new(Unlisted))).is_none());
  assert!(weak.describe_failure(&ActorError::message("plain")).is_none(), "an error that has its text keeps it");
}

#[test]
fn a_description_that_panics_leaves_the_caught_failure_undescribed() {
  let setup = ActorSystemSetup::empty().with_setup(FailureDescriptions::empty().with::<UndisplayableBoom>());
  let system = ActorSystem::with_setup("describe-undisplayable", Arc::new(ChannelBoundary::new()), setup);
  let caught = ActorError::from_panic_payload(Box::new(UndisplayableBoom));
  assert!(
    system.downgrade().describe_failure(&caught).is_none(),
    "the panic of the description stays under the system's catcher"
  );
}

/// A panic payload that counts its drops on `drops` and, while `remaining`
/// is above zero, panics with the next link when dropped.
struct PanicChain {
  remaining: usize,
  drops: Arc<AtomicUsize>,
}

impl Drop for PanicChain {
  fn drop(&mut self) {
    self.drops.fetch_add(1, Ordering::SeqCst);
    if self.remaining > 0 {
      panic::panic_any(PanicChain { remaining: self.remaining - 1, drops: Arc::clone(&self.drops) });
    }
  }
}

/// A listed value whose description panics with a long chain of payloads
/// counted on its field.
#[derive(Debug)]
struct ThrowsAChain(Arc<AtomicUsize>);

impl fmt::Display for ThrowsAChain {
  fn fmt(&self, _formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    panic::panic_any(PanicChain { remaining: 9, drops: Arc::clone(&self.0) })
  }
}

#[test]
fn the_system_drops_what_a_panicking_description_throws_three_times_and_leaks_the_rest() {
  let drops = Arc::new(AtomicUsize::new(0));
  let setup = ActorSystemSetup::empty().with_setup(FailureDescriptions::empty().with::<ThrowsAChain>());
  let system = ActorSystem::with_setup("describe-chain", Arc::new(ChannelBoundary::new()), setup);
  let caught = ActorError::from_panic_payload(Box::new(ThrowsAChain(Arc::clone(&drops))));
  assert!(system.downgrade().describe_failure(&caught).is_none(), "the description panicked");
  drop(caught);
  assert_eq!(drops.load(Ordering::SeqCst), 3, "the thrown payloads are dropped three times");
  assert_eq!(Arc::strong_count(&drops), 2, "the payload left after three drops is leaked, not dropped");
}

#[test]
fn a_describing_catcher_drops_what_a_panicking_description_throws_three_times_and_leaks_the_rest() {
  let drops = Arc::new(AtomicUsize::new(0));
  let catcher = DescribingCatcher::wrap(Arc::new(UnwindCatcher), FailureDescriptions::empty().with::<ThrowsAChain>());
  let thrown = Arc::clone(&drops);
  let outcome = catcher.run(&mut || panic::panic_any(ThrowsAChain(Arc::clone(&thrown))));
  assert!(
    matches!(&outcome, RunOutcome::Failed { message: None, payload: Some(_), .. }),
    "a failure whose description panics stays undescribed"
  );
  drop((outcome, thrown));
  assert_eq!(drops.load(Ordering::SeqCst), 3, "the thrown payloads are dropped three times");
  assert_eq!(Arc::strong_count(&drops), 2, "the payload left after three drops is leaked, not dropped");
}
