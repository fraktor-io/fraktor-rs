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

//! Regression tests for `EventFilter::of::<T>()`, which matches an error
//! event by the concrete type of its cause value, as Pekko's `EventFilter[A]`
//! matches the runtime class of the cause (`TestEventListener.scala`,
//! `ErrorFilter`). Needed by `SupervisorSpec`'s
//! `EventFilter[ConfigurationException](occurrences = 1)` (L518-546).

use core::any::type_name;

use fraktor_actor_kernel::kernel::actor::logging::Error;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::fraktorspec::FraktorSpec;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::panic;
struct Thrown;

struct Other;

// Fails with a value that is neither `&str` nor `String`, whose name the
// catcher cannot recover.
struct ThrowingActor;

impl Actor for ThrowingActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    panic::panic_any(Thrown);
  }
}

fn failures_matching(system_name: &str, filter: &EventFilter) {
  let mut spec = FraktorSpec::new(system_name);
  let actor = spec.system_mut().actor_of(Props::new(|| ThrowingActor));
  let sender = spec.test_actor();
  spec.intercept(filter, |_| actor.tell("fail", sender.clone()));
  spec.terminate();
}

#[test]
fn of_matches_the_type_of_the_value_an_actor_threw() {
  failures_matching("EventFilterOfMatches", &EventFilter::of::<Thrown>().with_occurrences(1));
}

#[test]
fn of_does_not_match_a_value_of_another_type() {
  failures_matching("EventFilterOfOtherType", &EventFilter::of::<Other>().with_occurrences(0));
}

// The name of the type does not reach the event, so a filter by name cannot
// count the failure; this is why `of` compares the type.
#[test]
fn typed_by_the_name_of_the_thrown_type_does_not_match() {
  failures_matching("EventFilterTypedByName", &EventFilter::typed(type_name::<Thrown>()).with_occurrences(0));
}

#[test]
fn of_does_not_match_an_error_without_a_cause_value() {
  let event =
    Error::with_cause_name(type_name::<Thrown>(), "pekko://EventFilterOf/user/test".to_string(), 3, "failure");
  assert!(!EventFilter::of::<Thrown>().apply(&event));
}

#[test]
fn of_names_the_type_in_its_debug_output() {
  let text = format!("{:?}", EventFilter::of::<Thrown>());
  assert!(text.contains(type_name::<Thrown>()), "{text}");
}
