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

//! The names a user sees for types the kernel defines (#950, #931 S10-3).
//!
//! A name is the path of the type's definition, so it starts with the crate
//! that defines the kernel.

use core::any::type_name;
use core::num::NonZeroU32;
use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_system::blocking::TerminationWaitError;
use fraktor_actor_kernel::kernel::actor::{
  dead_letter::{DeadLetterLogLimit, DeadLetterSettings},
  Identify, PoisonPill, Terminated,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actors::echo_actor_props;

/// The path every type the kernel defines is named under.
const KERNEL_PREFIX: &str = "fraktor_actor_kernel::kernel::";

/// The name of the type defined at `path` under the kernel.
fn kernel_name(path: &str) -> String {
  format!("{KERNEL_PREFIX}{path}")
}

#[test]
fn the_termination_wait_error_is_named_after_its_definition_in_the_kernel() {
  let expected = kernel_name("actor::actor_system::blocking::termination_wait_error::TerminationWaitError");

  assert_eq!(type_name::<TerminationWaitError>(), expected);
  assert_eq!(Message::new(TerminationWaitError::WaitTimedOut).payload_type_name(), expected);
}

#[test]
fn kernel_messages_are_named_after_their_definitions() {
  let identify = kernel_name("actor::identify::Identify");
  let timeout = kernel_name("timing::timeout::timeout_value::Timeout");

  assert_eq!(type_name::<Identify>(), identify);
  assert_eq!(Message::new(Identify::new(7_u32)).payload_type_name(), identify);
  assert_eq!(type_name::<Timeout>(), timeout);
  assert_eq!(Message::new(Timeout::new(Duration::from_millis(1))).payload_type_name(), timeout);

  let byte_string = kernel_name("bytes::byte_string::byte_string_value::ByteString");
  assert_eq!(type_name::<fraktor_actor_kernel::kernel::bytes::byte_string::ByteString>(), byte_string);
  assert_eq!(
    Message::new(fraktor_actor_kernel::kernel::bytes::byte_string::ByteString::empty()).payload_type_name(),
    byte_string
  );
}

#[test]
fn a_dead_letter_line_names_a_kernel_payload_after_its_definition() {
  let mut spec = FraktorSpec::new("KernelTypeNameDeadLetter");
  let limit = DeadLetterLogLimit::Count(NonZeroU32::new(10).expect("10 is not zero"));
  spec.system_mut().start_dead_letter_listener(DeadLetterSettings::new(limit, None));
  let test_actor = spec.test_actor();
  let dead_actor = spec.system_mut().actor_of(echo_actor_props());
  spec.test_kit_mut().watch(&dead_actor);
  dead_actor.tell(PoisonPill, test_actor.clone());
  let terminated: Terminated = spec.expect_msg_type();
  assert_eq!(terminated.target(), &dead_actor);

  let payload = kernel_name("timing::timeout::timeout_value::Timeout");
  let expected =
    format!("Message [{payload}] from {test_actor} to {dead_actor} was not delivered. [1] dead letters encountered");
  let system = spec.system_mut();
  EventFilter::info().start(&expected).with_occurrences(1).intercept(system, || {
    dead_actor.tell(Timeout::new(Duration::from_millis(1)), test_actor.clone());
  });
}
