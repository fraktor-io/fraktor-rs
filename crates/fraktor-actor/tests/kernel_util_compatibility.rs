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

//! The ten modules that #919 had moved under `kernel::util` are back at the
//! kernel's root (owner's approval e37933, #931 S9). Each of their types is
//! imported from `fraktor_actor_kernel::kernel::<module>`. The name `type_name`
//! gives, and so the name a log or a dead letter prints, is the path of the
//! definition: since the kernel became its own crate (#950, #931 S10-3) it
//! starts with `fraktor_actor_kernel::kernel::<module>`, and it has no
//! `::util::` in it. The name a message reports for its payload is the name of
//! the type the user imported.

use core::any::type_name;

/// The path every item of `module` is named under.
fn module_path(module: &str) -> String {
  format!("fraktor_actor_kernel::kernel::{module}::")
}

/// Asserts that `name`, the name of an item of `module`, is under the
/// module's path at the kernel's root and not under `kernel::util`.
fn assert_named_under(name: &str, module: &str) {
  assert!(name.starts_with(&module_path(module)), "{name} is not under kernel::{module}");
  assert!(!name.contains("::util::"), "{name} still names kernel::util");
}

macro_rules! check_module {
  ($parent:ident :: $module:ident, $($item:ident $(<$($arg:ty),+>)?),+ $(,)?) => {
    #[test]
    fn $module() {
      use fraktor_actor_kernel::kernel::$parent::$module as imported;
      let expected = concat!(stringify!($parent), "::", stringify!($module));
      $(
        assert_named_under(type_name::<imported::$item $(<$($arg),+>)?>(), expected);
      )+
    }
  };
  ($module:ident, $($item:ident $(<$($arg:ty),+>)?),+ $(,)?) => {
    #[test]
    fn $module() {
      use fraktor_actor_kernel::kernel::$module as imported;
      $(
        assert_named_under(type_name::<imported::$item $(<$($arg),+>)?>(), stringify!($module));
      )+
    }
  };
}

check_module!(bytes::byte_iterator, ByteIterator, ByteOrder);
check_module!(
  bytes::byte_string,
  ByteString,
  ByteStringBuilder,
  ByteStringInputStream,
  EndOfStreamError,
  IndexOutOfBoundsError,
  MarkNotSupportedError,
);
check_module!(collections::double_linked_list, DoubleLinkedList<u8>, NodeId);
check_module!(collections::frequency_list, FrequencyList<u8>);
check_module!(
  collections::frequency_sketch,
  FrequencySketch<str>,
  FastFrequencySketch<str>,
  FrequencySketchSettings,
  FastFrequencySketchSettings,
  StringHashCode,
  StringHasher,
);
check_module!(collections::immutable_int_map, ImmutableIntMap);
check_module!(collections::message_buffer, MessageBuffer<u8, u16>, MessageBufferMap<u32, u8, u16>);
check_module!(timing::pretty_duration, PrettyDurationInput);
check_module!(collections::recency_list, RecencyList<u8>);
check_module!(collections::segmented_recency_list, SegmentedRecencyList<u8>);

#[test]
fn frequency_sketch_hasher() {
  use fraktor_actor_kernel::kernel::collections::frequency_sketch::FrequencySketchHasher;

  let name = type_name::<dyn FrequencySketchHasher<str>>();
  assert!(name.starts_with("dyn "), "{name} names a trait object");
  assert_named_under(&name["dyn ".len()..], "collections::frequency_sketch");
}

#[test]
fn a_payload_is_reported_under_the_path_it_was_imported_from() {
  use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
  use fraktor_actor_kernel::kernel::message::Message;

  let reported = Message::new(ByteString::empty()).payload_type_name();

  assert_eq!(reported, type_name::<ByteString>(), "a log names the payload as the type the user imported");
  assert_named_under(reported, "bytes::byte_string");
}

#[test]
fn a_dead_letter_names_the_payload_under_the_kernel_path() {
  use core::num::NonZeroU32;

  use fraktor_actor_kernel::kernel::actor::{
    dead_letter::{DeadLetterLogLimit, DeadLetterSettings},
    PoisonPill, Terminated,
  };
  use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
  use fraktor_testkit::event_filter::EventFilter;
  use fraktor_testkit::fraktorspec::FraktorSpec;
  use fraktor_testkit::test_actors::echo_actor_props;

  let mut spec = FraktorSpec::new("KernelPathDeadLetter");
  let limit = DeadLetterLogLimit::Count(NonZeroU32::new(10).expect("10 is not zero"));
  spec.system_mut().start_dead_letter_listener(DeadLetterSettings::new(limit, None));
  let test_actor = spec.test_actor();
  let dead_actor = spec.system_mut().actor_of(echo_actor_props());
  spec.test_kit_mut().watch(&dead_actor);
  dead_actor.tell(PoisonPill, test_actor.clone());
  let terminated: Terminated = spec.expect_msg_type();
  assert_eq!(terminated.target(), &dead_actor);

  let payload = type_name::<ByteString>();
  assert_named_under(payload, "bytes::byte_string");
  let expected =
    format!("Message [{payload}] from {test_actor} to {dead_actor} was not delivered. [1] dead letters encountered");
  let system = spec.system_mut();
  EventFilter::info().start(&expected).with_occurrences(1).intercept(system, || {
    dead_actor.tell(ByteString::empty(), test_actor.clone());
  });
}
