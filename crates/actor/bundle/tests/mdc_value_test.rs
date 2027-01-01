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

// Mirrors the value type of `org.apache.pekko.event.Logging.MDC`
// (`Logging.scala:1176`, Pekko v2.0.0), which is `Map[String, Any]` (#701).
// The cases call the library the way a crate outside it does: they build a
// context with `MdcValue`, hand it to the public entries that take an `Mdc`,
// implement `LogEvent` themselves, and read the values back after an ordinary
// delivery on the event stream.

use std::{any, collections::BTreeMap};

use fraktor_actor_kernel::kernel::actor::logging::{
  empty_mdc, LogClass, LogEvent, LogLevel, LogPublisher, Mdc, MdcValue, Warning,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_testkit::fraktorspec::FraktorSpec;

#[derive(Debug, PartialEq)]
struct RequestId(u64);

struct Opaque;

#[test]
fn the_integer_one_the_string_one_and_a_user_type_reach_a_subscriber() {
  let mut spec = FraktorSpec::new("MdcValueDelivery");
  let stream = spec.system().event_stream();
  assert!(stream.subscribe(Some(spec.test_actor()), EventClass::of::<Warning>()));
  let mut log = LogPublisher::new(&stream, "MdcValueDelivery", LogClass::new(0));
  let mut mdc = Mdc::new();
  mdc.insert(String::from("number"), MdcValue::from(1_i32));
  mdc.insert(String::from("text"), MdcValue::from("1"));
  mdc.insert(String::from("request"), MdcValue::new(RequestId(7)));
  log.set_mdc(Some(&mdc));
  mdc.insert(String::from("late"), MdcValue::from(true));
  log.log::<&str>(LogLevel::Warning, "typed", &[]);

  let warning = spec.expect_msg_type::<Warning>();
  let received = warning.mdc();
  assert_eq!(received["number"].downcast_ref::<i32>(), Some(&1));
  assert_eq!(received["number"].downcast_ref::<String>(), None);
  assert_eq!(received["text"].downcast_ref::<String>().map(String::as_str), Some("1"));
  assert_eq!(received["text"].downcast_ref::<i32>(), None);
  assert_ne!(received["number"], received["text"]);
  assert_eq!(received["request"].downcast_ref::<RequestId>(), Some(&RequestId(7)));
  assert!(!received.contains_key("late"), "a later change of the caller's map must not reach the event");
  assert_eq!(warning.clone().mdc(), received);
  spec.terminate();
}

#[test]
fn the_public_entries_that_take_an_mdc_accept_a_typed_context() {
  let typed = Mdc::from([(String::from("k"), MdcValue::from("v"))]);
  let warning = Warning::with_cause("cause", String::from("src"), 0, "text", typed.clone());
  assert_eq!(warning.mdc(), &typed);

  let explicit: BTreeMap<String, MdcValue> = empty_mdc();
  assert!(explicit.is_empty());

  let spec = FraktorSpec::new("MdcValueEntries");
  let mut log = LogPublisher::new(&spec.system().event_stream(), "src", LogClass::new(0));
  log.set_mdc(Some(&typed));
  log.set_mdc(None);
  log.clear_mdc();
}

struct AuditEvent {
  mdc: Mdc,
}

impl LogEvent for AuditEvent {
  fn level(&self) -> LogLevel {
    LogLevel::Info
  }

  fn log_source(&self) -> &str {
    "audit"
  }

  fn log_class(&self) -> i32 {
    0
  }

  fn message(&self) -> Option<&str> {
    Some("audit")
  }

  fn mdc(&self) -> &Mdc {
    &self.mdc
  }

  fn cause_name(&self) -> Option<&str> {
    None
  }
}

#[test]
fn a_log_event_implemented_outside_the_library_carries_a_typed_context() {
  let event = AuditEvent { mdc: Mdc::from([(String::from("user"), MdcValue::from("alice"))]) };
  let as_event: &dyn LogEvent = &event;
  assert_eq!(as_event.mdc()["user"].downcast_ref::<String>().map(String::as_str), Some("alice"));
}

#[test]
fn values_compared_in_different_ways_are_unequal_in_both_orders() {
  let by_value = MdcValue::new(1_i32);
  let by_identity = MdcValue::opaque(1_i32);
  assert!(by_value != by_identity, "new(1) == opaque(1) must be false");
  assert!(by_identity != by_value, "opaque(1) == new(1) must be false");
  let by_value = MdcValue::new(RequestId(7));
  let by_identity = MdcValue::opaque(RequestId(7));
  assert!(by_value != by_identity && by_identity != by_value);
}

#[test]
fn copies_of_an_opaque_value_are_equal_and_other_opaque_values_are_not() {
  let original = MdcValue::opaque(Opaque);
  let copy = original.clone();
  assert!(original == copy && copy == original);
  let copy2 = copy.clone();
  assert_eq!(copy2, original);
  assert_eq!(copy, original);
  let other = MdcValue::opaque(Opaque);
  assert!(original != other && other != original);
  assert!(format!("{original:?}").contains("Opaque"), "{original:?}");
}

// `String.valueOf` of Pekko's `null`, of a string and of another object (Slf4jLogger.scala:153).
#[test]
fn the_display_of_a_value_is_the_text_that_a_logger_writes() {
  for (value, text) in [
    (MdcValue::new(None::<String>), "null"),
    (MdcValue::new(None::<&'static str>), "null"),
    (MdcValue::new(Some(String::from("say \"hi\""))), "say \"hi\""),
    (MdcValue::new(Some("say \"hi\"")), "say \"hi\""),
    (MdcValue::new("say \"hi\""), "say \"hi\""),
    (MdcValue::from("say \"hi\""), "say \"hi\""),
    (MdcValue::from(""), ""),
    (MdcValue::opaque(String::from("text")), "text"),
    (MdcValue::from(3671_i32), "3671"),
    (MdcValue::from(1.0_f64), "1.0"),
    (MdcValue::from(true), "true"),
    (MdcValue::new(RequestId(7)), "RequestId(7)"),
    (MdcValue::new(Some(3_i32)), "Some(3)"),
    (MdcValue::new(None::<i32>), "None"),
    (MdcValue::opaque(Opaque), any::type_name::<Opaque>()),
  ] {
    assert_eq!(value.to_string(), text, "{value:?}");
  }
}

fn samples() -> Vec<(&'static str, MdcValue)> {
  let opaque_one = MdcValue::opaque(1_i32);
  let opaque_request = MdcValue::opaque(RequestId(7));
  vec![
    ("new(1_i32)", MdcValue::new(1_i32)),
    ("new(1_i32) again", MdcValue::new(1_i32)),
    ("from(1_i32)", MdcValue::from(1_i32)),
    ("opaque(1_i32)", opaque_one.clone()),
    ("opaque(1_i32) copy", opaque_one),
    ("opaque(1_i32) other", MdcValue::opaque(1_i32)),
    ("new(1_i64)", MdcValue::new(1_i64)),
    ("from(\"1\")", MdcValue::from("1")),
    ("from(String)", MdcValue::from(String::from("1"))),
    ("new(RequestId(7))", MdcValue::new(RequestId(7))),
    ("opaque(RequestId(7))", opaque_request.clone()),
    ("opaque(RequestId(7)) copy", opaque_request),
  ]
}

fn equal(left: &MdcValue, right: &MdcValue) -> bool {
  left == right
}

#[test]
fn equality_is_reflexive_symmetric_and_transitive_over_the_samples() {
  let samples = samples();
  for (name, value) in &samples {
    assert!(equal(value, value), "reflexive: {name}");
  }
  for (left_name, left) in &samples {
    for (right_name, right) in &samples {
      assert_eq!(left == right, right == left, "symmetric: {left_name} / {right_name}");
      if left != right {
        continue;
      }
      for (third_name, third) in &samples {
        if right == third {
          assert!(left == third, "transitive: {left_name} = {right_name} = {third_name}");
        }
      }
    }
  }
}
