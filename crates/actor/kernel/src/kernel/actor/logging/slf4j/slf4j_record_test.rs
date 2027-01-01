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

use alloc::collections::BTreeMap;
use alloc::string::String;

use fraktor_actor_domain::event::MdcKeys;

use super::Slf4jRecord;
use crate::kernel::actor::logging::slf4j::{Slf4jMdc, Slf4jSystem};
use crate::kernel::actor::logging::ActorLogClass;
use crate::kernel::actor::logging::{Debug, Error, Info, LogEvent, LogMarker, Mdc, MdcValue, Warning};
use crate::kernel::actor::supervision::{ActorError, FailureCause};

const KEYS: [&str; 6] =
  [MdcKeys::SOURCE, MdcKeys::THREAD, MdcKeys::TIMESTAMP, MdcKeys::ACTOR_SYSTEM, MdcKeys::ADDRESS, MdcKeys::UID];

fn mdc(keys: &[&str], value: &str) -> Mdc {
  keys.iter().map(|key| (String::from(*key), MdcValue::from(value))).collect()
}

fn system() -> Slf4jSystem {
  Slf4jSystem { name: "origin".into(), address: "origin".into(), uid: "origin".into() }
}

/// Slf4jLogger.scala:136-153: the marker, then the logger's own names, then the context.
#[test]
fn each_layer_of_the_mdc_replaces_the_one_before_it() {
  let marker = LogMarker::with_properties("marker", mdc(&[&KEYS[..], &["marker-only", "both"]].concat(), "marker"));
  for replaced in KEYS {
    let context = mdc(&[replaced, "both"], "context");
    let system = system();
    let entries = Slf4jMdc {
      marker: Some(&marker),
      log_source: "origin",
      thread_name: Some("origin"),
      timestamp: Some(0),
      system: Some(&system),
      context: &context,
    }
    .entries();

    for key in KEYS {
      let expected = match key {
        | key if key == replaced => "context",
        | MdcKeys::TIMESTAMP => "00:00:00.000UTC",
        | _ => "origin",
      };
      assert_eq!(entries[key], expected, "{key} with {replaced} in the context");
    }
    assert_eq!((entries["marker-only"].as_str(), entries["both"].as_str()), ("marker", "context"));
    assert_eq!(entries.len(), KEYS.len() + 2);
  }
}

#[test]
fn a_fact_that_the_event_does_not_have_leaves_the_property_of_the_marker() {
  let marker = LogMarker::with_properties("marker", mdc(&KEYS, "marker"));
  let entries = Slf4jMdc {
    marker: Some(&marker),
    log_source: "origin",
    thread_name: None,
    timestamp: None,
    system: None,
    context: &Mdc::new(),
  }
  .entries();

  let expected: BTreeMap<String, String> = KEYS
    .into_iter()
    .map(|key| (String::from(key), String::from(if key == MdcKeys::SOURCE { "origin" } else { "marker" })))
    .collect();
  assert_eq!(entries, expected);
}

/// ActorMdc.scala:33-41.
#[test]
fn the_context_of_a_source_has_the_names_of_the_logger() {
  let mut context = Slf4jMdc::of_source("source", "system", String::from("address"));
  let facts = [(MdcKeys::SOURCE, "source"), (MdcKeys::ACTOR_SYSTEM, "system"), (MdcKeys::ADDRESS, "address")];
  let expected = |facts: &[(&str, &str)]| -> Mdc {
    facts.iter().map(|(key, value)| (String::from(*key), MdcValue::from(*value))).collect()
  };
  assert_eq!(context, expected(&facts));

  Slf4jMdc::put_thread(&mut context, String::from("thread"));
  assert_eq!(context, expected(&[&facts[..], &[(MdcKeys::THREAD, "thread")]].concat()));
}

#[test]
fn the_source_is_read_from_the_entries() {
  let entries = Slf4jRecord::new(&Info::new(String::from("source"), 0, "message")).mdc(None);
  assert_eq!(Slf4jMdc::source_of(&entries), Some("source"));
  assert_eq!(Slf4jMdc::source_of(&BTreeMap::new()), None);
}

/// Slf4jLogger.scala:51-54.
#[test]
fn the_logger_is_named_after_the_name_of_the_event_its_class_or_its_source() {
  struct Subject;
  let event = || Info::new(String::from("source"), 0, "message");
  let class = ActorLogClass::of::<Subject>();
  let of_class = event().with_diagnostics(Mdc::new(), Some(class));

  assert_eq!(Slf4jRecord::new(&event()).logger_name(), "source");
  assert_eq!(Slf4jRecord::new(&of_class).logger_name(), class.type_name());
  assert_eq!(Slf4jRecord::new(&of_class.with_logger_name(String::from("named"))).logger_name(), "named");
}

/// A cause that only has the name of Pekko's `Error.NoCause`.
#[derive(Debug)]
struct NoCause;

/// Slf4jLogger.scala:94-128: the message that SLF4J gets, and the throwable.
#[test]
fn each_kind_of_event_has_the_message_and_the_throwable_of_pekko() {
  let source = || String::from("source");
  let boom = FailureCause::from(ActorError::message("boom"));
  let cases: [(&dyn LogEvent, Option<&str>, Option<&str>); 11] = [
    (&Info::new(source(), 0, ""), Some(""), None),
    (&Info::new(source(), 0, "").without_message(), Some("null"), None),
    (&Debug::new(source(), 0, "").without_message(), Some("null"), None),
    (&Error::new(source(), 0, "failed"), Some("failed"), None),
    (&Error::new(source(), 0, "").without_message(), None, None),
    (&Warning::new(source(), 0, "").without_message(), None, None),
    (&Error::with_cause(NoCause, source(), 0, "failed"), Some("failed"), Some("NoCause")),
    (&Error::with_cause_name("Named", source(), 0, "").without_message(), None, Some("Named")),
    (&Warning::with_cause(NoCause, source(), 0, "", Mdc::new()), Some(""), Some("NoCause")),
    (&Error::with_failure_cause(&boom, source(), 0, "").without_message(), Some("boom"), Some(boom.logged_name())),
    (&Warning::with_failure_cause(&boom, source(), 0, "warned"), Some("warned"), Some(boom.logged_name())),
  ];
  for (index, (event, message, cause_name)) in cases.into_iter().enumerate() {
    let record = Slf4jRecord::new(event);
    assert_eq!((record.message(), record.cause_name()), (message, cause_name), "case {index}");
    assert_eq!(record.cause_message(), event.cause_message().filter(|_| cause_name.is_some()), "case {index}");
  }
}
