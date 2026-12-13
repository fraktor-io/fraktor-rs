// SPDX-License-Identifier: Apache-2.0

// The bundle defines the execution host the binary links, and nothing else
// here names it.
extern crate fraktor_actor as _;

use fraktor_actor_kernel::kernel::actor::logging::{Debug, Error, Info, LogEvent, LogLevel, Mdc, Warning};

#[derive(Default)]
struct ExternalEvent(Mdc);

impl LogEvent for ExternalEvent {
  fn level(&self) -> LogLevel {
    LogLevel::Info
  }

  fn log_source(&self) -> &str {
    "external"
  }

  fn log_class(&self) -> i32 {
    17
  }

  fn message(&self) -> Option<&str> {
    Some("external event")
  }

  fn mdc(&self) -> &Mdc {
    &self.0
  }

  fn cause_name(&self) -> Option<&str> {
    None
  }
}

#[test]
fn legacy_implementation_gets_the_default_actor_log_class() {
  let event = ExternalEvent::default();
  let event: &dyn LogEvent = &event;
  assert_eq!(event.log_class(), 17);
  assert_eq!(event.actor_log_class(), None);
}

fn read_numeric_class(event: &dyn LogEvent) -> i32 {
  let class: i32 = event.log_class();
  class
}

#[test]
fn a_reader_can_still_assign_log_class_to_an_i32() {
  let event = Info::new("external".to_owned(), 17, "message");
  assert_eq!(read_numeric_class(&event), 17);
}

#[test]
fn legacy_constructors_infer_i32_as_the_into_target() {
  let source = String::from("external");
  let debug = Debug::new(source.clone(), 17_u16.into(), "debug");
  let info = Info::new(source.clone(), 17_u16.into(), "info");
  let warning = Warning::new(source.clone(), 17_u16.into(), "warning");
  let warning_with_cause = Warning::with_cause("cause", source.clone(), 17_u16.into(), "warning", Mdc::new());
  let error = Error::new(source.clone(), 17_u16.into(), "error");
  let error_with_cause = Error::with_cause("cause", source.clone(), 17_u16.into(), "error");
  let error_with_cause_name = Error::with_cause_name("cause", source, 17_u16.into(), "error");
  let events: [&dyn LogEvent; 7] =
    [&debug, &info, &warning, &warning_with_cause, &error, &error_with_cause, &error_with_cause_name];

  for event in events {
    assert_eq!(read_numeric_class(event), 17);
    assert_eq!(event.actor_log_class(), None);
  }
}
