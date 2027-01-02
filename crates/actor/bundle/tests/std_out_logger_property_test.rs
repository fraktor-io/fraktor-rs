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

// Property-based test of the line `StdOutLogger` prints for a log event
// (#1160). The oracle is written from the format strings of Pekko v2.0.0
// `StdOutLogger` (actor/src/main/scala/org/apache/pekko/event/Logging.scala
// :1005-1117) and `Helpers.timestamp` (util/Helpers.scala:110-114,
// `MM/dd/yyyy HH:mm:ss.SSS` in the system's zone), not from the production
// formatter. A drawn event has no stack trace, so its cause has the
// `NoStackTrace` form; the frames of a real one are taken from the event
// (docs/pekko-differences/304-stdout-logger-cause.yaml). The MDC prints in key order, one of the orders Pekko's `Map` may
// take.
//
// These are not ports of Pekko cases and are not counted in the ledger. The
// inputs come from a fixed-seed SplitMix64, so a failure repeats; every
// failure message names the seed and the case.

use std::{
  any,
  cell::RefCell,
  collections::BTreeMap,
  error, fmt, mem, panic,
  sync::{Arc, Mutex},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    error::ActorKilledError,
    logging::{
      std_out::StdOutLogger, Debug, Error, Info, LogClass, LogEvent, LogLevel, LogMarker, LogPublisher, Mdc, MdcValue,
      Warning,
    },
    setup::ActorSystemSetup,
    supervision::{ActorError, FailureCause, FailureKind, NoStackTrace, SupervisorStrategy},
    Actor, ActorContext, Kill, Props,
  },
  event::EventClass,
  message::Message,
  routing::AskTimeoutError,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    verification::SerializationCheckFailed,
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, SerializationSettings,
    Serializer, SerializerId,
  },
};
use jiff::{tz::TimeZone, Timestamp};

use crate::support::SplitMix64;

const SEEDS: [u64; 4] = [0x1160, 0x5eed_0001, 0xdead_beef, 0x0123_4567_89ab_cdef];
const CASES: usize = 256;

/// Captures each line `println` receives.
#[derive(Default)]
struct Capture {
  lines: RefCell<Vec<String>>,
}

impl StdOutLogger for Capture {
  fn println(&self, line: &str) {
    self.lines.borrow_mut().push(line.to_owned());
  }
}

/// Prints no timestamp: a logger that breaks the timestamp of the line.
#[derive(Default)]
struct NoTimestamp(Capture);

impl StdOutLogger for NoTimestamp {
  fn println(&self, line: &str) {
    self.0.println(line);
  }

  fn timestamp(&self, _event: &dyn LogEvent) -> String {
    String::new()
  }
}

/// Prints a warning as an info: a logger that breaks the level of the line.
#[derive(Default)]
struct WarningAsInfo(Capture);

impl StdOutLogger for WarningAsInfo {
  fn println(&self, line: &str) {
    self.0.println(line);
  }

  fn warning(&self, event: &dyn LogEvent) {
    self.info(event);
  }
}

/// A log event whose every field the generator chooses.
struct Sample {
  level: LogLevel,
  source: String,
  message: Option<String>,
  mdc: Mdc,
  cause_name: Option<String>,
  cause_message: Option<String>,
  timestamp: Option<i64>,
  thread: Option<String>,
  marker: Option<LogMarker>,
}

impl LogEvent for Sample {
  fn level(&self) -> LogLevel {
    self.level
  }

  fn log_source(&self) -> &str {
    &self.source
  }

  fn log_class(&self) -> i32 {
    0
  }

  fn message(&self) -> Option<&str> {
    self.message.as_deref()
  }

  fn mdc(&self) -> &Mdc {
    &self.mdc
  }

  fn cause_name(&self) -> Option<&str> {
    self.cause_name.as_deref()
  }

  fn cause_message(&self) -> Option<&str> {
    self.cause_message.as_deref()
  }

  fn timestamp(&self) -> Option<i64> {
    self.timestamp
  }

  fn thread_name(&self) -> Option<&str> {
    self.thread.as_deref()
  }

  fn marker(&self) -> Option<&LogMarker> {
    self.marker.as_ref()
  }
}

/// What the generator chose, in the terms of Pekko's format: the oracle reads
/// only this.
#[derive(Debug, PartialEq)]
struct Drawn {
  level: LogLevel,
  source: String,
  message: Option<String>,
  mdc: BTreeMap<String, String>,
  cause: Option<(String, Option<String>)>,
  frames: Option<String>,
  timestamp: Option<i64>,
  thread: Option<String>,
  marker: Option<String>,
}

fn pick<'a>(rng: &mut SplitMix64, items: &[&'a str]) -> &'a str {
  items[usize::try_from(rng.below(items.len() as u64)).expect("an index")]
}

fn maybe(rng: &mut SplitMix64, items: &[&str]) -> Option<String> {
  (rng.below(3) != 0).then(|| pick(rng, items).to_owned())
}

/// Draws an MDC with integers, strings and the `null` of an absent string, and
/// the text Scala's string interpolation gives each value (Logging.scala:1092-1097).
/// A string is held in each of the types that a caller holds one in.
fn draw_mdc(rng: &mut SplitMix64) -> (Mdc, BTreeMap<String, String>) {
  const STRINGS: [&str; 6] = ["alice", "", "x y", "[b]", "null", "\"quoted\""];
  let mut mdc = Mdc::new();
  let mut text = BTreeMap::new();
  for _ in 0..rng.below(4) {
    let key = pick(rng, &["requestId", "user", "zone", "a"]).to_owned();
    let string = STRINGS[usize::try_from(rng.below(STRINGS.len() as u64)).expect("an index")];
    let (value, written) = match rng.below(7) {
      | 0 => (MdcValue::from(string), string.to_owned()),
      | 1 => (MdcValue::new(string), string.to_owned()),
      | 2 => (MdcValue::new(Some(string.to_owned())), string.to_owned()),
      | 3 => (MdcValue::new(Some(string)), string.to_owned()),
      | 4 => (MdcValue::new(None::<String>), "null".to_owned()),
      | 5 => (MdcValue::new(None::<&'static str>), "null".to_owned()),
      | _ => {
        let number = i32::try_from(rng.below(2_001)).expect("a small number") - 1_000;
        (MdcValue::from(number), number.to_string())
      },
    };
    mdc.insert(key.clone(), value);
    text.insert(key, written);
  }
  (mdc, text)
}

/// A real event of the kernel, with the fields its constructors take; its
/// timestamp and thread are those of its creation.
fn draw_real(rng: &mut SplitMix64) -> (Box<dyn LogEvent>, Drawn) {
  let level = [LogLevel::Error, LogLevel::Warning, LogLevel::Info, LogLevel::Debug][rng.below(4) as usize];
  let source = pick(rng, &["pekko://sys/user/a", "src", ""]).to_owned();
  let message = pick(rng, &["hello", "", "a {} b"]).to_owned();
  let marker = maybe(rng, &["SECURITY", "audit"]);
  let (mdc, mdc_text) = draw_mdc(rng);
  let cause =
    (level == LogLevel::Error && rng.below(2) == 0).then(|| pick(rng, &["IoError", "Boom", "NoCause"]).to_owned());
  let without_message = rng.below(4) == 0;
  let event: Box<dyn LogEvent> = match level {
    | LogLevel::Error => {
      let mut event = match &cause {
        | Some(name) => Error::with_cause_name(name, source.clone(), 0, &message),
        | None => Error::new(source.clone(), 0, &message),
      }
      .with_diagnostics(mdc, None);
      if let Some(name) = &marker {
        event = event.with_marker(LogMarker::new(name));
      }
      Box::new(if without_message { event.without_message() } else { event })
    },
    | LogLevel::Warning => {
      let mut event = Warning::new(source.clone(), 0, &message).with_diagnostics(mdc, None);
      if let Some(name) = &marker {
        event = event.with_marker(LogMarker::new(name));
      }
      Box::new(if without_message { event.without_message() } else { event })
    },
    | LogLevel::Info => {
      let mut event = Info::new(source.clone(), 0, &message).with_diagnostics(mdc, None);
      if let Some(name) = &marker {
        event = event.with_marker(LogMarker::new(name));
      }
      Box::new(if without_message { event.without_message() } else { event })
    },
    | _ => {
      let mut event = Debug::new(source.clone(), 0, &message).with_diagnostics(mdc, None);
      if let Some(name) = &marker {
        event = event.with_marker(LogMarker::new(name));
      }
      Box::new(if without_message { event.without_message() } else { event })
    },
  };
  let frames = cause.as_ref().map(|_| event.cause_stack_trace().expect("a cause has a stack trace on std").to_string());
  let drawn = Drawn {
    level,
    source,
    message: (!without_message).then_some(message),
    mdc: mdc_text,
    cause: cause.map(|name| (name, None)),
    frames,
    timestamp: event.timestamp(),
    thread: event.thread_name().map(str::to_owned),
    marker,
  };
  (event, drawn)
}

/// An event whose every field, the timestamp and the thread included, is drawn.
fn draw_sample(rng: &mut SplitMix64) -> (Box<dyn LogEvent>, Drawn) {
  let level =
    [LogLevel::Off, LogLevel::Error, LogLevel::Warning, LogLevel::Info, LogLevel::Debug][rng.below(5) as usize];
  let source = pick(rng, &["pekko://sys/user/b", "s", ""]).to_owned();
  let message = maybe(rng, &["text", "", "multi word"]);
  let marker = maybe(rng, &["SECURITY", "m"]);
  let (mdc, mdc_text) = draw_mdc(rng);
  let cause = match rng.below(4) {
    | 0 => None,
    | 1 => Some(("NoCause".to_owned(), None)),
    | 2 => Some((pick(rng, &["Boom", "Fail"]).to_owned(), None)),
    | _ => Some((pick(rng, &["Boom", "Fail"]).to_owned(), Some(pick(rng, &["broken", ""]).to_owned()))),
  };
  // Milliseconds between 1901 and 2099, on both sides of the epoch.
  let span = 6_250_000_000_000_u64;
  let timestamp =
    (rng.below(5) != 0).then(|| i64::try_from(rng.below(span)).expect("a span within i64") - 2_150_000_000_000);
  let thread = maybe(rng, &["main", "worker-1", ""]);
  let sample = Sample {
    level,
    source: source.clone(),
    message: message.clone(),
    mdc,
    cause_name: cause.as_ref().map(|(name, _)| name.clone()),
    cause_message: cause.as_ref().and_then(|(_, message)| message.clone()),
    timestamp,
    thread: thread.clone(),
    marker: marker.as_deref().map(LogMarker::new),
  };
  (Box::new(sample), Drawn { level, source, message, mdc: mdc_text, cause, frames: None, timestamp, thread, marker })
}

/// `Helpers.timestamp`: `MM/dd/yyyy HH:mm:ss.SSS` in the system's zone; no
/// time prints nothing.
fn pekko_timestamp(millis: Option<i64>) -> String {
  millis.map_or_else(String::new, |millis| {
    let instant = Timestamp::from_millisecond(millis).expect("a time jiff represents");
    instant.to_zoned_datetime(TimeZone::system()).strftime("%m/%d/%Y %H:%M:%S.%3f").to_string()
  })
}

/// The line Pekko's `StdOutLogger` prints for `drawn`, or none for `Off`.
fn pekko_line(drawn: &Drawn) -> Option<String> {
  let tag = match drawn.level {
    | LogLevel::Off => return None,
    | LogLevel::Error => "ERROR",
    | LogLevel::Warning => "WARN",
    | LogLevel::Info => "INFO",
    | LogLevel::Debug => "DEBUG",
  };
  let marker = drawn.marker.as_ref().map_or_else(String::new, |name| format!("[{name}]"));
  let mdc: String = drawn.mdc.iter().map(|(key, value)| format!("[{key}:{value}]")).collect();
  let cause = match (&drawn.level, &drawn.cause) {
    | (LogLevel::Error, Some((name, message))) => {
      let cause = message.as_ref().map_or_else(|| name.clone(), |message| format!("{name}: {message}"));
      match &drawn.frames {
        | Some(frames) => format!("\n{cause}\n{frames}"),
        | None => format!(" ({cause})"),
      }
    },
    | _ => String::new(),
  };
  Some(format!(
    "[{tag}] {marker}[{}] [{}] [{}]{mdc} {}{cause}",
    pekko_timestamp(drawn.timestamp),
    drawn.thread.as_deref().unwrap_or_default(),
    drawn.source,
    drawn.message.as_deref().unwrap_or("null"),
  ))
}

/// The first case of `seed` whose printed lines differ from Pekko's, as
/// (case, what was drawn, expected lines, printed lines).
type Departure = (usize, Drawn, Vec<String>, Vec<String>);

fn first_departure<L: StdOutLogger>(seed: u64, logger: &L, lines: impl Fn(&L) -> Vec<String>) -> Option<Departure> {
  let mut rng = SplitMix64::new(seed);
  for case in 0..CASES {
    let (event, drawn) = if rng.below(2) == 0 { draw_real(&mut rng) } else { draw_sample(&mut rng) };
    let before = lines(logger).len();
    logger.print(event.as_ref());
    let expected: Vec<String> = pekko_line(&drawn).into_iter().collect();
    let printed = lines(logger)[before..].to_vec();
    if printed != expected {
      return Some((case, drawn, expected, printed));
    }
  }
  None
}

#[test]
fn std_out_logger_prints_the_line_of_pekko_for_random_events() {
  for seed in SEEDS {
    let logger = Capture::default();
    let departure = first_departure(seed, &logger, |logger| logger.lines.borrow().clone());
    assert_eq!(departure, None, "seed {seed:#x}: (case, drawn, Pekko's line, printed line)");
  }
}

// The values of Slf4jLoggerSpec "Support null values in custom MDC" (Slf4jLoggerSpec.scala:202-214) and
// "put custom MDC values when specified" (:179-192), written by `StdOutLogger.formatMDC`
// (Logging.scala:1092-1097): nothing for an empty MDC, `[key:value]` for each entry of another.
#[test]
fn std_out_logger_writes_a_null_mdc_value_as_null_and_a_string_as_its_text() {
  let number = || ("ticketNumber", MdcValue::from(3671_i32));
  let description = |value| ("ticketDesc", value);
  for (entries, expected) in [
    (vec![], ""),
    (vec![description(MdcValue::new(None::<String>))], "[ticketDesc:null]"),
    (vec![number(), description(MdcValue::new(None::<String>))], "[ticketDesc:null][ticketNumber:3671]"),
    (vec![number(), description(MdcValue::new(None::<&'static str>))], "[ticketDesc:null][ticketNumber:3671]"),
    (vec![description(MdcValue::new(Some("Custom MDC Values".to_owned())))], "[ticketDesc:Custom MDC Values]"),
    (vec![description(MdcValue::new(Some("Custom MDC Values")))], "[ticketDesc:Custom MDC Values]"),
    (vec![description(MdcValue::new("Custom MDC Values"))], "[ticketDesc:Custom MDC Values]"),
    (vec![description(MdcValue::from("Custom MDC Values"))], "[ticketDesc:Custom MDC Values]"),
  ] {
    let mdc: Mdc = entries.into_iter().map(|(key, value)| (key.to_owned(), value)).collect();
    let logger = Capture::default();
    logger.print(&Info::new("src".to_owned(), 0, "message").with_diagnostics(mdc, None));
    let lines = logger.lines.borrow();
    assert!(lines[0].ends_with(&format!(" [src]{expected} message")), "expected `{expected}` in `{}`", lines[0]);
  }
}

#[test]
fn std_out_logger_level_methods_print_their_own_tag_and_timestamp_follows_the_zone() {
  for seed in SEEDS {
    let mut rng = SplitMix64::new(seed);
    for case in 0..CASES {
      let (event, mut drawn) = draw_sample(&mut rng);
      let logger = Capture::default();
      let millis = drawn.timestamp;
      assert_eq!(logger.timestamp(event.as_ref()), pekko_timestamp(millis), "seed {seed:#x} case {case}: timestamp");
      for level in [LogLevel::Error, LogLevel::Warning, LogLevel::Info, LogLevel::Debug] {
        match level {
          | LogLevel::Error => logger.error(event.as_ref()),
          | LogLevel::Warning => logger.warning(event.as_ref()),
          | LogLevel::Info => logger.info(event.as_ref()),
          | _ => logger.debug(event.as_ref()),
        }
        drawn.level = level;
        let printed = logger.lines.borrow_mut().pop();
        assert_eq!(printed, pekko_line(&drawn), "seed {seed:#x} case {case}: {level:?}");
      }
    }
  }
}

// Negative control: a logger that drops the timestamp, and one that prints a
// warning as an info, depart from Pekko's line at the first case they change,
// by exactly the part they break.
#[test]
fn std_out_logger_property_rejects_each_broken_logger() {
  let seed = SEEDS[0];
  let no_timestamp = NoTimestamp::default();
  let (case, drawn, expected, printed) = first_departure(seed, &no_timestamp, |logger| logger.0.lines.borrow().clone())
    .expect("the property rejects a logger that drops the timestamp");
  let stamp = pekko_timestamp(drawn.timestamp);
  assert!(!stamp.is_empty(), "case {case}: the first departure is an event with a timestamp");
  assert_eq!(
    printed,
    expected.iter().map(|line| line.replacen(&format!("[{stamp}]"), "[]", 1)).collect::<Vec<_>>(),
    "case {case}: the broken logger differs only in the timestamp"
  );

  let warning_as_info = WarningAsInfo::default();
  let (case, drawn, expected, printed) =
    first_departure(seed, &warning_as_info, |logger| logger.0.lines.borrow().clone())
      .expect("the property rejects a logger that prints a warning as an info");
  assert_eq!(drawn.level, LogLevel::Warning, "case {case}: the first departure is a warning");
  assert_eq!(
    printed,
    vec![expected[0].replacen("[WARN] ", "[INFO] ", 1)],
    "case {case}: the broken logger differs only in the tag"
  );
}

#[inline(never)]
fn raise_a_cause(name: &str) -> Error {
  Error::with_cause_name(name, "source".to_owned(), 0, "message")
}

// `Logging.stackTraceFor` (Logging.scala:1165-1174): a line break, the class
// of the cause, then its frames.
#[test]
fn std_out_logger_prints_the_stack_trace_of_an_error_cause() {
  let logger = Capture::default();
  logger.print(&raise_a_cause("Boom"));
  let printed = logger.lines.borrow().concat();
  let lines: Vec<&str> = printed.lines().collect();
  assert!(lines[0].starts_with("[ERROR] ") && lines[0].ends_with(" message"), "{printed}");
  assert_eq!(lines.get(1), Some(&"Boom"), "{printed}");
  assert!(lines[2..].iter().any(|line| line.contains("raise_a_cause")), "{printed}");
}

// Pekko's `ActorKilledException` (Actor.scala:177), `DeathPactException`
// (Actor.scala:281-284) and `AskTimeoutException` (AskSupport.scala:39) are
// `NoStackTrace`: one line. A type of an application with the same last segment is not.
#[test]
fn std_out_logger_prints_no_stack_trace_for_a_no_stack_trace_cause() {
  for name in ["ActorKilledException", "DeathPactException", "AskTimeoutException", any::type_name::<AskTimeoutError>()]
  {
    let logger = Capture::default();
    logger.print(&raise_a_cause(name));
    let printed = logger.lines.borrow().concat();
    assert!(printed.ends_with(&format!(" message ({name})")), "{printed}");
    assert_eq!(printed.lines().count(), 1, "{printed}");
  }
}

/// An application's own error whose name and `Debug` text are those of a
/// `NoStackTrace` of Pekko.
mod app {
  use std::fmt;

  pub struct AskTimeoutError;

  impl fmt::Debug for AskTimeoutError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
      formatter.write_str("AskTimeoutException: failed")
    }
  }

  impl fmt::Display for AskTimeoutError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
      formatter.write_str("failed")
    }
  }
}

/// Returns the event that `LogPublisher::error` publishes for `cause`.
fn published<C: fmt::Debug + fmt::Display + Send + Sync + 'static>(cause: C) -> Error {
  let mut system = ActorSystem::new("PublishedCause", Arc::new(ChannelBoundary::new()));
  let seen: Arc<Mutex<Vec<Error>>> = Arc::default();
  let sink = Arc::clone(&seen);
  let listener = system.function_ref("errors", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(error) = message.downcast_ref::<Error>() {
      sink.lock().unwrap().push(error.clone());
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<Error>());
  let log = LogPublisher::new(&system.event_stream(), "source", LogClass::new(0));
  log.error::<_, &str>(Arc::new(cause), "message", &[]);
  system.run_until_idle();
  let event = seen.lock().unwrap().pop().expect("the error is published");
  event
}

/// Prints `event`, and returns the text with its `Caused by: ` lines.
fn print_with_causes(event: &Error) -> (String, Vec<String>) {
  let logger = Capture::default();
  logger.print(event);
  let printed = logger.lines.borrow().concat();
  let causes = printed.lines().filter(|line| line.starts_with("Caused by: ")).map(str::to_owned).collect();
  (printed, causes)
}

// `Throwable.printStackTrace` writes the frames of the cause, and then
// `Caused by: <class>: <message>` for each `getCause` below it, the outer one
// first.
#[test]
fn std_out_logger_prints_every_nested_cause_after_the_frames() {
  let root = ActorError::custom("root cause");
  let middle = ActorError::custom(String::from("middle cause")).with_cause(root);
  let cause = FailureCause::from_actor_error(ActorError::custom("outer cause").with_cause(middle));
  let event = Error::with_failure_cause(&cause, "source".to_owned(), 0, "message");

  let (printed, causes) = print_with_causes(&event);

  assert_eq!(causes, ["Caused by: alloc::string::String: middle cause", "Caused by: &str: root cause"], "{printed}");
  let lines: Vec<&str> = printed.lines().collect();
  assert_eq!(lines[1], "&str: outer cause", "{printed}");
  assert!(lines[2..lines.len() - 2].iter().any(|line| line.contains("with_failure_cause")), "{printed}");
  assert!(lines[lines.len() - 2..].iter().all(|line| line.starts_with("Caused by: ")), "{printed}");
}

// `stackTraceFor` writes `getClass.getName: getMessage` alone for a
// `NoStackTrace`, also when it has a cause (Logging.scala:1167).
#[test]
fn std_out_logger_prints_no_nested_cause_for_a_no_stack_trace_cause() {
  let error = ActorError::custom(AskTimeoutError::new("timed out")).with_cause(ActorError::custom("root cause"));
  let cause = FailureCause::from_actor_error(error);

  let (printed, _) = print_with_causes(&Error::with_failure_cause(&cause, "source".to_owned(), 0, "message"));

  assert!(printed.ends_with("AskTimeoutError: timed out)"), "{printed}");
  assert_eq!(printed.lines().count(), 1, "{printed}");
}

/// The hook in which an actor of [`FailingHook`] fails.
#[derive(Clone, Copy, PartialEq)]
enum Hook {
  PreStart,
  PreRestart,
  PostRestart,
  Receive,
}

/// How an actor of [`FailingHook`] fails in its hook.
#[derive(Clone, Copy)]
enum Raise {
  /// Returns an error that has a cause of its own.
  Nested,
  /// Panics with an [`ActorKilledError`], whose type `FailureDescriptions` does not know.
  Killed,
}

/// An actor whose `receive` fails, and whose `hook` fails as `raise` tells.
struct FailingHook {
  hook: Hook,
  raise: Raise,
}

impl FailingHook {
  fn run(&self, hook: Hook) -> Result<(), ActorError> {
    if self.hook != hook {
      return Ok(());
    }
    match self.raise {
      | Raise::Nested => {
        Err(ActorError::custom("hook failed").with_cause(ActorError::custom(String::from("root cause"))))
      },
      | Raise::Killed => panic::panic_any(ActorKilledError::new("killed")),
    }
  }
}

impl Actor for FailingHook {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.run(Hook::PreStart)
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.run(Hook::Receive)?;
    Err(ActorError::custom("receive failed"))
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.run(Hook::PreRestart)
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.run(Hook::PostRestart)
  }
}

/// Returns the first error event named `cause_name` of an actor that fails in
/// `hook` as `raise` tells.
fn event_of_a_failing_hook(hook: Hook, raise: Raise, cause_name: &str) -> Error {
  let mut system = ActorSystem::new("NestedCauses", Arc::new(ChannelBoundary::new()));
  let seen: Arc<Mutex<Vec<Error>>> = Arc::default();
  let sink = Arc::clone(&seen);
  let listener = system.function_ref("errors", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(error) = message.downcast_ref::<Error>() {
      sink.lock().unwrap().push(error.clone());
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<Error>());
  let actor = system.actor_of(Props::new(move || FailingHook { hook, raise }));
  actor.tell("fail", system.dead_letters());
  system.run_until_idle();
  let seen = seen.lock().unwrap();
  let names: Vec<_> = seen.iter().map(LogEvent::cause_name).collect();
  let found = seen.iter().find(|error| error.cause_name() == Some(cause_name));
  found.unwrap_or_else(|| panic!("no {cause_name} in {names:?}")).clone()
}

// The wrappers that Pekko raises around a failure of a hook take it as their
// `getCause` (Actor.scala:198-199, 233-241, 253-258), and it keeps its own.
#[test]
fn std_out_logger_prints_the_failure_that_a_wrapper_was_raised_around() {
  for (hook, wrapper) in [
    (Hook::PreStart, "ActorInitializationException"),
    (Hook::PreRestart, "PreRestartException"),
    (Hook::PostRestart, "PostRestartException"),
  ] {
    let (printed, causes) = print_with_causes(&event_of_a_failing_hook(hook, Raise::Nested, wrapper));
    assert_eq!(
      causes,
      ["Caused by: &str: hook failed", "Caused by: alloc::string::String: root cause"],
      "{wrapper}: {printed}"
    );
  }
}

// A failure of `receive` is logged as it is, so only what is below it is a cause.
#[test]
fn std_out_logger_does_not_print_an_unwrapped_failure_as_its_own_cause() {
  let (printed, causes) = print_with_causes(&event_of_a_failing_hook(Hook::Receive, Raise::Nested, "&str"));
  assert_eq!(causes, ["Caused by: alloc::string::String: root cause"], "{printed}");
}

// `ActorKilledException` is a `NoStackTrace` (Actor.scala:177), and
// `stackTraceFor` tests the class of the cause (Logging.scala:1165-1174). The
// runtime names a panic with an unregistered type only as a boxed `Any`, so the
// value has to tell the class.
#[test]
fn std_out_logger_prints_no_stack_trace_for_a_panic_with_an_unregistered_no_stack_trace_value() {
  let event = event_of_a_failing_hook(Hook::Receive, Raise::Killed, any::type_name::<Box<dyn any::Any + Send>>());
  let (printed, _) = print_with_causes(&event);
  assert!(event.is_cause::<ActorKilledError>());
  assert!(event.cause_stack_trace().is_none(), "{printed}");
  assert_eq!(printed.lines().count(), 1, "{printed}");
}

// The wrappers are no `NoStackTrace`, whatever they were raised around
// (Actor.scala:198-199, 233-241, 247-251).
#[test]
fn std_out_logger_prints_the_stack_trace_of_a_wrapper_around_a_no_stack_trace_value() {
  for (hook, wrapper) in [
    (Hook::PreStart, "ActorInitializationException"),
    (Hook::PreRestart, "PreRestartException"),
    (Hook::PostRestart, "PostRestartException"),
  ] {
    let event = event_of_a_failing_hook(hook, Raise::Killed, wrapper);
    let (printed, _) = print_with_causes(&event);
    assert!(event.is_cause::<ActorKilledError>(), "{wrapper}");
    assert!(event.cause_stack_trace().is_some(), "{wrapper}: {printed}");
  }
}

/// What a child of [`Family`] does with the message that it gets.
#[derive(Clone)]
enum Order {
  Watch(ActorRef),
  FailWith(ActorError),
  /// Panics with the text, or with a value that the runtime does not know.
  PanicWith(Option<String>),
}

/// An actor that leaves the `Terminated` of the actor it watches unhandled.
struct Child;

impl Actor for Child {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<Order>() {
      | Some(Order::Watch(target)) => {
        context.watch(target)?;
        Ok(())
      },
      | Some(Order::FailWith(error)) => Err(error.clone()),
      | Some(Order::PanicWith(Some(text))) => panic::panic_any(text.clone()),
      | Some(Order::PanicWith(None)) => panic::panic_any(7_u8),
      | None => {
        context.unhandled(message);
        Ok(())
      },
    }
  }
}

/// A parent of two [`Child`] actors, whose decider keeps every cause it receives.
struct Family {
  children: Arc<Mutex<Vec<ActorRef>>>,
  causes: Arc<Mutex<Vec<FailureCause>>>,
}

impl Actor for Family {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    for name in ["target", "watcher"] {
      let child = context.actor_of(Props::new(|| Child), name).expect("a child");
      self.children.lock().unwrap().push(child);
    }
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let causes = Arc::clone(&self.causes);
    SupervisorStrategy::one_for_one(10).with_decider(move |child, cause| {
      causes.lock().unwrap().push(cause.clone());
      SupervisorStrategy::default_decider(child, cause)
    })
  }
}

/// Returns the causes that the decider of a [`Family`] receives after `act` on
/// the target, which the watcher watches.
fn causes_of_a_family(act: impl FnOnce(&ActorRef, ActorRef)) -> Vec<FailureCause> {
  let mut system = ActorSystem::new("RuntimeCauses", Arc::new(ChannelBoundary::new()));
  let children: Arc<Mutex<Vec<ActorRef>>> = Arc::default();
  let causes: Arc<Mutex<Vec<FailureCause>>> = Arc::default();
  let (kept_children, kept_causes) = (Arc::clone(&children), Arc::clone(&causes));
  let _family = system
    .actor_of(Props::new(move || Family { children: Arc::clone(&kept_children), causes: Arc::clone(&kept_causes) }));
  system.run_until_idle();
  let (target, watcher) = {
    let children = children.lock().unwrap();
    (children[0].clone(), children[1].clone())
  };
  watcher.tell(Order::Watch(target.clone()), system.dead_letters());
  system.run_until_idle();
  act(&target, system.dead_letters());
  system.run_until_idle();
  let causes = causes.lock().unwrap().clone();
  causes
}

/// Prints an error event that a supervisor makes from `cause`.
fn print_failure_cause(cause: &FailureCause) -> (Error, String) {
  let event = Error::with_failure_cause(cause, "source".to_owned(), 0, "message");
  let (printed, _) = print_with_causes(&event);
  (event, printed)
}

// Every `Throwable` has a class, so an event with a cause always names one: by
// the type that the cause recorded, or else by its message, or else as
// `Throwable`.
#[test]
fn a_failure_cause_always_has_a_name_in_an_event() {
  let mut rng = SplitMix64::new(SEEDS[0]);
  for case in 0..32 {
    let text = maybe(&mut rng, &["NoCause", "Throwable", "boom", ""]);
    let (order, name) = match (rng.below(3), text) {
      | (0, text) => {
        let text = text.unwrap_or_default();
        (Order::FailWith(ActorError::message(&text)), text)
      },
      | (_, Some(text)) => (Order::PanicWith(Some(text.clone())), text),
      | (_, None) => (Order::PanicWith(None), "Throwable".to_owned()),
    };
    let causes = causes_of_a_family(|target, sender| target.tell(order, sender));
    let typed = FailureCause::from_actor_error(ActorError::custom(app::AskTimeoutError));
    for (cause, name) in [(&causes[0], name.as_str()), (&typed, any::type_name::<app::AskTimeoutError>())] {
      assert_eq!(cause.logged_name(), name, "case {case}");
      let (event, printed) = print_failure_cause(cause);
      assert!(event.has_throwable(), "case {case}: {printed}");
      assert_eq!(event.cause_name(), Some(name), "case {case}: {printed}");
    }
  }
}

// `ActorKilledException` (Actor.scala:177) and `DeathPactException`
// (Actor.scala:281-284) are `NoStackTrace`. The runtime names neither by a
// type, and its text is `Kill` or `Monitored actor [...] terminated`.
#[test]
fn std_out_logger_prints_no_stack_trace_for_a_kill_and_a_death_pact_of_the_runtime() {
  let causes = causes_of_a_family(|target, sender| target.tell(Kill, sender));
  let kinds: Vec<_> = causes.iter().map(FailureCause::kind).collect();
  assert_eq!(kinds, [FailureKind::Killed, FailureKind::DeathPact]);
  for cause in &causes {
    let (event, printed) = print_failure_cause(cause);
    assert!(event.cause_stack_trace().is_none(), "{:?}: {printed}", cause.kind());
    assert_eq!(printed.lines().count(), 1, "{:?}: {printed}", cause.kind());
    assert!(printed.ends_with(&format!("{})", cause.message().expect("a message"))), "{printed}");
  }
}

// A failure of `receive` is told apart by its value and not by its text:
// `AskTimeoutException` is a `NoStackTrace` (AskSupport.scala:39), and a text
// that starts with the name of one is not.
#[test]
fn std_out_logger_tells_a_failure_of_the_runtime_by_its_value_and_not_by_its_text() {
  let timeout = ActorError::custom(AskTimeoutError::new("timed out"));
  let text = ActorError::custom("AskTimeoutException: only a text");
  for (error, has_stack_trace) in [(timeout, false), (text, true)] {
    let causes = causes_of_a_family(|target, sender| target.tell(Order::FailWith(error), sender));
    assert_eq!(causes.len(), 1, "{causes:?}");
    assert_eq!(causes[0].kind(), FailureKind::MessageHandling);
    let (event, printed) = print_failure_cause(&causes[0]);
    assert_eq!(event.cause_stack_trace().is_some(), has_stack_trace, "{printed}");
  }
}

// `stackTraceFor` tests the class of the cause (Logging.scala:1165-1174). An
// application's error that only shares the name of a `NoStackTrace` is another
// class, whatever its `Debug` text is.
#[test]
fn std_out_logger_prints_the_stack_trace_of_an_application_error_named_like_a_no_stack_trace() {
  let failure = FailureCause::from_actor_error(ActorError::custom(app::AskTimeoutError));
  for event in [
    raise_a_cause(any::type_name::<app::AskTimeoutError>()),
    Error::with_cause(app::AskTimeoutError, "source".to_owned(), 0, "message"),
    Error::with_failure_cause(&failure, "source".to_owned(), 0, "message"),
    published(app::AskTimeoutError),
    published(ActorError::custom(app::AskTimeoutError)),
  ] {
    let (printed, _) = print_with_causes(&event);
    assert!(event.cause_stack_trace().is_some(), "{printed}");
    assert!(printed.lines().count() > 2, "{printed}");
  }
  for event in [
    Error::with_cause(AskTimeoutError::new("timed out"), "source".to_owned(), 0, "message"),
    published(AskTimeoutError::new("timed out")),
    published(ActorError::custom(AskTimeoutError::new("timed out"))),
  ] {
    assert!(event.cause_stack_trace().is_none(), "{:?}", event.cause_name());
  }
}

impl error::Error for app::AskTimeoutError {}

impl NoStackTrace for app::AskTimeoutError {}

// `stackTraceFor` tests whether the cause mixes in `NoStackTrace`, and a type of an
// application can (Logging.scala:1167, LoggerSpec.scala:331). A hook that returns
// the error and one that panics with it raise the same `Throwable`.
#[test]
fn std_out_logger_prints_no_stack_trace_for_an_application_error_marked_as_a_no_stack_trace() {
  let marked = || ActorError::no_stack_trace(app::AskTimeoutError).with_cause(ActorError::message("below"));
  let custom = || ActorError::custom_no_stack_trace(app::AskTimeoutError);
  let failure = FailureCause::from_actor_error(marked());
  for event in
    [Error::with_failure_cause(&failure, "source".to_owned(), 0, "message"), published(marked()), published(custom())]
  {
    let (printed, _) = print_with_causes(&event);
    assert!(event.cause_is_no_stack_trace() && event.cause_stack_trace().is_none(), "{printed}");
    assert_eq!(printed.lines().count(), 1, "{printed}");
  }
  for error in [marked(), custom()] {
    let causes = causes_of_a_family(|target, sender| target.tell(Order::FailWith(error), sender));
    let (event, printed) = print_failure_cause(&causes[0]);
    assert!(event.cause_is_no_stack_trace(), "{printed}");
    assert_eq!(printed.lines().count(), 1, "{printed}");
  }
  for (warning, is_no_stack_trace) in [
    (Warning::with_failure_cause(&failure, "source".to_owned(), 0, "message"), true),
    (Warning::with_cause(custom(), "source".to_owned(), 0, "message", Default::default()), true),
    (Warning::with_cause(app::AskTimeoutError, "source".to_owned(), 0, "message", Default::default()), false),
    (Warning::new("source".to_owned(), 0, "message"), false),
  ] {
    assert_eq!(warning.cause_is_no_stack_trace(), is_no_stack_trace, "{:?}", warning.cause_name());
  }
}

// The class of a borrowed cause is the class behind the reference, so a borrow
// does not change what `stackTraceFor` decides (Logging.scala:1165-1174).
#[test]
fn std_out_logger_tells_a_borrowed_cause_by_the_type_behind_the_reference() {
  let mut timeout = AskTimeoutError::new("timed out");
  let twice: &&AskTimeoutError = &&timeout;
  for event in [
    Error::with_cause(&timeout, "source".to_owned(), 0, "message"),
    Error::with_cause(twice, "source".to_owned(), 0, "message"),
    Error::with_cause(&mut timeout, "source".to_owned(), 0, "message"),
  ] {
    let (printed, _) = print_with_causes(&event);
    assert!(event.cause_stack_trace().is_none(), "{printed}");
    assert_eq!(printed.lines().count(), 1, "{printed}");
  }
  for event in [
    Error::with_cause(&app::AskTimeoutError, "source".to_owned(), 0, "message"),
    Error::with_cause(&mut app::AskTimeoutError, "source".to_owned(), 0, "message"),
  ] {
    let (printed, _) = print_with_causes(&event);
    assert!(event.cause_stack_trace().is_some(), "{printed}");
  }
}

// `printStackTrace` follows `getCause`, also for a shared `ActorError`.
#[test]
fn std_out_logger_prints_the_nested_causes_of_a_shared_actor_error() {
  let middle = ActorError::custom(String::from("middle cause")).with_cause(ActorError::custom("root cause"));
  let (printed, causes) = print_with_causes(&published(ActorError::custom("outer cause").with_cause(middle)));
  assert_eq!(causes, ["Caused by: alloc::string::String: middle cause", "Caused by: &str: root cause"], "{printed}");
}

struct Unwritable;

struct FailingWriter;

impl Serializer for FailingWriter {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(3709)
  }

  fn class_name(&self) -> &str {
    "example.FailingWriter"
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, _message: &Message) -> Result<Vec<u8>, SerializationError> {
    Err(SerializationError::new(SerializationErrorKind::IllegalArgument, "invalid payload"))
  }

  fn deserialize_binary(
    &self,
    _bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Err(SerializationError::new(SerializationErrorKind::IllegalState, "nothing is written"))
  }
}

// `SerializationCheckFailedException(msg, cause)` has what the serializer threw as its `getCause`
// (`actor/dungeon/Dispatch.scala:34-40,200-204`), which `printStackTrace` writes (#3709).
#[test]
fn std_out_logger_prints_why_a_serializer_failed_the_check_of_a_message() {
  let codec = SerializationSetup::new(|cx| {
    let bound = cx.types().register::<Unwritable>("example.Unwritable");
    vec![SerializerDetails::new("failing", Arc::new(FailingWriter), vec![bound])]
  });
  let setup = ActorSystemSetup::empty()
    .with_setup(SerializationSettings::default().with_serialize_messages(true))
    .with_setup(codec);
  let mut system = ActorSystem::with_setup("FailedCheck", Arc::new(ChannelBoundary::new()), setup);
  let seen: Arc<Mutex<Vec<Error>>> = Arc::default();
  let sink = Arc::clone(&seen);
  let listener = system.function_ref("errors", move |_sender: Option<&ActorRef>, message: Message| {
    sink.lock().unwrap().extend(message.downcast_ref::<Error>().cloned());
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<Error>());
  let receiver = system.actor_of(Props::new(|| Silent));
  receiver.tell(Unwritable, receiver.no_sender());
  system.run_until_idle();

  let events = mem::take(&mut *seen.lock().unwrap());
  let [event] = events.as_slice() else { panic!("one failure is logged, not {}", events.len()) };
  let (printed, causes) = print_with_causes(event);
  let reason = format!("Caused by: {}: invalid payload", any::type_name::<SerializationError>());
  assert_eq!(causes, [reason], "{printed}");
  let cause = event.cause().expect("the event has its cause");
  let failure = (*cause).downcast_ref::<SerializationCheckFailed>().expect("the failure of the check");
  assert!(failure.message().is::<Unwritable>(), "the event still has the message");
  assert_eq!(event.cause_message(), Some(failure.to_string().as_str()), "the text of the failure stays that of Pekko");
}

struct Silent;

impl Actor for Silent {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    panic!("the message does not arrive")
  }
}
