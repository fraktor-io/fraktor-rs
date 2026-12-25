// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! MBT replay of `crates/actor/typed/specs/interface/actor_context_log_real_system_contract.qnt`
//! (#2037) against the real-system typed `ActorContext::log()` and `set_logger_name`.

use std::{
  collections::BTreeMap,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    logging::{Debug, Error, Info, LogEvent, LogLevel as KernelLogLevel, Warning},
    supervision::{ActorError, FailureCause},
  },
  event::EventClass,
  message::Message,
};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal},
  context::ActorContext,
  logging::{LogLevel as TypedLogLevel, TraceLogEvent},
  props::{ActorTags, Props},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, TestException};
use serde::Deserialize;

type PublishedEntry = (u8, String, String, bool, String, bool);

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
  published: Vec<PublishedEntry>,
  alive: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Frame {
  action: String,
  published: Vec<PublishedEntry>,
  alive: bool,
}

#[derive(Clone)]
enum Command {
  SetLoggerName { name: String, ack: ActorRef<String> },
  Log { level: TypedLogLevel, marker: Option<String>, has_cause: bool, ack: ActorRef<String> },
  Stop { ack: ActorRef<String> },
}

fn log_actor() -> Behavior<Command> {
  Behaviors::setup(|_ctx| {
    let stop_ack: Arc<Mutex<Option<ActorRef<String>>>> = Arc::new(Mutex::new(None));
    let on_signal_ack = Arc::clone(&stop_ack);
    Behaviors::receive_with_signal(
      move |ctx: &mut dyn ActorContext<Command>, cmd: Command| match cmd {
        | Command::SetLoggerName { name, ack } => {
          ctx.set_logger_name(&name);
          ack.tell("ok".to_owned());
          Behaviors::same()
        },
        | Command::Log { level, marker, has_cause, ack } => {
          let cause =
            if has_cause { Some(FailureCause::from(ActorError::from(TestException::new("boom")))) } else { None };
          ctx.log().log(level, "mbt-log", cause, marker.as_deref());
          ack.tell("ok".to_owned());
          Behaviors::same()
        },
        | Command::Stop { ack } => {
          *stop_ack.lock().unwrap() = Some(ack);
          Behaviors::stopped()
        },
      },
      move |ctx: &mut dyn ActorContext<Command>, signal: &Signal| {
        if matches!(signal, Signal::PostStop) {
          ctx.log().info("post-stop");
          if let Some(ack) = on_signal_ack.lock().unwrap().take() {
            ack.tell("stopped".to_owned());
          }
        }
        Behaviors::same()
      },
    )
  })
}

fn kernel_level_code(level: KernelLogLevel) -> u8 {
  match level {
    | KernelLogLevel::Off => 0,
    | KernelLogLevel::Error => 1,
    | KernelLogLevel::Warning => 2,
    | KernelLogLevel::Info => 3,
    | KernelLogLevel::Debug => 4,
  }
}

fn parse_kernel_level(name: &str) -> KernelLogLevel {
  match name {
    | "Off" => KernelLogLevel::Off,
    | "Error" => KernelLogLevel::Error,
    | "Warn" => KernelLogLevel::Warning,
    | "Info" => KernelLogLevel::Info,
    | "Debug" => KernelLogLevel::Debug,
    | other => panic!("unknown kernel log level {other}"),
  }
}

fn parse_typed_level(name: &str) -> TypedLogLevel {
  match name {
    | "Error" => TypedLogLevel::Error,
    | "Warn" => TypedLogLevel::Warn,
    | "Info" => TypedLogLevel::Info,
    | "Debug" => TypedLogLevel::Debug,
    | "Trace" => TypedLogLevel::Trace,
    | other => panic!("unknown typed log level {other}"),
  }
}

fn record_event(event: &dyn LogEvent, actor_path: &str, out: &Arc<Mutex<Vec<PublishedEntry>>>) {
  if event.log_source() != actor_path {
    return;
  }
  let logger = match event.logger_name() {
    | Some(name) => name.to_owned(),
    | None => "default".to_owned(),
  };
  let marker = event.marker_name().unwrap_or("").to_owned();
  let has_cause = event.cause_name().is_some();
  let tags = event.mdc().get("pekkoTags").and_then(|v| v.downcast_ref::<String>()).cloned().unwrap_or_default();
  let has_source_thread = event.mdc().contains_key("sourceThread");
  out.lock().unwrap().push((kernel_level_code(event.level()), logger, marker, has_cause, tags, has_source_thread));
}

fn record_trace_event(event: &TraceLogEvent, actor_path: &str, out: &Arc<Mutex<Vec<PublishedEntry>>>) {
  if event.log_source() != actor_path {
    return;
  }
  let logger = match event.logger_name() {
    | Some(name) => name.to_owned(),
    | None => "default".to_owned(),
  };
  let marker = event.marker_name().unwrap_or("").to_owned();
  let has_cause = event.cause_name().is_some();
  let tags = event.mdc().get("pekkoTags").and_then(|v| v.downcast_ref::<String>()).cloned().unwrap_or_default();
  let has_source_thread = event.mdc().contains_key("sourceThread");
  out.lock().unwrap().push((5, logger, marker, has_cause, tags, has_source_thread));
}

struct Harness {
  kit: ActorTestKit,
  actor: ActorRef<Command>,
  subscriber: ClassicActorRef,
  published: Arc<Mutex<Vec<PublishedEntry>>>,
  alive: bool,
}

impl Harness {
  fn new(run_name: &str, tags: Option<ActorTags>) -> Self {
    let kit = ActorTestKit::new(&format!("LogMbt-{run_name}"));
    let published: Arc<Mutex<Vec<PublishedEntry>>> = Arc::new(Mutex::new(Vec::new()));
    let actor = match tags {
      | Some(actor_tags) => kit.spawn_named_with_props(log_actor(), "logged", Props::from(actor_tags)),
      | None => kit.spawn_named(log_actor(), "logged"),
    };
    let actor_path = actor.path().to_string();

    let captured = Arc::clone(&published);
    let weak = kit.system().classic().downgrade();
    let subscriber = weak.function_ref("mbt-log-subscriber", move |_: Option<&ClassicActorRef>, message: Message| {
      if let Some(event) = message.downcast_ref::<Error>() {
        record_event(event, &actor_path, &captured);
      } else if let Some(event) = message.downcast_ref::<Warning>() {
        record_event(event, &actor_path, &captured);
      } else if let Some(event) = message.downcast_ref::<Info>() {
        record_event(event, &actor_path, &captured);
      } else if let Some(event) = message.downcast_ref::<Debug>() {
        record_event(event, &actor_path, &captured);
      } else if let Some(event) = message.downcast_ref::<TraceLogEvent>() {
        record_trace_event(event, &actor_path, &captured);
      }
    });

    let event_stream = kit.system().classic().event_stream();
    for class in [
      EventClass::of::<Error>(),
      EventClass::of::<Warning>(),
      EventClass::of::<Info>(),
      EventClass::of::<Debug>(),
      EventClass::of::<TraceLogEvent>(),
    ] {
      event_stream.subscribe(Some(subscriber.clone()), class);
    }

    Self { kit, actor, subscriber, published, alive: true }
  }

  fn step(&mut self, action: &str) {
    if action == "init" || action.starts_with("configureTags(") {
      return;
    }
    if let Some(rest) = action.strip_prefix("setStreamLevel(").and_then(|s| s.strip_suffix(')')) {
      let level = parse_kernel_level(rest.trim());
      self.kit.system().classic().event_stream().set_log_level(level);
      return;
    }
    if let Some(rest) = action.strip_prefix("setLoggerName(\"").and_then(|s| s.strip_suffix("\")")) {
      let probe = self.kit.create_test_probe::<String>();
      self.actor.tell(Command::SetLoggerName { name: rest.to_owned(), ack: probe.actor_ref().clone() });
      assert_eq!(probe.expect_message("ok".to_owned()), "ok");
      return;
    }
    if let Some(rest) = action.strip_prefix("logEvent(").and_then(|s| s.strip_suffix(')')) {
      let parts: Vec<&str> = rest.split(',').map(str::trim).collect();
      assert_eq!(parts.len(), 3, "unexpected logEvent args: {action}");
      let level = parse_typed_level(parts[0]);
      let marker_raw = parts[1].trim_matches('"');
      let marker = if marker_raw.is_empty() { None } else { Some(marker_raw.to_owned()) };
      let has_cause = parts[2] == "true";
      let probe = self.kit.create_test_probe::<String>();
      self.actor.tell(Command::Log { level, marker, has_cause, ack: probe.actor_ref().clone() });
      assert_eq!(probe.expect_message("ok".to_owned()), "ok");
      return;
    }
    if action == "stopAndLog" {
      let probe = self.kit.create_test_probe::<String>();
      self.actor.tell(Command::Stop { ack: probe.actor_ref().clone() });
      assert_eq!(probe.expect_message("stopped".to_owned()), "stopped");
      self.alive = false;
      return;
    }
    panic!("unknown action: {action}");
  }

  fn observe(&self) -> Snapshot {
    Snapshot { published: self.published.lock().unwrap().clone(), alive: self.alive }
  }

  fn finish(mut self) {
    self.kit.system().classic().event_stream().unsubscribe_all(Some(self.subscriber));
    self.kit.shutdown_test_kit();
  }
}

fn configured_tags(frames: &[Frame]) -> Option<ActorTags> {
  frames.iter().find_map(|frame| {
    let raw = frame.action.strip_prefix("configureTags(\"")?.strip_suffix("\")")?;
    if raw.is_empty() {
      None
    } else {
      Some(ActorTags::new(raw.split(',').map(str::to_owned).collect()))
    }
  })
}

fn replay(json: &str) -> Result<(), (String, usize, String, Snapshot, Snapshot)> {
  let traces: BTreeMap<String, Vec<Frame>> = serde_json::from_str(json).expect("valid trace json");
  for (name, frames) in traces {
    let mut harness = Harness::new(&name, configured_tags(&frames));
    for (index, frame) in frames.iter().enumerate() {
      harness.step(&frame.action);
      let actual = harness.observe();
      let expected = Snapshot { published: frame.published.clone(), alive: frame.alive };
      if actual != expected {
        harness.finish();
        return Err((name, index, frame.action.clone(), expected, actual));
      }
    }
    harness.finish();
  }
  Ok(())
}

#[test]
fn actor_context_log_real_system_replays_the_runs() {
  let json = include_str!("actor_context_log_real_system_traces.json");
  if let Err((run, step, action, expected, actual)) = replay(json) {
    panic!("run {run} diverged at step {step} ({action}): expected {expected:?}, got {actual:?}");
  }
}

#[test]
fn actor_context_log_real_system_rejects_noop_logger() {
  let json = include_str!("actor_context_log_real_system_noop_logger_traces.json");
  let divergence = replay(json).expect_err("noop_logger mutant must diverge from real implementation");
  assert_eq!(divergence.2, "logEvent(Info, \"\", true)");
}

#[test]
fn actor_context_log_real_system_rejects_ignoring_set_logger_name() {
  let json = include_str!("actor_context_log_real_system_ignores_set_logger_name_traces.json");
  let divergence = replay(json).expect_err("ignores_set_logger_name mutant must diverge from real implementation");
  assert_eq!(divergence.2, "logEvent(Info, \"\", false)");
}

#[test]
fn actor_context_log_real_system_rejects_ignoring_stream_level() {
  let json = include_str!("actor_context_log_real_system_ignores_stream_level_traces.json");
  let divergence = replay(json).expect_err("ignores_stream_level mutant must diverge from real implementation");
  assert_eq!(divergence.2, "logEvent(Info, \"\", false)");
}

#[test]
fn actor_context_log_real_system_rejects_dropping_trace() {
  let json = include_str!("actor_context_log_real_system_drops_trace_traces.json");
  let divergence = replay(json).expect_err("drops_trace mutant must diverge from real implementation");
  assert_eq!(divergence.2, "logEvent(Trace, \"M\", true)");
}

#[test]
fn actor_context_log_real_system_rejects_mdc_mutants() {
  let drops_tags = include_str!("actor_context_log_real_system_drops_pekko_tags_traces.json");
  let (run, step, action, expected, actual) =
    replay(drops_tags).expect_err("drops_pekko_tags mutant must diverge from real implementation");
  assert_eq!(run, "mdcTagsAndSourceThreadTest");
  assert_eq!(step, 2);
  assert_eq!(action, "logEvent(Info, \"\", false)");
  assert_eq!(
    expected,
    Snapshot { published: vec![(3, "default".to_owned(), String::new(), false, String::new(), true)], alive: true },
  );
  assert_eq!(
    actual,
    Snapshot {
      published: vec![(3, "default".to_owned(), String::new(), false, "tag1,tag2".to_owned(), true)],
      alive: true,
    },
  );

  let drops_thread = include_str!("actor_context_log_real_system_drops_source_thread_traces.json");
  let (run, step, action, expected, actual) =
    replay(drops_thread).expect_err("drops_source_thread mutant must diverge from real implementation");
  assert_eq!(run, "mdcTagsAndSourceThreadTest");
  assert_eq!(step, 2);
  assert_eq!(action, "logEvent(Info, \"\", false)");
  assert_eq!(
    expected,
    Snapshot {
      published: vec![(3, "default".to_owned(), String::new(), false, "tag1,tag2".to_owned(), false)],
      alive: true,
    },
  );
  assert_eq!(
    actual,
    Snapshot {
      published: vec![(3, "default".to_owned(), String::new(), false, "tag1,tag2".to_owned(), true)],
      alive: true,
    },
  );
}
