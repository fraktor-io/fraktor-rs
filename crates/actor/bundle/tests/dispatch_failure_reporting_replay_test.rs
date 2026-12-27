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

//! Replays `dispatch_failure_reporting_contract.qnt` on real execution contexts.

// #1386: replays `../kernel/specs/interface/dispatch_failure_reporting_contract.qnt` traces (written by
// scripts/quint_fixtures/dispatch_failure_reporting.py) against the real
// `DispatchFailureReporting`. Each context of the spec is a thread of its
// own. `report` starts a report on a context that is not inside its
// subscriber, and asks the subscriber to report again on a context that is;
// `finish` lets the subscriber return and `unwind` makes it panic. Each state
// of the trace is what had happened by then, so each is a prefix of what the
// replay records.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::collections::HashMap;
use std::panic::{self, AssertUnwindSafe};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{Error, LogEvent};
use fraktor_actor_kernel::kernel::dispatch::DispatchFailureReporting;
use fraktor_actor_kernel::kernel::event::{EventClass, EventStream};
use fraktor_actor_kernel::kernel::message::Message;
use serde::Deserialize;

const ACK_LIMIT: Duration = Duration::from_secs(10);
const OUTER: &str = "outer";
const NESTED: &str = "nested";

type Log = Arc<Mutex<Vec<String>>>;
type Inbox = Arc<Mutex<Receiver<Command>>>;

#[derive(Deserialize)]
struct State {
  action: String,
  log: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  #[serde(default)]
  nested_report_goes_to_standard_out_test: Vec<State>,
  #[serde(default)]
  panic_releases_the_guard_test: Vec<State>,
  #[serde(default)]
  concurrent_reports_keep_their_own_guard_test: Vec<State>,
}

impl Traces {
  fn runs(self) -> Vec<(&'static str, Vec<State>)> {
    [
      ("nestedReportGoesToStandardOutTest", self.nested_report_goes_to_standard_out_test),
      ("panicReleasesTheGuardTest", self.panic_releases_the_guard_test),
      ("concurrentReportsKeepTheirOwnGuardTest", self.concurrent_reports_keep_their_own_guard_test),
    ]
    .into_iter()
    .filter(|(_, states)| !states.is_empty())
    .collect()
  }
}

fn traces(fixture: &str) -> Traces {
  itf::from_str::<Traces>(fixture).expect("decode the dispatch failure reporting traces")
}

enum Command {
  Start,
  Nest,
  Return,
  Panic,
}

struct UnwindRequested;

/// The commands of one context, read by its thread: by the thread's loop
/// while no report of it is open, and by the subscriber inside one.
#[derive(Clone, Default)]
struct Mailboxes(Arc<Mutex<HashMap<String, Inbox>>>);

impl Mailboxes {
  fn of(&self, context: &str) -> Inbox {
    Arc::clone(self.0.lock().unwrap().get(context).expect("the context has a mailbox"))
  }

  fn next(&self, context: &str) -> Option<Command> {
    self.of(context).lock().unwrap().recv().ok()
  }
}

struct Replay {
  _system: ActorSystem,
  stream: EventStream,
  log: Log,
  acks: Receiver<()>,
  commands: HashMap<String, Sender<Command>>,
  inside: HashMap<String, bool>,
  threads: Vec<JoinHandle<()>>,
}

fn record(log: &Log, entry: String) {
  log.lock().unwrap().push(entry);
}

fn context() -> String {
  thread::current().name().expect("each context is a named thread").to_string()
}

impl Replay {
  fn new() -> Self {
    let mut system = ActorSystem::new("DispatchFailureReportingReplay", Arc::new(ChannelBoundary::new()));
    let stream = EventStream::new(system.downgrade(), false);
    let log = Log::default();
    let mailboxes = Mailboxes::default();
    let (ack, acks) = mpsc::channel::<()>();
    let subscriber = {
      let (log, mailboxes, stream, ack) = (log.clone(), mailboxes.clone(), stream.clone(), Mutex::new(ack.clone()));
      let nested_deliveries = Arc::new(Mutex::new(0_usize));
      system.function_ref("subscriber", move |_, message: Message| {
        let me = context();
        record(&log, format!("publish:{me}"));
        if message.downcast_ref::<Error>().is_some_and(|error| error.message() == Some(NESTED)) {
          *nested_deliveries.lock().unwrap() += 1;
          return;
        }
        ack.lock().unwrap().send(()).expect("the replay waits");
        loop {
          match mailboxes.next(&me) {
            | Some(Command::Nest) => {
              let before = *nested_deliveries.lock().unwrap();
              DispatchFailureReporting::report(&stream, error(NESTED));
              if *nested_deliveries.lock().unwrap() == before {
                record(&log, format!("stdout:{me}"));
              }
              ack.lock().unwrap().send(()).expect("the replay waits");
            },
            | Some(Command::Return) | None => return,
            | Some(Command::Panic) => panic::panic_any(UnwindRequested),
            | Some(Command::Start) => panic!("{me} starts a report inside its own"),
          }
        }
      })
    };
    assert!(stream.subscribe(Some(subscriber), EventClass::of::<Error>()), "the subscription is new");
    let mut commands = HashMap::new();
    let mut threads = Vec::new();
    for name in ["A", "B"] {
      let (sender, receiver) = mpsc::channel();
      mailboxes.0.lock().unwrap().insert(name.to_string(), Arc::new(Mutex::new(receiver)));
      commands.insert(name.to_string(), sender);
      let (log, mailboxes, stream, ack) = (log.clone(), mailboxes.clone(), stream.clone(), ack.clone());
      threads.push(
        thread::Builder::new()
          .name(name.to_string())
          .spawn(move || {
            while let Some(Command::Start) = mailboxes.next(name) {
              let delivered = log.lock().unwrap().len();
              let outcome =
                panic::catch_unwind(AssertUnwindSafe(|| DispatchFailureReporting::report(&stream, error(OUTER))));
              let entered = log.lock().unwrap()[delivered..].contains(&format!("publish:{name}"));
              match (outcome, entered) {
                | (Ok(()), true) => record(&log, format!("end:{name}")),
                | (Ok(()), false) => record(&log, format!("stdout:{name}")),
                | (Err(payload), _) if payload.is::<UnwindRequested>() => record(&log, format!("unwind:{name}")),
                | (Err(payload), _) => panic::resume_unwind(payload),
              }
              ack.send(()).expect("the replay waits");
            }
          })
          .expect("the context's thread starts"),
      );
    }
    Self { _system: system, stream, log, acks, commands, inside: HashMap::new(), threads }
  }

  fn send(&self, context: &str, command: Command) {
    self.commands[context].send(command).expect("the context's thread runs");
    self
      .acks
      .recv_timeout(TestTimeFactor::from_env().dilated(ACK_LIMIT))
      .unwrap_or_else(|_| panic!("{context} did not finish its step"));
  }

  fn take(&mut self, action: &str) {
    let (name, context) = action.split_once("(\"").expect("an action names its context");
    let context = context.trim_end_matches("\")");
    let inside = self.inside.get(context).copied().unwrap_or(false);
    match (name, inside) {
      | ("report", false) => {
        self.send(context, Command::Start);
        let entered = self.log.lock().unwrap().last() == Some(&format!("publish:{context}"));
        self.inside.insert(context.to_string(), entered);
      },
      | ("report", true) => self.send(context, Command::Nest),
      | ("finish", true) => {
        self.send(context, Command::Return);
        self.inside.insert(context.to_string(), false);
      },
      | ("unwind", true) => {
        self.send(context, Command::Panic);
        self.inside.insert(context.to_string(), false);
      },
      | (_, false) => {},
      | _ => panic!("the spec has no action {action}"),
    }
  }

  fn finish(self) -> Vec<String> {
    let seen = self.log.lock().unwrap().clone();
    for (context, inside) in &self.inside {
      if *inside {
        self.commands[context].send(Command::Return).expect("the context's thread runs");
      }
    }
    drop(self.commands);
    for thread in self.threads {
      thread.join().expect("the context's thread ends without a panic");
    }
    drop(self.stream);
    seen
  }
}

fn error(message: &str) -> Error {
  Error::new(String::from("replay"), 0, message)
}

/// Takes the run's actions on the real reporter and returns what was seen.
fn observe(states: &[State]) -> Vec<String> {
  let mut replay = Replay::new();
  for state in states.iter().filter(|state| state.action != "init") {
    replay.take(&state.action);
  }
  replay.finish()
}

/// The first entry where what was seen leaves a run: the action of the state
/// it leaves, the entry's position, and the entry the state expects and the
/// one seen there (`None` past the end).
#[derive(Debug, PartialEq)]
struct Mismatch {
  action: String,
  position: usize,
  expected: Option<String>,
  seen: Option<String>,
}

impl Mismatch {
  /// The first position below `upto` where `state` and `seen` differ.
  fn find(state: &State, seen: &[String], upto: usize) -> Option<Self> {
    (0..upto).find(|&position| state.log.get(position) != seen.get(position)).map(|position| Self {
      action: state.action.clone(),
      position,
      expected: state.log.get(position).cloned(),
      seen: seen.get(position).cloned(),
    })
  }

  fn new(action: &str, position: usize, expected: &str, seen: &str) -> Self {
    Self { action: action.to_string(), position, expected: Some(expected.to_string()), seen: Some(seen.to_string()) }
  }
}

/// Where what was seen first differs from the run's states, or `None`. Each
/// state is what had happened by then, so each is a prefix of `seen`, and the
/// last is all of it.
fn difference(seen: &[String], states: &[State]) -> Option<Mismatch> {
  if let Some(mismatch) = states.iter().find_map(|state| Mismatch::find(state, seen, state.log.len())) {
    return Some(mismatch);
  }
  let last = states.last().expect("the run has states");
  Mismatch::find(last, seen, last.log.len().max(seen.len()))
}

#[test]
fn dispatch_failure_reporting_replays_every_run_of_the_spec() {
  for (run, states) in traces(include_str!("dispatch_failure_reporting_traces.json")).runs() {
    let seen = observe(&states);
    if let Some(mismatch) = difference(&seen, &states) {
      panic!("{run}: {mismatch:?}, the reporter recorded {seen:?}");
    }
  }
}

// Negative controls: each mutant, written by
// scripts/quint_fixtures/dispatch_failure_reporting.py, breaks the guard as
// the original's comments name it (a flag shared by every thread, and a mark
// a panicking subscriber leaves behind), and the real reporter does not take
// its run.
#[test]
fn dispatch_failure_reporting_rejects_each_mutant() {
  for (variant, fixture, rejected) in [
    (
      "shared_flag",
      include_str!("dispatch_failure_reporting_shared_flag_traces.json"),
      Mismatch::new("report(\"B\")", 1, "stdout:B", "publish:B"),
    ),
    (
      "unwind_keeps_the_mark",
      include_str!("dispatch_failure_reporting_unwind_keeps_the_mark_traces.json"),
      Mismatch::new("report(\"A\")", 2, "stdout:A", "publish:A"),
    ),
  ] {
    for (run, states) in traces(fixture).runs() {
      assert_eq!(difference(&observe(&states), &states).as_ref(), Some(&rejected), "{variant} {run}");
    }
  }
}
