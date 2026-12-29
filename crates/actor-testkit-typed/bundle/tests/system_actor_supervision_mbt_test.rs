// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Checks the default stopping supervision of a typed system actor
//! (`ClassicSupervisingTypedSpec.scala:143-150`).

use std::{
  cell::Cell,
  collections::BTreeMap,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    dead_letter::DeadLetter as ClassicDeadLetter,
    logging::{Error, LogEvent},
    supervision::ActorError,
  },
  event::EventClass,
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal},
  eventstream::DeadLetter,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit};
use serde::Deserialize;

const FAILURE: &str = "system actor failure";
const WORKER: &str = "worker";

struct Command(Cell<&'static str>);

fn worker(
  on_message: impl Fn(&'static str) + Send + Sync + 'static,
  on_signal: impl Fn(&'static str) + Send + Sync + 'static,
) -> Behavior<Command> {
  Behaviors::try_receive_with_signal(
    move |_, message: Command| {
      let text = message.0.into_inner();
      if text == "fail" {
        return Err(ActorError::custom(FAILURE));
      }
      on_message(text);
      Ok(Behaviors::same())
    },
    move |_, signal| {
      match signal {
        | Signal::PostStop => on_signal("post-stop"),
        | Signal::PreRestart => on_signal("pre-restart"),
        | _ => {},
      }
      Ok(Behaviors::same())
    },
  )
}

#[test]
fn system_actor_stops_on_failure() {
  let kit = ActorTestKit::new("SystemActorSupervision");
  let probe = kit.create_test_probe::<&'static str>();
  let dead_letters = kit.create_dead_letter_probe();
  let messages = probe.actor_ref().clone();
  let signals = probe.actor_ref().clone();
  let behavior = worker(move |text| messages.tell(text), move |signal| signals.tell(signal));
  let actor = kit.system().system_actor_of(behavior, WORKER).expect("the system actor starts");
  actor.tell(Command(Cell::new("before")));
  probe.expect_message("before");

  LoggingTestKit::error(FAILURE).expect(kit.system(), || {
    actor.tell(Command(Cell::new("fail")));
    probe.expect_message("post-stop");
    probe.expect_terminated(&actor);
  });

  actor.tell(Command(Cell::new("after")));
  let dead_letter = dead_letters.receive_message();
  assert_eq!(Some(dead_letter.recipient()), actor.classic_ref().as_ref());
  assert_eq!(dead_letter.with_message::<Command, _>(|command| command.0.get()), Some("after"));
  probe.expect_no_message();
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Phase {
  #[default]
  Absent,
  Running,
  Stopped,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observed {
  phase: Phase,
  signals: Vec<String>,
  error_logs: Vec<String>,
  sent: Vec<String>,
  received: Vec<String>,
  dead_letters: Vec<String>,
}

#[derive(Deserialize)]
struct Frame {
  action: String,
  state: Observed,
}

#[derive(Debug)]
struct Diverged {
  step: usize,
  action: String,
  expected: Observed,
  actual: Observed,
}

fn record_events(kit: &ActorTestKit, observed: Arc<Mutex<Observed>>) {
  let classic = kit.system().classic();
  let observer = classic.downgrade().function_ref("supervision-observer", move |_: Option<&ClassicActorRef>, msg| {
    observe_event(&msg, &observed);
  });
  let stream = classic.event_stream();
  assert!(stream.subscribe(Some(observer.clone()), EventClass::of::<Error>()));
  assert!(stream.subscribe(Some(observer), EventClass::of::<ClassicDeadLetter>()));
}

fn observe_event(msg: &Message, observed: &Mutex<Observed>) {
  if let Some(error) = msg.downcast_ref::<Error>() {
    let text = error.message();
    if text.is_some_and(|text| text.contains(FAILURE)) || error.cause_message() == Some(FAILURE) {
      let origin = if text.is_some_and(|text| text.starts_with("Supervisor StopSupervisor saw failure:")) {
        "stop-supervisor"
      } else {
        "system-guardian"
      };
      observed.lock().expect("observations").error_logs.push(origin.to_owned());
    }
  } else if let Some(event) = msg.downcast_ref::<ClassicDeadLetter>() {
    let payload = DeadLetter::from_classic(event.clone()).with_message::<Command, _>(|command| command.0.get());
    if let Some(payload) = payload {
      assert_eq!(event.recipient().path().name(), WORKER);
      observed.lock().expect("observations").dead_letters.push(payload.to_owned());
    }
  }
}

fn send(actor: &ActorRef<Command>, text: &'static str, observed: &Mutex<Observed>) {
  observed.lock().expect("observations").sent.push(text.to_owned());
  actor.tell(Command(Cell::new(text)));
}

fn replay(frames: &[Frame]) -> Result<(), Box<Diverged>> {
  let kit = ActorTestKit::new("SystemActorSupervisionMbt");
  let observed = Arc::new(Mutex::new(Observed::default()));
  record_events(&kit, Arc::clone(&observed));
  let messages = Arc::clone(&observed);
  let signals = Arc::clone(&observed);
  let behavior = worker(
    move |text| messages.lock().expect("observations").received.push(text.to_owned()),
    move |signal| signals.lock().expect("observations").signals.push(signal.to_owned()),
  );
  let mut actor = None;
  for (step, frame) in frames.iter().enumerate() {
    match frame.action.as_str() {
      | "init" => {},
      | "startSystemActor" => {
        let worker = kit.system().system_actor_of(behavior.clone(), WORKER).expect("the system actor starts");
        send(&worker, "before", &observed);
        actor = Some(worker);
      },
      | "failSystemActor(false)" | "failSystemActor(true)" => {
        let worker = actor.as_ref().expect("the system actor started");
        worker.tell(Command(Cell::new("fail")));
        if frame.action == "failSystemActor(true)" {
          send(worker, "queued", &observed);
        }
      },
      | "sendAfterFailure" => send(actor.as_ref().expect("the system actor started"), "after", &observed),
      | other => panic!("unmapped Quint action {other}"),
    }
    kit.system().classic().downgrade().run_until_idle();
    let mut actual = observed.lock().expect("observations").clone();
    if let Some(worker) = &actor {
      let worker = worker.classic_ref().expect("the actor runs in the system");
      actual.phase = if worker.is_terminated() { Phase::Stopped } else { Phase::Running };
    }
    if actual != frame.state {
      return Err(Box::new(Diverged { step, action: frame.action.clone(), expected: frame.state.clone(), actual }));
    }
  }
  Ok(())
}

fn traces(json: &str) -> BTreeMap<String, Vec<Frame>> {
  serde_json::from_str(json).expect("Quint fixture")
}

#[test]
fn system_actor_supervision_replays_quint_traces() {
  let runs = traces(include_str!("system_actor_supervision_traces.json"));
  assert_eq!(runs.len(), 2);
  for (name, frames) in runs {
    replay(&frames).unwrap_or_else(|diverged| panic!("{name}: {diverged:?}"));
  }
}

#[test]
fn system_actor_supervision_rejects_missing_stop_supervision() {
  let mutants = traces(include_str!("system_actor_supervision_no_stop_supervision_traces.json"));
  let positive = traces(include_str!("system_actor_supervision_traces.json"));
  assert_eq!(mutants.len(), positive.len());
  for (name, frames) in mutants {
    let diverged = replay(&frames).expect_err("the runtime stops instead of restarting");
    assert_eq!(diverged.step, 2, "{diverged:?}");
    assert!(diverged.action.starts_with("failSystemActor("), "{diverged:?}");
    assert_eq!(diverged.expected.phase, Phase::Running);
    assert_eq!(diverged.expected.signals, ["pre-restart"]);
    assert_eq!(diverged.expected.error_logs, ["system-guardian"]);
    assert_eq!(diverged.actual, positive[&name][diverged.step].state);
  }
}
