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

//! Replays the runs of `crates/actor-typed/kernel/specs/interface/typed_stop_and_mdc_contract.qnt`
//! on real typed actors (#425). Each run spawns one actor of the kind the
//! spec names; the stop callbacks and `PostStop` handlers bump counters, and
//! a subscriber keeps the info and error log events with their MDC. The test
//! kit's system runs on the test thread, so each step delivers until the
//! system is idle. The fixtures come from
//! `scripts/quint_fixtures/typed_stop_and_mdc.py`.

use std::{
  any::Any,
  collections::BTreeMap,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    actor_system::WeakActorSystem,
    logging::{Error, Info},
    setup::ActorSystemSetup,
    supervision::ActorError,
  },
  event::EventClass,
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationSettings, Serializer, SerializerId,
  },
};
use fraktor_actor_typed_kernel::{
  actor_ref::{ActorRef, ActorRefResolver},
  behavior::{
    poison_pill::{PoisonPill, PoisonPillInterceptor},
    Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget, Signal, SupervisorStrategy,
  },
  context::ActorContext,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit, behavior_test_kit::BehaviorTestKit, logging_test_kit::LoggingEvent,
};
use serde::Deserialize;

struct PillCodec(Message);

impl Serializer for PillCodec {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(9001)
  }

  fn class_name(&self) -> &str {
    "replay.PillCodec"
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    assert!(message.is::<PoisonPill>());
    Ok(Vec::new())
  }

  fn deserialize_binary(
    &self,
    _bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(self.0.clone())
  }
}

fn keeping_pills() -> ActorSystemSetup {
  let serialization = SerializationSetup::new(|cx| {
    let pill = cx.types().register::<PoisonPill>("replay.PoisonPill");
    let codec = Arc::new(PillCodec(Message::new(PoisonPill)));
    vec![SerializerDetails::new("pill", codec, vec![pill])]
  });
  let settings = SerializationSettings::default().with_serialize_messages(true).with_no_verification_prefixes(&[]);
  ActorSystemSetup::empty().with_setup(settings).with_setup(serialization)
}

#[derive(Default)]
struct Counters {
  post_stops: AtomicUsize,
  callback_runs: AtomicUsize,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  alive: bool,
  post_stops: usize,
  callback_runs: usize,
  start_mdc: String,
  handled_mdc: String,
  outside_mdc: String,
  failure_mdc: String,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  actor: Observed,
}

#[derive(Debug)]
struct Diverged {
  step: String,
  model: Observed,
  real: Observed,
}

/// Logs `after` once the behavior it wraps has handled a message.
struct LogAfter;

impl BehaviorInterceptor<String> for LogAfter {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<String>,
    message: String,
    target: &ReceiveTarget<'_, String>,
  ) -> Result<PartialReceive<String>, ActorError> {
    let next = target.apply(ctx, message);
    ctx.log().info("after");
    next
  }
}

/// The actor a run spawns, typed by its protocol.
enum Spawned {
  None,
  Text(ActorRef<String>),
  Any(ActorRef<Box<dyn Any + Send>>),
  Pill(ActorRef<PoisonPill>),
  Kit(Box<BehaviorTestKit<String>>),
}

/// The argument of an action, `spawn("mdc")` giving `mdc`.
fn argument(action: &str) -> &str {
  action[action.find('(').expect("an argument list") + 1..action.len() - 1].trim_matches('"')
}

/// The real step a mutant's action stands for.
fn driven(action: &str) -> &str {
  match action {
    | "bugPoisonPillAsMessage" => "tellPoisonPill",
    | "bugCallbackAfterFailedPostStop" => "tellStop",
    | "bugCallbackTwice" => "spawn(\"initiallyStopped\")",
    | "bugMdcReplacesOuterKeys" => "spawn(\"mdc\")",
    | "bugStoppedIgnoresPostStop" => "signalPostStop",
    | "bugMdcNotClearedOnReturn" | "bugInnerMdcWins" => "tellLog",
    | "bugFailureLogKeepsMessageMdc" => "tellBoom",
    | real => real,
  }
}

/// The static MDC of a `with_mdc` named `name`: its `scope` and a key of its own.
fn scope(name: &str) -> BTreeMap<String, String> {
  BTreeMap::from([(String::from("scope"), String::from(name)), (String::from(name), String::from("v"))])
}

struct Replay {
  kit: ActorTestKit,
  keep_pill: bool,
  system: WeakActorSystem,
  counters: Arc<Counters>,
  logs: Arc<Mutex<Vec<LoggingEvent>>>,
  subscriber: ClassicActorRef,
  actor: Spawned,
  booms: usize,
}

impl Replay {
  fn new(keep_pill: bool) -> Self {
    let setup = if keep_pill { keeping_pills() } else { ActorSystemSetup::empty() };
    let kit = ActorTestKit::with_setup("TypedStopAndMdcMbt", setup);
    let system = kit.system().classic().downgrade();
    let logs = Arc::new(Mutex::new(Vec::new()));
    let kept = Arc::clone(&logs);
    let subscriber = system.function_ref("log-keeper", move |_: Option<&ClassicActorRef>, message: Message| {
      let event = match (message.downcast_ref::<Info>(), message.downcast_ref::<Error>()) {
        | (Some(info), _) => LoggingEvent::from_log_event(info),
        | (_, Some(error)) => LoggingEvent::from_log_event(error),
        | _ => return,
      };
      kept.lock().expect("the log list").push(event);
    });
    for class in [EventClass::of::<Info>(), EventClass::of::<Error>()] {
      kit.system().classic().event_stream().subscribe(Some(subscriber.clone()), class);
    }
    Self {
      kit,
      keep_pill,
      system,
      counters: Arc::new(Counters::default()),
      logs,
      subscriber,
      actor: Spawned::None,
      booms: 0,
    }
  }

  fn callback(&self) -> impl Fn() + Send + Sync + 'static {
    let counters = Arc::clone(&self.counters);
    move || {
      counters.callback_runs.fetch_add(1, Ordering::SeqCst);
    }
  }

  /// A receive that answers `stopped(cb)`, whose `PostStop` handler fails when `fails` holds.
  fn stopping(&self, fails: bool) -> Behavior<String> {
    let callback = Arc::new(self.callback());
    let counters = Arc::clone(&self.counters);
    Behaviors::try_receive_with_signal(
      move |_, _: String| {
        let callback = Arc::clone(&callback);
        Ok(Behaviors::stopped_with_post_stop(move || callback()))
      },
      move |_, signal| match signal {
        | Signal::PostStop => {
          counters.post_stops.fetch_add(1, Ordering::SeqCst);
          if fails {
            Err(ActorError::custom("post-stop failed"))
          } else {
            Ok(Behaviors::same())
          }
        },
        | _ => Ok(Behaviors::same()),
      },
    )
  }

  fn mdc() -> Behavior<String> {
    let handler = Behaviors::receive(|ctx, message: String| {
      assert_ne!(message, "boom", "the handler fails");
      ctx.log().info("handled");
      Behaviors::same()
    });
    let started = Behaviors::setup(move |ctx| {
      ctx.log().info("start");
      handler.clone()
    });
    let inner = Behaviors::with_mdc(scope("inner"), |_: &String| BTreeMap::new(), started);
    let per_message = |message: &String| BTreeMap::from([(String::from("msg"), message.clone())]);
    let outer = Behaviors::with_mdc(scope("outer"), per_message, inner);
    let supervised = Behaviors::supervise(outer).on_failure_any(SupervisorStrategy::restart());
    Behaviors::intercept(|| LogAfter, supervised)
  }

  fn spawn(&mut self, kind: &str) {
    self.actor = match kind {
      | "pillTyped" => Spawned::Text(self.kit.spawn(Behaviors::intercept(
        PoisonPillInterceptor::<String>::new,
        Behaviors::receive_message(|_: String| Behaviors::same()),
      ))),
      | "pillAny" => Spawned::Any(self.kit.spawn(Behaviors::intercept(
        PoisonPillInterceptor::<Box<dyn Any + Send>>::new,
        Behaviors::receive_message(|_: Box<dyn Any + Send>| Behaviors::same()),
      ))),
      | "pillSelf" => Spawned::Pill(self.kit.spawn(Behaviors::intercept(
        PoisonPillInterceptor::<PoisonPill>::new,
        Behaviors::receive_message(|_: PoisonPill| Behaviors::same()),
      ))),
      | "stopOk" => Spawned::Text(self.kit.spawn(self.stopping(false))),
      | "stopErr" => Spawned::Text(self.kit.spawn(self.stopping(true))),
      | "initiallyStopped" => Spawned::Text(self.kit.spawn(Behaviors::stopped_with_post_stop(self.callback()))),
      | "kitStopped" => {
        Spawned::Kit(Box::new(BehaviorTestKit::new(Behaviors::stopped_with_post_stop(self.callback()))))
      },
      | "mdc" => Spawned::Text(self.kit.spawn(Self::mdc())),
      | other => panic!("unknown kind {other}"),
    };
  }

  fn text(&self) -> &ActorRef<String> {
    match &self.actor {
      | Spawned::Text(actor) => actor,
      | _ => panic!("the actor takes text"),
    }
  }

  fn tell_poison_pill(&self) {
    match &self.actor {
      | Spawned::Text(actor) if self.keep_pill => {
        let resolver = ActorRefResolver::get(self.kit.system());
        resolver.resolve_actor_ref::<PoisonPill>(&resolver.to_serialization_format(actor)).tell(PoisonPill);
      },
      | Spawned::Text(actor) => actor.unsafe_upcast::<PoisonPill>().tell(PoisonPill),
      | Spawned::Any(actor) => actor.unsafe_upcast::<PoisonPill>().tell(PoisonPill),
      | Spawned::Pill(actor) => actor.tell(PoisonPill),
      | _ => panic!("the actor takes no PoisonPill"),
    }
  }

  fn step(&mut self, action: &str) {
    match driven(action) {
      | "init" => {},
      | spawn if spawn.starts_with("spawn(") => self.spawn(argument(spawn)),
      | "tellPoisonPill" => self.tell_poison_pill(),
      | "tellStop" => self.text().tell(String::from("stop")),
      | "signalPostStop" => match &mut self.actor {
        | Spawned::Kit(kit) => kit.signal(&Signal::PostStop),
        | _ => panic!("the actor is not in a BehaviorTestKit"),
      },
      | "tellLog" => self.text().tell(String::from("log")),
      | "tellBoom" => {
        self.booms += 1;
        self.text().tell(String::from("boom"));
      },
      | other => panic!("unmapped Quint action {other}"),
    }
    self.system.run_until_idle();
  }

  fn alive(&self) -> bool {
    let terminated = |actor: Option<ClassicActorRef>| actor.expect("a local actor").is_terminated();
    match &self.actor {
      | Spawned::None => false,
      | Spawned::Text(actor) => !terminated(actor.classic_ref()),
      | Spawned::Any(actor) => !terminated(actor.classic_ref()),
      | Spawned::Pill(actor) => !terminated(actor.classic_ref()),
      | Spawned::Kit(kit) => kit.is_alive(),
    }
  }

  fn observe(&self) -> Observed {
    let logs = self.logs.lock().expect("the log list");
    let last = |message: &str| logs.iter().rev().find(|event| event.message() == Some(message));
    let carries_msg = |event: Option<&LoggingEvent>| {
      String::from(if event.is_some_and(|event| event.mdc().contains_key("msg")) { "msg" } else { "none" })
    };
    // Every `tellBoom` must leave a failure log; one that is missing reads as
    // `missing`, not as a log without the message MDC.
    let failures: Vec<_> = logs.iter().filter(|event| event.cause_name().is_some()).collect();
    let failure_mdc =
      if failures.len() < self.booms { String::from("missing") } else { carries_msg(failures.last().copied()) };
    let start = last("start").map(|event| match (event.mdc().get("scope"), event.mdc().contains_key("outer")) {
      | (Some(scope), true) if scope == "inner" => "innerWithOuter",
      | (Some(scope), false) if scope == "inner" => "innerOnly",
      | _ => "other",
    });
    Observed {
      alive: self.alive(),
      post_stops: self.counters.post_stops.load(Ordering::SeqCst),
      callback_runs: self.counters.callback_runs.load(Ordering::SeqCst),
      start_mdc: String::from(start.unwrap_or("none")),
      handled_mdc: last("handled")
        .and_then(|event| event.mdc().get("scope").cloned())
        .unwrap_or_else(|| String::from("none")),
      outside_mdc: carries_msg(last("after")),
      failure_mdc,
    }
  }

  fn finish(mut self) {
    self.kit.system().classic().event_stream().unsubscribe_all(Some(self.subscriber));
    self.kit.shutdown_test_kit();
  }
}

fn runs(json: &str) -> Vec<(String, Vec<Row>)> {
  let runs: serde_json::Map<String, serde_json::Value> = serde_json::from_str(json).expect("the Quint fixture decodes");
  runs
    .into_iter()
    .map(|(run, rows)| (run, serde_json::from_value(rows).expect("each row carries the observed fields")))
    .collect()
}

fn pill_retention_cases(rows: &[Row]) -> &'static [bool] {
  if rows.iter().any(|row| driven(&row.action) == "tellPoisonPill") {
    &[false, true]
  } else {
    &[false]
  }
}

fn replay(rows: &[Row], keep_pill: bool) -> Result<(), Box<Diverged>> {
  let mut replay = Replay::new(keep_pill);
  let mut result = Ok(());
  for row in rows {
    replay.step(&row.action);
    let real = replay.observe();
    if real != row.actor {
      result = Err(Box::new(Diverged { step: row.action.clone(), model: row.actor.clone(), real }));
      break;
    }
  }
  replay.finish();
  result
}

#[test]
fn typed_stop_and_mdc_replays_the_selected_runs() {
  let runs = runs(include_str!("typed_stop_and_mdc_traces.json"));
  assert_eq!(runs.len(), 8, "every run of the fixture is replayed");
  for (run, rows) in runs {
    for &keep_pill in pill_retention_cases(&rows) {
      if let Err(diverged) = replay(&rows, keep_pill) {
        panic!("{run}, keep_pill={keep_pill}: {diverged:?}");
      }
    }
  }
}

// Replays the only run of a broken model's fixture, which must part from the
// real actor at `step`, and hands both sides of that step to `parted`.
fn rejects(json: &str, step: &str, parted: impl Fn(&Observed, &Observed) -> bool) {
  let runs = runs(json);
  assert_eq!(runs.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>(), [format!("{step}Test")]);
  for (run, rows) in runs {
    for &keep_pill in pill_retention_cases(&rows) {
      match replay(&rows, keep_pill).map_err(|diverged| *diverged) {
        | Err(Diverged { step: at, model, real }) if at == step && parted(&model, &real) => {},
        | Ok(()) => panic!("{run}: the actor follows the broken model"),
        | Err(diverged) => panic!("{run}: the replay must part at {step}: {diverged:?}"),
      }
    }
  }
}

// The broken adapter takes a PoisonPill in a `Box<dyn Any + Send>` protocol as
// a message. The real one stops the actor.
#[test]
fn typed_stop_and_mdc_rejects_a_poison_pill_as_message() {
  rejects(
    include_str!("typed_stop_and_mdc_poison_pill_as_message_traces.json"),
    "bugPoisonPillAsMessage",
    |model, real| model.alive && !real.alive,
  );
}

// The broken stop runs the callback after a failed `PostStop`. The real one
// skips it.
#[test]
fn typed_stop_and_mdc_rejects_a_callback_after_a_failed_post_stop() {
  rejects(
    include_str!("typed_stop_and_mdc_callback_after_failed_post_stop_traces.json"),
    "bugCallbackAfterFailedPostStop",
    |model, real| model.callback_runs == 1 && real.callback_runs == 0,
  );
}

// The broken adapter runs an initially stopped actor's callback twice. The
// real one runs it once.
#[test]
fn typed_stop_and_mdc_rejects_a_callback_run_twice() {
  rejects(include_str!("typed_stop_and_mdc_callback_twice_traces.json"), "bugCallbackTwice", |model, real| {
    model.callback_runs == 2 && real.callback_runs == 1
  });
}

// The broken interpreter ignores the callback of a stopped behavior on
// `PostStop`. The real one runs it.
#[test]
fn typed_stop_and_mdc_rejects_a_stopped_behavior_that_ignores_post_stop() {
  rejects(
    include_str!("typed_stop_and_mdc_stopped_ignores_post_stop_traces.json"),
    "bugStoppedIgnoresPostStop",
    |model, real| model.callback_runs == 0 && real.callback_runs == 1,
  );
}

// The broken interceptor leaves the MDC set after a normal handling. The real
// one clears it, so the log after delegation carries no `msg`.
#[test]
fn typed_stop_and_mdc_rejects_an_mdc_left_after_handling() {
  rejects(
    include_str!("typed_stop_and_mdc_mdc_not_cleared_on_return_traces.json"),
    "bugMdcNotClearedOnReturn",
    |model, real| model.outside_mdc == "msg" && real.outside_mdc == "none",
  );
}

// The broken interceptor leaves the MDC set when the handler panics. The real
// one clears it before the supervisor logs the failure.
#[test]
fn typed_stop_and_mdc_rejects_a_failure_log_with_the_message_mdc() {
  rejects(
    include_str!("typed_stop_and_mdc_failure_log_keeps_message_mdc_traces.json"),
    "bugFailureLogKeepsMessageMdc",
    |model, real| model.failure_mdc == "msg" && real.failure_mdc == "none",
  );
}

// The broken start keeps the inner `with_mdc`. The real one keeps the outer.
#[test]
fn typed_stop_and_mdc_rejects_an_inner_mdc_that_wins() {
  rejects(include_str!("typed_stop_and_mdc_inner_mdc_wins_traces.json"), "bugInnerMdcWins", |model, real| {
    model.handled_mdc == "inner" && real.handled_mdc == "outer"
  });
}

// The broken logger replaces the MDC, so the inner start log loses the outer
// keys. The real one adds the inner keys to the outer ones.
#[test]
fn typed_stop_and_mdc_rejects_an_mdc_that_replaces_the_outer_keys() {
  rejects(
    include_str!("typed_stop_and_mdc_mdc_replaces_outer_keys_traces.json"),
    "bugMdcReplacesOuterKeys",
    |model, real| model.start_mdc == "innerOnly" && real.start_mdc == "innerWithOuter",
  );
}
