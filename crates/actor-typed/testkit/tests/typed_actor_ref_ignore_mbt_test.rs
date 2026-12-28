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

//! Replays `typed_actor_ref_ignore.qnt` against a live typed `ActorTestKit`.

use std::{
  collections::BTreeMap,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef as ClassicActorRef, dead_letter::DeadLetter as ClassicDeadLetter},
  event::EventClass,
  message::Message,
  pattern::AskError,
  timing::timeout::Timeout,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::{classic::ClassicActorRefOps, typed::TypedActorRefOps},
  behavior::{Behavior, Behaviors, Signal},
  context::ActorContext,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};
use serde::Deserialize;
use serde_json::from_str;

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Observation {
  #[serde(rename = "singletonCount")]
  singleton_count: usize,
  counter: usize,
  #[serde(rename = "probeReceived")]
  probe_received: usize,
  #[serde(rename = "deadLetters")]
  dead_letters: usize,
  #[serde(rename = "askTimedOut")]
  ask_timed_out: bool,
  #[serde(rename = "watcherWatching")]
  watcher_watching: bool,
  #[serde(rename = "watcherAlive")]
  watcher_alive: bool,
  #[serde(rename = "watcherTerminatedSignals")]
  watcher_terminated_signals: usize,
  #[serde(rename = "watcherForwarded")]
  watcher_forwarded: usize,
  #[serde(rename = "roundTripped")]
  round_tripped: bool,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  #[serde(flatten)]
  state: Observation,
}

#[derive(Debug)]
struct Mismatch {
  step: usize,
  action: String,
  expected: Observation,
  actual: Observation,
}

#[derive(Clone, Debug)]
struct Request {
  reply_to: ActorRef<usize>,
}

#[derive(Clone, Debug)]
enum WatcherCommand {
  Watch(ActorRef<String>, ActorRef<()>),
  Unwatch(ActorRef<String>, ActorRef<()>),
  Forward(String),
}

struct LiveHarness {
  kit: ActorTestKit,
  ask_me_ref: ActorRef<Request>,
  probe: TestProbe<usize>,
  watcher_ref: ActorRef<WatcherCommand>,
  watcher_probe: TestProbe<String>,
  ack_probe: TestProbe<()>,
  distinct_singletons: Vec<ClassicActorRef>,
  counter: Arc<AtomicUsize>,
  probe_received: usize,
  dead_letters: Arc<AtomicUsize>,
  ask_timed_out: bool,
  watcher_watching: bool,
  watcher_alive: Arc<AtomicBool>,
  watcher_terminated_signals: Arc<AtomicUsize>,
  watcher_forwarded: usize,
  round_tripped: bool,
}

impl LiveHarness {
  fn new() -> Self {
    let kit = ActorTestKit::new("TypedActorRefIgnoreMBT");
    let dead_letters = Arc::new(AtomicUsize::new(0));
    let dead_letter_counter = Arc::clone(&dead_letters);
    let listener = kit.system().classic().downgrade().function_ref("dead-letter-counter", move |_, _: Message| {
      dead_letter_counter.fetch_add(1, Ordering::SeqCst);
    });
    assert!(
      kit.system().classic().event_stream().subscribe(Some(listener), EventClass::of::<ClassicDeadLetter>()),
      "dead-letter subscription must succeed"
    );

    let counter = Arc::new(AtomicUsize::new(0));
    let ask_counter = Arc::clone(&counter);
    let ask_me_ref = kit.spawn(Self::ask_me_behavior(ask_counter));
    let probe = kit.create_test_probe_named::<usize>("response-probe");

    let watcher_probe = kit.create_test_probe_named::<String>("watcher-probe");
    let ack_probe = kit.create_test_probe_named::<()>("watcher-ack");
    let watcher_alive = Arc::new(AtomicBool::new(true));
    let watcher_terminated_signals = Arc::new(AtomicUsize::new(0));
    let watcher_ref = kit.spawn(Self::watcher_behavior(
      watcher_probe.actor_ref().clone(),
      Arc::clone(&watcher_alive),
      Arc::clone(&watcher_terminated_signals),
    ));

    Self {
      kit,
      ask_me_ref,
      probe,
      watcher_ref,
      watcher_probe,
      ack_probe,
      distinct_singletons: Vec::new(),
      counter,
      probe_received: 0,
      dead_letters,
      ask_timed_out: false,
      watcher_watching: false,
      watcher_alive,
      watcher_terminated_signals,
      watcher_forwarded: 0,
      round_tripped: false,
    }
  }

  fn ask_me_behavior(counter: Arc<AtomicUsize>) -> Behavior<Request> {
    Behaviors::receive_message(move |request: Request| {
      let next = counter.fetch_add(1, Ordering::SeqCst) + 1;
      request.reply_to.tell(next);
      Behaviors::same()
    })
  }

  fn watcher_behavior(
    probe: ActorRef<String>,
    alive: Arc<AtomicBool>,
    terminated_signals: Arc<AtomicUsize>,
  ) -> Behavior<WatcherCommand> {
    Behaviors::receive_with_signal(
      move |ctx: &mut dyn ActorContext<WatcherCommand>, command: WatcherCommand| {
        match command {
          | WatcherCommand::Watch(target, ack) => {
            ctx.watch(&target);
            ack.tell(());
          },
          | WatcherCommand::Unwatch(target, ack) => {
            ctx.unwatch(&target);
            ack.tell(());
          },
          | WatcherCommand::Forward(text) => {
            probe.tell(text);
          },
        }
        Behaviors::same()
      },
      move |_ctx, signal: &Signal| {
        match signal {
          | Signal::Terminated(_) | Signal::ChildFailed(_) => {
            terminated_signals.fetch_add(1, Ordering::SeqCst);
          },
          | Signal::PostStop => {
            alive.store(false, Ordering::SeqCst);
          },
          | Signal::PreRestart | Signal::MessageAdaptionFailure(_) | Signal::Supervisor(_) | Signal::PoisonPill => {},
        }
        Behaviors::same()
      },
    )
  }

  fn record_singleton<T: 'static>(&mut self, ignore_ref: &ActorRef<T>) {
    assert_eq!(ignore_ref.path().to_string(), "fraktor://local/ignore");
    assert_eq!(ignore_ref.uid(), 0);
    let classic = ignore_ref.to_classic().expect("ignore ref adapts to classic");
    assert!(!classic.is_terminated(), "ignore ref is never terminated");
    if !self.distinct_singletons.iter().any(|existing| existing == &classic) {
      self.distinct_singletons.push(classic);
    }
  }

  fn act(&mut self, action: &str) {
    match action {
      | "init" => {},
      | "acquireSameType" => {
        let first = self.kit.system().ignore_ref::<String>();
        let second = self.kit.system().ignore_ref::<String>();
        assert_eq!(first, second);
        self.record_singleton(&first);
        self.record_singleton(&second);
      },
      | "acquireOtherType" => {
        let int_ref = self.kit.system().ignore_ref::<i32>();
        let direct = ActorRef::<String>::ignore();
        assert_eq!(int_ref, direct);
        self.record_singleton(&int_ref);
        self.record_singleton(&direct);
      },
      | "roundTripClassic" => {
        let original = self.kit.system().ignore_ref::<String>();
        let classic = original.to_classic().expect("ignore ref adapts to classic");
        let round_tripped: ActorRef<String> = classic.to_typed();
        assert_eq!(round_tripped, original);
        round_tripped.tell(String::from("round-trip-ignored"));
        self.kit.system().classic().downgrade().run_until_idle();
        self.record_singleton(&round_tripped);
        self.round_tripped = true;
      },
      | "tellToProbe" => {
        let expected_counter = self.counter.load(Ordering::SeqCst) + 1;
        self.ask_me_ref.tell(Request { reply_to: self.probe.actor_ref().clone() });
        self.probe.expect_message(expected_counter);
        self.probe_received += 1;
      },
      | "tellToIgnore" => {
        let ignore_ref = self.kit.system().ignore_ref::<usize>();
        self.record_singleton(&ignore_ref);
        let expected_counter = self.counter.load(Ordering::SeqCst) + 1;
        self.ask_me_ref.tell(Request { reply_to: ignore_ref });
        self.kit.system().classic().downgrade().run_until_idle();
        assert_eq!(self.counter.load(Ordering::SeqCst), expected_counter);
      },
      | "askWithIgnoreReply" => {
        let settings = self.kit.test_kit_settings();
        let ask_timeout = Timeout::new(settings.dilated(Duration::from_millis(50)));
        let wait_timeout = settings.dilated(Duration::from_secs(1));
        let ignore_ref = self.kit.system().ignore_ref::<usize>();
        self.record_singleton(&ignore_ref);
        let classic_target = self.ask_me_ref.to_classic().expect("ask_me_ref adapts to classic");
        let future = classic_target.ask_with_reply_to(move |_| Request { reply_to: ignore_ref }, ask_timeout);
        let outcome = future.try_await_result(wait_timeout);
        assert!(matches!(outcome, Err(AskError::AskTimedOut(_))), "expected AskTimedOut, got {outcome:?}");
        self.ask_timed_out = true;
      },
      | "watchIgnore" => {
        let ignore_ref = self.kit.system().ignore_ref::<String>();
        self.record_singleton(&ignore_ref);
        self.watcher_ref.tell(WatcherCommand::Watch(ignore_ref, self.ack_probe.actor_ref().clone()));
        self.ack_probe.expect_message(());
        self.kit.system().classic().downgrade().run_until_idle();
        self.watcher_watching = true;
      },
      | "unwatchIgnore" => {
        let ignore_ref = self.kit.system().ignore_ref::<String>();
        self.watcher_ref.tell(WatcherCommand::Unwatch(ignore_ref, self.ack_probe.actor_ref().clone()));
        self.ack_probe.expect_message(());
        self.kit.system().classic().downgrade().run_until_idle();
        self.watcher_watching = false;
      },
      | "forwardWhileWatching" => {
        let next = self.watcher_forwarded + 1;
        let payload = format!("msg-{next}");
        self.watcher_ref.tell(WatcherCommand::Forward(payload.clone()));
        self.watcher_probe.expect_message(payload);
        self.watcher_forwarded = next;
      },
      | other => panic!("unknown Quint action: {other}"),
    }
  }

  fn observe(&self) -> Observation {
    Observation {
      singleton_count: self.distinct_singletons.len(),
      counter: self.counter.load(Ordering::SeqCst),
      probe_received: self.probe_received,
      dead_letters: self.dead_letters.load(Ordering::SeqCst),
      ask_timed_out: self.ask_timed_out,
      watcher_watching: self.watcher_watching,
      watcher_alive: self.watcher_alive.load(Ordering::SeqCst),
      watcher_terminated_signals: self.watcher_terminated_signals.load(Ordering::SeqCst),
      watcher_forwarded: self.watcher_forwarded,
      round_tripped: self.round_tripped,
    }
  }

  fn shutdown(&mut self) {
    self.kit.shutdown_test_kit();
  }
}

fn replay_run(steps: &[Step]) -> Result<(), Box<Mismatch>> {
  let mut harness = LiveHarness::new();
  let mut mismatch = None;
  for (index, step) in steps.iter().enumerate() {
    harness.act(&step.action);
    let actual = harness.observe();
    if actual != step.state {
      mismatch =
        Some(Box::new(Mismatch { step: index, action: step.action.clone(), expected: step.state.clone(), actual }));
      break;
    }
  }
  harness.shutdown();
  match mismatch {
    | Some(err) => Err(err),
    | None => Ok(()),
  }
}

fn parse_traces(raw: &str) -> BTreeMap<String, Vec<Step>> {
  from_str(raw).expect("valid Quint trace fixture JSON")
}

#[test]
fn typed_actor_ref_ignore_replays_quint_runs() {
  let traces = parse_traces(include_str!("typed_actor_ref_ignore_traces.json"));
  assert!(!traces.is_empty(), "positive trace fixture must contain runs");
  for (run, steps) in &traces {
    if let Err(mismatch) = replay_run(steps) {
      panic!(
        "run {run} diverged at step {} ({}):\n  expected: {:?}\n  actual:   {:?}",
        mismatch.step, mismatch.action, mismatch.expected, mismatch.actual
      );
    }
  }
}

#[test]
fn typed_actor_ref_ignore_rejects_fresh_instance_per_call() {
  let traces = parse_traces(include_str!("typed_actor_ref_ignore_fresh_instance_per_call_traces.json"));
  let mismatch = traces.values().find_map(|steps| replay_run(steps).err()).expect("mutant must diverge from runtime");
  assert_eq!(mismatch.action, "acquireOtherType");
  assert_eq!(mismatch.expected.singleton_count, 2);
  assert_eq!(mismatch.actual.singleton_count, 1);
}

#[test]
fn typed_actor_ref_ignore_rejects_tell_to_dead_letters() {
  let traces = parse_traces(include_str!("typed_actor_ref_ignore_tell_to_dead_letters_traces.json"));
  let mismatch = traces.values().find_map(|steps| replay_run(steps).err()).expect("mutant must diverge from runtime");
  assert_eq!(mismatch.action, "tellToIgnore");
  assert_eq!(mismatch.expected.dead_letters, 1);
  assert_eq!(mismatch.actual.dead_letters, 0);
}

#[test]
fn typed_actor_ref_ignore_rejects_watch_emitting_terminated() {
  let traces = parse_traces(include_str!("typed_actor_ref_ignore_watch_emits_terminated_traces.json"));
  let mismatch = traces.values().find_map(|steps| replay_run(steps).err()).expect("mutant must diverge from runtime");
  assert_eq!(mismatch.action, "watchIgnore");
  assert_eq!(mismatch.expected.watcher_terminated_signals, 1);
  assert_eq!(mismatch.actual.watcher_terminated_signals, 0);
}
