// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `typed_ask_pattern.qnt` against a live typed `ActorTestKit` using
//! standalone `AskPattern::ask` and `AskPattern::ask_with_status`.

use std::{
  collections::BTreeMap,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::dead_letter::DeadLetter as ClassicDeadLetter,
  event::EventClass,
  message::Message,
  pattern::{AskError, NonPositiveAskTimeoutError, StatusAskError},
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  behavior::Behaviors,
  pattern::{AskPattern, StatusReply, TypedStatusAskFuture},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe, ManualTime, TestKitSettings};
use serde::Deserialize;
use serde_json::from_str;

const DEFAULT_WAIT: Duration = Duration::from_secs(3);

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Observation {
  #[serde(rename = "targetAlive")]
  target_alive: bool,
  #[serde(rename = "askState")]
  ask_state: String,
  #[serde(rename = "tempAlive")]
  temp_alive: bool,
  #[serde(rename = "deadLetters")]
  dead_letters: usize,
  #[serde(rename = "sentRequests")]
  sent_requests: usize,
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

#[derive(Debug)]
enum TargetMsg {
  Ask { reply_to: ActorRef<StatusReply<String>> },
  Stop,
}

struct LiveHarness {
  /// The clock of a run that lets an ask expire. An ask reserves its deadline on the system's
  /// scheduler, so the ask expires only when `timeoutAsk` moves this clock, as the model says.
  manual_time: Option<ManualTime>,
  kit: ActorTestKit,
  target: ActorRef<TargetMsg>,
  probe: TestProbe<ActorRef<StatusReply<String>>>,
  dead_letters: Arc<AtomicUsize>,
  sent_requests: Arc<AtomicUsize>,
  target_alive: bool,
  ask_state: String,
  pending_future: Option<TypedStatusAskFuture<String>>,
  reply_ref: Option<ActorRef<StatusReply<String>>>,
}

impl LiveHarness {
  fn new(expires: bool) -> Self {
    let (kit, manual_time) = if expires {
      let kit = ActorTestKit::with_setup("TypedAskPatternMbt", ManualTime::config());
      let manual_time = ManualTime::from_system(kit.system());
      (kit, Some(manual_time))
    } else {
      (ActorTestKit::new("TypedAskPatternMbt"), None)
    };
    let probe = kit.create_test_probe::<ActorRef<StatusReply<String>>>();
    let probe_ref = probe.actor_ref().clone();
    let dead_letters = Arc::new(AtomicUsize::new(0));
    let dl_counter = Arc::clone(&dead_letters);
    let listener = kit.system().classic().downgrade().function_ref("dead-letter-counter", move |_, _: Message| {
      dl_counter.fetch_add(1, Ordering::SeqCst);
    });
    assert!(kit.system().classic().event_stream().subscribe(Some(listener), EventClass::of::<ClassicDeadLetter>()));
    let sent_requests = Arc::new(AtomicUsize::new(0));
    let sent_counter = Arc::clone(&sent_requests);
    let target = kit.spawn(Behaviors::receive_message(move |msg: TargetMsg| match msg {
      | TargetMsg::Ask { reply_to } => {
        sent_counter.fetch_add(1, Ordering::SeqCst);
        probe_ref.tell(reply_to);
        Behaviors::same()
      },
      | TargetMsg::Stop => Behaviors::stopped(),
    }));
    Self {
      manual_time,
      kit,
      target,
      probe,
      dead_letters,
      sent_requests,
      target_alive: true,
      ask_state: String::from("Idle"),
      pending_future: None,
      reply_ref: None,
    }
  }

  fn wait_for_dead_letters(&self, expected: usize) {
    let deadline = Instant::now() + dilated(Duration::from_millis(500));
    let poll = dilated(Duration::from_millis(2));
    while self.dead_letters.load(Ordering::SeqCst) < expected && Instant::now() < deadline {
      thread::sleep(poll);
    }
  }

  fn ask_status(&self, timeout: Duration) -> TypedStatusAskFuture<String> {
    let scheduler = self.kit.system().scheduler();
    AskPattern::ask_with_status(&self.target, timeout, scheduler.as_ref(), |reply_to| TargetMsg::Ask { reply_to })
  }

  fn apply(&mut self, action: &str, expected_dl: usize) {
    let wait = dilated(DEFAULT_WAIT);
    match action {
      | "init" => {},
      | "askAlive" => {
        self.pending_future = Some(self.ask_status(wait));
        self.reply_ref = Some(self.probe.receive_message());
        self.ask_state = String::from("Pending");
      },
      | "replyOk" => {
        let reply_to = self.reply_ref.as_ref().expect("reply_to");
        reply_to.tell(StatusReply::success("ok".to_owned()));
        let answer = self.pending_future.take().expect("future");
        assert_eq!(answer.try_await_result(wait).unwrap(), "ok");
        assert_eq!(answer.await_result(wait), "ok");
        self.probe.expect_terminated(reply_to);
        self.ask_state = String::from("Replied");
      },
      | "replyStatusError" => {
        let reply_to = self.reply_ref.as_ref().expect("reply_to");
        reply_to.tell(StatusReply::error_message("boom"));
        assert!(matches!(
          self.pending_future.take().expect("future").try_await_result(wait),
          Err(StatusAskError::Reply(_))
        ));
        self.probe.expect_terminated(reply_to);
        self.ask_state = String::from("StatusError");
      },
      | "dropFuture" => {
        drop(self.pending_future.take().expect("future"));
        self.ask_state = String::from("FutureDropped");
      },
      | "timeoutAsk" => {
        self.manual_time.as_ref().expect("a run that expires has a manual clock").time_passes(wait);
        self.probe.expect_terminated(self.reply_ref.as_ref().expect("reply_to"));
        if let Some(f) = self.pending_future.take() {
          assert!(matches!(f.try_await_result(wait), Err(StatusAskError::Ask(AskError::AskTimedOut(_)))));
        }
        self.ask_state = String::from("TimedOut");
      },
      | "lateReply" => {
        self.reply_ref.as_ref().expect("reply_to").tell(StatusReply::success("late".to_owned()));
        self.wait_for_dead_letters(expected_dl);
      },
      | "stopTarget" => {
        self.target.tell(TargetMsg::Stop);
        self.probe.expect_terminated(&self.target);
        self.target_alive = false;
      },
      | "askTerminated" => {
        assert!(matches!(
          self.ask_status(wait).try_await_result(wait),
          Err(StatusAskError::Ask(AskError::AskTimedOut(_)))
        ));
        self.wait_for_dead_letters(expected_dl);
        self.ask_state = String::from("TerminatedErr");
      },
      | "askZeroTimeout" => {
        assert!(
          matches!(self.ask_status(Duration::ZERO).try_await_result(wait), Err(StatusAskError::Ask(AskError::Failed(c))) if c.downcast_ref::<NonPositiveAskTimeoutError>().is_some())
        );
        let reply_to = self.probe.receive_message();
        assert_eq!(reply_to.to_classic(), Some(self.kit.system().classic().dead_letters()));
        self.ask_state = String::from("ZeroTimeoutErr");
      },
      | other => panic!("unknown action: {other}"),
    }
  }

  fn observe(&self) -> Observation {
    let temp_alive = self.reply_ref.as_ref().and_then(|r| r.to_classic()).is_some_and(|c| !c.is_terminated());
    Observation {
      target_alive: self.target_alive,
      ask_state: self.ask_state.clone(),
      temp_alive,
      dead_letters: self.dead_letters.load(Ordering::SeqCst),
      sent_requests: self.sent_requests.load(Ordering::SeqCst),
    }
  }
}

fn dilated(base: Duration) -> Duration {
  TestKitSettings::new().dilated(base)
}

fn replay_run(steps: &[Step]) -> Result<(), Box<Mismatch>> {
  let expires = steps.iter().any(|s| s.action == "timeoutAsk");
  let mut harness = LiveHarness::new(expires);
  for (step_idx, step) in steps.iter().enumerate() {
    harness.apply(&step.action, step.state.dead_letters);
    let actual = harness.observe();
    if actual != step.state {
      return Err(Box::new(Mismatch {
        step: step_idx,
        action: step.action.clone(),
        expected: step.state.clone(),
        actual,
      }));
    }
  }
  Ok(())
}

#[test]
fn typed_ask_pattern_replays_quint_runs() {
  let traces: BTreeMap<String, Vec<Step>> = from_str(include_str!("typed_ask_pattern_traces.json")).expect("json");
  assert_eq!(traces.len(), 6);
  for (name, steps) in &traces {
    if let Err(m) = replay_run(steps) {
      panic!("run {name} diverged at step {} ({}): expected {:?}, got {:?}", m.step, m.action, m.expected, m.actual);
    }
  }
}

#[test]
fn typed_ask_pattern_rejects_late_reply_swallowed() {
  let traces: BTreeMap<String, Vec<Step>> =
    from_str(include_str!("typed_ask_pattern_late_reply_swallowed_traces.json")).expect("json");
  let mismatch = replay_run(&traces["timeoutAndLateReplyTest"]).expect_err("mutant must be rejected");
  assert_eq!(mismatch.action, "lateReply");
  assert_eq!((mismatch.expected.dead_letters, mismatch.actual.dead_letters), (0, 1));
}

#[test]
fn typed_ask_pattern_rejects_zero_timeout_not_sent() {
  let traces: BTreeMap<String, Vec<Step>> =
    from_str(include_str!("typed_ask_pattern_zero_timeout_not_sent_traces.json")).expect("json");
  let mismatch = replay_run(&traces["zeroTimeoutTest"]).expect_err("mutant must be rejected");
  assert_eq!(mismatch.action, "askZeroTimeout");
  assert_eq!((mismatch.expected.sent_requests, mismatch.actual.sent_requests), (0, 1));
}
