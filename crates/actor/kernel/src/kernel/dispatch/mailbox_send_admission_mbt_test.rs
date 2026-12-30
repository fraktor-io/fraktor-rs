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

//! Model-based tests that replay `specs/mailbox_send_admission.qnt` traces
//! against a real mailbox via `quint-connect` (#2325, #2528, #2439).
//!
//! For a queue that does not close on its drain (here a `BoundedQueue` with
//! room for every sender), `Mailbox::close` neither holds any lock nor waits
//! for senders inside the queue. Instead, `close` runs its first drain, sets
//! `drained` (`SeqCst`), and runs a conditional second drain if messages
//! arrived in between; any sender whose enqueue completes after `drained` is
//! set drains the late envelopes itself for dead letters.
//!
//! s1 sends with the real `Mailbox::enqueue`, and s2 puts its message first
//! with the real `Mailbox::enqueue_first`, each on a thread of its own. Each
//! sender pauses inside the queue before (`At::Put`) and after (`At::HasPut`)
//! pushing, while the queue sends a system message to its own mailbox. The
//! close runs `Mailbox::close` on another thread, pausing before (`At::Drain`)
//! and after (`At::HasDrained`) the first drain so traces can interleave sends
//! across every close window. In `CloseInside` the thread of a sender runs the
//! whole `Mailbox::close` itself while it is inside the queue, as a queue that
//! stops its own actor on a calling-thread dispatcher does. No step asks the
//! host for the name of a context.
//!
//! The same traces run against a mailbox of a balancing team too. The team keeps
//! its queue until the system ends, so the close there is that of the mailbox
//! and then the real `BalancingTeam::end`.
//!
//! A reservation is the real `Mailbox::reserve`, a run takes from the real
//! queue only when the real status lets it, and the end of a run lowers the
//! real scheduled bit and reserves again with the real `Mailbox::reserve`, as
//! `MailboxRun::run` does.

use alloc::{
  boxed::Box,
  collections::BTreeMap,
  format,
  string::{String, ToString},
  vec,
  vec::Vec,
};
use core::{
  result,
  sync::atomic::{AtomicUsize, Ordering},
  time::Duration,
};
use std::{env, io};

use fraktor_actor_domain::actor::Address;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{runner::run_test, Config, Driver, Result, State, Step};
use serde::{Deserialize, Deserializer};

use super::queue_stops_test::{close_for_good, mismatch, Answer, At, CallingQueue, Stopping, WayBack};
use super::{Keeper, Mailbox};
use crate::kernel::{
  actor::{
    actor_path::{ActorPath, RootActorPath},
    actor_ref::{next_actor_ref, ActorRef},
  },
  dispatch::{
    balancing_dispatcher::BalancingTeam,
    mailbox::Refused,
    message_queue::{BoundedQueue, MessageQueue},
    RunLimits, Throughput,
  },
  executor::FunctionBoundary,
  message::{Envelope, Message},
  sync::{Arc, SpinLockFactory, Weak},
  tests::{
    assert_all_rejected, assert_rejects_mutants_at_with_start, dilated, finishes_within, named_mbt_config, pick_value,
    rejected_as_named, run_mbt, TraceMutant,
  },
};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/mailbox_send_admission_impl.qnt";
const SEED: &str = "0x2325";
// Enough random traces for every race window (second drain, late drain, run end) (#2366).
const SAMPLES: usize = 3_000;
const STEPS: usize = 18;
// A close that waited for a sender on this thread would never return, so a
// replay that runs past this fails instead of hanging the job.
const DEADLINE: Duration = Duration::from_secs(300);
const SENDERS: [&str; 2] = ["s1", "s2"];

#[derive(Clone, Debug, PartialEq, Eq)]
struct AdmissionState {
  closed: bool,
  queue: Vec<String>,
  senders: BTreeMap<String, String>,
  fate: BTreeMap<String, String>,
  closer: String,
  scheduled: bool,
  pending_runs: i64,
  runner: String,
  answer: Answer,
}

impl<'de> Deserialize<'de> for AdmissionState {
  fn deserialize<D>(deserializer: D) -> result::Result<Self, D::Error>
  where
    D: Deserializer<'de>,
  {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Spec {
      closed: bool,
      q_len: i64,
      q0: i64,
      q1: i64,
      s1_phase: i64,
      s2_phase: i64,
      s1_fate: i64,
      s2_fate: i64,
      closer: i64,
      scheduled: bool,
      pending_runs: i64,
      runner: i64,
      answer: i64,
    }
    let spec = Spec::deserialize(deserializer)?;
    let slot_name = |id: i64| match id {
      | 1 => "s1".to_string(),
      | 2 => "s2".to_string(),
      | other => panic!("unexpected sender slot id {other}"),
    };
    let sender_phase = |phase: i64| match phase {
      | 0 => "Idle".to_string(),
      | 1 => "Sending".to_string(),
      | 2 => "Pushed".to_string(),
      | 3 => "Reserving".to_string(),
      | 4 => "Done".to_string(),
      | 5 => "Refused".to_string(),
      | other => panic!("unexpected sender phase {other}"),
    };
    let fate_name = |fate: i64| match fate {
      | 0 => "Unsent".to_string(),
      | 1 => "Queued".to_string(),
      | 2 => "Handled".to_string(),
      | 3 => "DrainedOut".to_string(),
      | 4 => "DeadLetter".to_string(),
      | other => panic!("unexpected fate {other}"),
    };
    let closer_name = |closer: i64| match closer {
      | 0 => "Open".to_string(),
      | 1 => "Closing".to_string(),
      | 2 => "Draining".to_string(),
      | 3 => "Closed".to_string(),
      | other => panic!("unexpected closer phase {other}"),
    };
    let runner_name = |runner: i64| match runner {
      | 0 => "Waiting".to_string(),
      | 1 => "Running".to_string(),
      | 2 => "Rescheduling".to_string(),
      | other => panic!("unexpected runner phase {other}"),
    };
    let mut queue = Vec::new();
    if spec.q_len >= 1 {
      queue.push(slot_name(spec.q0));
    }
    if spec.q_len >= 2 {
      queue.push(slot_name(spec.q1));
    }
    let senders = BTreeMap::from([
      ("s1".to_string(), sender_phase(spec.s1_phase)),
      ("s2".to_string(), sender_phase(spec.s2_phase)),
    ]);
    let fate =
      BTreeMap::from([("s1".to_string(), fate_name(spec.s1_fate)), ("s2".to_string(), fate_name(spec.s2_fate))]);
    Ok(Self {
      closed: spec.closed,
      queue,
      senders,
      fate,
      closer: closer_name(spec.closer),
      scheduled: spec.scheduled,
      pending_runs: spec.pending_runs,
      runner: runner_name(spec.runner),
      answer: Answer::of_the_model(spec.answer),
    })
  }
}

/// What the replayed traces reached, so the test can verify every race window
/// was exercised against the real mailbox.
#[derive(Default)]
struct Reached {
  refused: AtomicUsize,
  drained: AtomicUsize,
  second_drained: AtomicUsize,
  late_drained: AtomicUsize,
  closed_inside: AtomicUsize,
  rescheduled: AtomicUsize,
  put_while_closing: AtomicUsize,
  put_ahead: AtomicUsize,
}

struct AdmissionDriver {
  reached: Arc<Reached>,
  mailbox: Arc<Mailbox<Keeper>>,
  way_back: Arc<WayBack>,
  sender: ActorRef,
  // The senders on their way, which end with any envelopes they got back.
  on_their_way: BTreeMap<String, Stopping<Option<Vec<Envelope>>>>,
  // The messages on the real queue, in the order the run would take them.
  queue: Vec<String>,
  senders: BTreeMap<String, String>,
  fate: BTreeMap<String, String>,
  closing: Option<Stopping<Vec<Envelope>>>,
  expected_drained: Vec<String>,
  closer: String,
  pending_runs: i64,
  runner: String,
}

impl Default for AdmissionDriver {
  fn default() -> Self {
    Self::new(false)
  }
}

impl AdmissionDriver {
  /// The driver of a mailbox with a queue of its own, or of one `in_a_team`.
  fn new(in_a_team: bool) -> Self {
    let root = RootActorPath::new(Address::new("fraktor", "mailbox-send-admission-mbt"));
    let sender = next_actor_ref(ActorPath::from_root(root), Arc::new(FunctionBoundary::ignoring()));
    let bounded = BoundedQueue::new(SENDERS.len(), &SpinLockFactory);
    let queue = CallingQueue::new(Arc::from(Box::new(bounded) as Box<dyn MessageQueue>));
    let way_back = Arc::clone(&queue.way_back);
    let queue: Arc<dyn MessageQueue> = Arc::from(Box::new(queue) as Box<dyn MessageQueue>);
    let team = in_a_team.then(|| Arc::new(BalancingTeam::new(Arc::clone(&queue), true, &SpinLockFactory)));
    let mailbox = Mailbox::for_actor(
      queue,
      RunLimits::new(Throughput::new(5)),
      Weak::new(),
      Mailbox::<Keeper>::recording_refused_route(),
    );
    let mailbox = Arc::new(mailbox.with_team(team));
    way_back.lead_to(&mailbox);
    Self {
      reached: Arc::new(Reached::default()),
      mailbox,
      way_back,
      sender,
      on_their_way: BTreeMap::new(),
      queue: Vec::new(),
      senders: phase_map("Idle"),
      fate: phase_map("Unsent"),
      closing: None,
      expected_drained: Vec::new(),
      closer: "Open".to_string(),
      pending_runs: 0,
      runner: "Waiting".to_string(),
    }
  }
}

fn phase_map(phase: &str) -> BTreeMap<String, String> {
  SENDERS.iter().map(|name| (name.to_string(), phase.to_string())).collect()
}

fn named(envelope: &Envelope) -> Result<String> {
  envelope
    .message()
    .downcast_ref::<String>()
    .cloned()
    .ok_or_else(|| io::Error::other("a message that no sender of the model sent").into())
}

impl AdmissionDriver {
  /// The real reservation of a sender or of the end of a run.
  fn reserve(&mut self) {
    if self.mailbox.reserve() {
      self.pending_runs += 1;
    }
  }

  fn set(map: &mut BTreeMap<String, String>, who: &str, value: &str) {
    map.insert(who.to_string(), value.to_string());
  }

  /// Starts the send of `who`, which either refuses immediately (when closed)
  /// or stops inside the queue before pushing (`At::Put`).
  fn check_closed(&mut self, who: String) -> Result {
    let envelope = Envelope::without_recipient(Message::new(who.clone()), self.sender.clone());
    let mailbox = Arc::clone(&self.mailbox);
    let puts_first = who == "s2";
    let sending = Stopping::start(&[At::Put, At::HasPut], move || {
      if puts_first {
        mailbox.enqueue_first(vec![envelope]).err()
      } else {
        mailbox.enqueue(envelope).err().map(Refused::into_vec)
      }
    });
    if sending.next_stop()? == Some(At::Put) {
      Self::set(&mut self.senders, &who, "Sending");
      self.on_their_way.insert(who, sending);
      return Ok(());
    }
    let refused =
      sending.ends()?.ok_or_else(|| mismatch(format!("{who} neither reached the queue nor got refused")))?;
    let names: Vec<String> = refused.iter().map(named).collect::<Result<_>>()?;
    if names != [who.clone()] {
      return Err(mismatch(format!("{who} got {names:?} back on pre-close refusal")).into());
    }
    self.reached.refused.fetch_add(1, Ordering::Relaxed);
    Self::set(&mut self.senders, &who, "Refused");
    Self::set(&mut self.fate, &who, "DeadLetter");
    Ok(())
  }

  fn push(&mut self, who: &str) -> Result {
    let sending = self.on_their_way.get(who).ok_or_else(|| mismatch(format!("{who} is not on its way")))?;
    if sending.goes_on()? != Some(At::HasPut) {
      return Err(mismatch(format!("the queue has room and refused the message of {who}")).into());
    }
    if self.mailbox.is_closed() {
      self.reached.put_while_closing.fetch_add(1, Ordering::Relaxed);
    }
    if who == "s2" {
      self.reached.put_ahead.fetch_add(self.queue.len(), Ordering::Relaxed);
      self.queue.insert(0, who.to_string());
    } else {
      self.queue.push(who.to_string());
    }
    Self::set(&mut self.fate, who, "Queued");
    Self::set(&mut self.senders, who, "Pushed");
    Ok(())
  }

  fn finish_push(&mut self, who: &str) -> Result {
    let sending = self.on_their_way.remove(who).ok_or_else(|| mismatch(format!("{who} is not on its way")))?;
    if let Some(at) = sending.goes_on()? {
      return Err(mismatch(format!("{who} stopped unexpectedly at {at:?} after HasPut")).into());
    }
    match sending.ends()? {
      | None => {
        Self::set(&mut self.senders, who, "Reserving");
      },
      | Some(late) => {
        let names: Vec<String> = late.iter().map(named).collect::<Result<_>>()?;
        if names != self.queue {
          return Err(mismatch(format!("{who} late-drained {names:?}, expected {:?}", self.queue)).into());
        }
        self.reached.late_drained.fetch_add(names.len(), Ordering::Relaxed);
        for name in names {
          Self::set(&mut self.fate, &name, "DeadLetter");
        }
        self.queue.clear();
        Self::set(&mut self.senders, who, "Refused");
      },
    }
    Ok(())
  }

  fn take_message(&mut self) -> Result {
    if !self.mailbox.status.should_process_message() {
      return Err(io::Error::other("the model takes a message the status refuses").into());
    }
    let envelope = self.mailbox.queue.dequeue(None).ok_or_else(|| io::Error::other("the real queue is empty"))?;
    let who = named(&envelope)?;
    if self.queue.first() != Some(&who) {
      return Err(io::Error::other(format!("the real queue handed out {who} out of order")).into());
    }
    self.queue.remove(0);
    Self::set(&mut self.fate, &who, "Handled");
    Ok(())
  }

  /// Starts `Mailbox::close` and stops right before the first `queue.drain()`.
  fn close(&mut self) -> Result {
    let mailbox = Arc::clone(&self.mailbox);
    let closing = Stopping::start(&[At::Drain, At::HasDrained], move || close_for_good(&mailbox));
    if closing.next_stop()? != Some(At::Drain) {
      return Err(mismatch("the close did not reach its first drain".into()).into());
    }
    self.closing = Some(closing);
    self.closer = "Closing".to_string();
    Ok(())
  }

  /// Runs the whole `Mailbox::close` on the thread of `who`, inside the queue.
  fn close_inside(&mut self, who: &str) -> Result {
    let sending = self.on_their_way.get(who).ok_or_else(|| mismatch(format!("{who} is not on its way")))?;
    let drained: Vec<String> =
      self.way_back.close_inside(sending, At::Put)?.iter().map(named).collect::<Result<_>>()?;
    if drained != self.queue {
      return Err(mismatch(format!("the close of {who} drained {drained:?}, expected {:?}", self.queue)).into());
    }
    for who in self.queue.drain(..) {
      Self::set(&mut self.fate, &who, "DrainedOut");
    }
    self.reached.closed_inside.fetch_add(1, Ordering::Relaxed);
    self.closer = "Closed".to_string();
    Ok(())
  }

  /// Runs the first `queue.drain()` without waiting for senders, pausing
  /// before `self.drained.store(true, SeqCst)`.
  fn first_drain(&mut self) -> Result {
    let closing = self.closing.as_ref().ok_or_else(|| mismatch("no close is on its way".into()))?;
    if closing.goes_on()? != Some(At::HasDrained) {
      return Err(mismatch("the close did not finish its first drain".into()).into());
    }
    for who in self.queue.drain(..) {
      self.reached.drained.fetch_add(1, Ordering::Relaxed);
      Self::set(&mut self.fate, &who, "DrainedOut");
      self.expected_drained.push(who);
    }
    self.closer = "Draining".to_string();
    Ok(())
  }

  /// Publishes `drained = true` (`SeqCst`), runs the conditional second drain
  /// if any sender pushed during `Draining`, and finishes `Mailbox::close`.
  fn finish_close(&mut self) -> Result {
    let closing = self.closing.take().ok_or_else(|| mismatch("no close is on its way".into()))?;
    let mut next = closing.goes_on()?;
    while next.is_some() {
      next = closing.goes_on()?;
    }
    let actual: Vec<String> = closing.ends()?.iter().map(named).collect::<Result<_>>()?;
    for who in self.queue.drain(..) {
      self.reached.second_drained.fetch_add(1, Ordering::Relaxed);
      Self::set(&mut self.fate, &who, "DrainedOut");
      self.expected_drained.push(who);
    }
    if actual != self.expected_drained {
      return Err(mismatch(format!("close drained {actual:?}, expected {:?}", self.expected_drained)).into());
    }
    self.closer = "Closed".to_string();
    Ok(())
  }
}

impl State<AdmissionDriver> for AdmissionState {
  fn from_driver(driver: &AdmissionDriver) -> Result<Self> {
    if driver.mailbox.number_of_messages() != driver.queue.len() {
      return Err(io::Error::other("the real queue holds another number of messages").into());
    }
    Ok(Self {
      closed: driver.mailbox.is_closed(),
      queue: driver.queue.clone(),
      senders: driver.senders.clone(),
      fate: driver.fate.clone(),
      closer: driver.closer.clone(),
      scheduled: driver.mailbox.status.is_scheduled(),
      pending_runs: driver.pending_runs,
      runner: driver.runner.clone(),
      answer: driver.way_back.answer(),
    })
  }
}

impl ReplayDriver for AdmissionDriver {
  type State = AdmissionState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &[], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let who = || pick_value::<String>(step, "s");
    match step.action_taken() {
      | "Init" => {
        let reached = Arc::clone(&self.reached);
        *self = Self { reached, ..Self::new(self.mailbox.has_team()) };
      },
      | "CheckClosed" => self.check_closed(who()?)?,
      | "Push" => self.push(&who()?)?,
      | "FinishPush" => self.finish_push(&who()?)?,
      | "Reserve" => {
        self.reserve();
        Self::set(&mut self.senders, &who()?, "Done");
      },
      | "StartRun" => {
        self.pending_runs -= 1;
        self.runner = "Running".to_string();
      },
      | "TakeMessage" => self.take_message()?,
      | "EndRun" => {
        self.mailbox.set_as_idle();
        self.runner = "Rescheduling".to_string();
      },
      | "RescheduleRun" => {
        let before = self.pending_runs;
        self.reserve();
        if self.pending_runs > before {
          self.reached.rescheduled.fetch_add(1, Ordering::Relaxed);
        }
        self.runner = "Waiting".to_string();
      },
      | "Close" => self.close()?,
      | "CloseInside" => self.close_inside(&who()?)?,
      | "FirstDrain" => self.first_drain()?,
      | "FinishClose" => self.finish_close()?,
      | other => return Err(io::Error::other(format!("unexpected mailbox send admission action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for AdmissionDriver {
  type State = AdmissionState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn mailbox_send_admission_mbt() {
  finishes_within(dilated(DEADLINE), "the replay of mailbox_send_admission", || {
    for run in [
      "closePassesAHeldSenderTest",
      "secondDrainTakesAMessageBetweenDrainsTest",
      "aSenderAfterTheCloseIsRefusedImmediatelyTest",
      "aQueueCallsBackWhileTheClosePassesTest",
      "twoLateSendersLoseNothingAfterCloseTest",
      "aDrainedSenderCarriesTheLateMessageOfAnotherTest",
      "aSenderClosesFromInsideItsQueueTest",
      "theActorClosesFromInsideItsQueueTest",
      "theActorPutsItsMessageFirstTest",
      "theDrainTakesWhatTheActorPutFirstTest",
      "racingSendersHandOutOneRunTest",
      "theEndOfARunReservesForTheRestTest",
    ] {
      for in_a_team in [false, true] {
        let outcome = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
          ItfRunner::replay_config(
            env!("CARGO_MANIFEST_DIR"),
            &named_mbt_config(SPEC, run, SEED),
            AdmissionDriver::new(in_a_team),
          )
        } else {
          run_test(AdmissionDriver::new(in_a_team), named_mbt_config(SPEC, run, SEED))
        };
        outcome.unwrap_or_else(|err| panic!("{run}, in a team: {in_a_team}: {err:#}"));
      }
    }
    for in_a_team in [false, true] {
      let driver = AdmissionDriver::new(in_a_team);
      let reached = Arc::clone(&driver.reached);
      run_mbt("mailbox_send_admission_mbt", SPEC, None, SEED, SAMPLES, STEPS, driver);
      assert_reached(&reached);
    }
  });
}

/// Fails when no trace came through one of the windows of the protocol.
fn assert_reached(reached: &Reached) {
  if env::var("QUINT_SEED").is_err() {
    assert!(reached.refused.load(Ordering::Relaxed) > 0, "the traces never refused a sender after the close");
    assert!(reached.drained.load(Ordering::Relaxed) > 0, "the traces never drained a message in the first drain");
    assert!(reached.second_drained.load(Ordering::Relaxed) > 0, "the traces never hit the second drain");
    assert!(reached.late_drained.load(Ordering::Relaxed) > 0, "the traces never late-drained on the sender thread");
    assert!(reached.closed_inside.load(Ordering::Relaxed) > 0, "no sender closed the mailbox from inside its queue");
    assert!(reached.rescheduled.load(Ordering::Relaxed) > 0, "the traces never reserved again at the end of a run");
    let called_back = reached.put_while_closing.load(Ordering::Relaxed);
    assert!(called_back > 0, "no queue called its mailbox back while the close passed it");
    assert!(reached.put_ahead.load(Ordering::Relaxed) > 0, "the actor never put its message ahead of another");
  }
}

type Mutant = TraceMutant<'static, AdmissionState>;

// Negative controls: each mutant breaks one rule of the model, and the real
// mailbox must reject the mutant's traces on what the rule decides (#979).
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn mailbox_send_admission_mbt_rejects_each_mutant() {
  finishes_within(dilated(DEADLINE), "the mutants of mailbox_send_admission", || {
    let controls = [
      (
        Mutant {
          name: "skipLateDrainTest",
          from: "pure val replayMode = Normal",
          to: "pure val replayMode = SkipLateDrain",
          differs: |model, rust| rust.closer == "Closed" && !model.queue.is_empty() && rust.queue.is_empty(),
        },
        "FinishPush",
      ),
      (
        Mutant {
          name: "skipSecondDrainTest",
          from: "pure val replayMode = Normal",
          to: "pure val replayMode = SkipSecondDrain",
          differs: |model, rust| rust.closer == "Closed" && !model.queue.is_empty() && rust.queue.is_empty(),
        },
        "FinishClose",
      ),
      (
        Mutant {
          name: "skipPreCloseCheckTest",
          from: "pure val replayMode = Normal",
          to: "pure val replayMode = SkipPreCloseCheck",
          differs: |model, rust| {
            rust.closed && SENDERS.iter().any(|s| model.senders[*s] == "Sending" && rust.senders[*s] == "Refused")
          },
        },
        "CheckClosed",
      ),
      (
        Mutant {
          name: "keepQueueTest",
          from: "pure val replayMode = Normal",
          to: "pure val replayMode = KeepQueue",
          differs: |model, rust| model.queue == ["s1"] && rust.queue.is_empty(),
        },
        "FirstDrain",
      ),
      (
        Mutant {
          name: "skipRescheduleTest",
          from: "pure val replayMode = Normal",
          to: "pure val replayMode = SkipReschedule",
          differs: |model, rust| {
            (model.scheduled, model.pending_runs, rust.scheduled, rust.pending_runs) == (false, 0, true, 1)
          },
        },
        "RescheduleRun",
      ),
      (
        Mutant {
          name: "doubleReserveTest",
          from: "pure val replayMode = Normal",
          to: "pure val replayMode = DoubleReserve",
          differs: |model, rust| (model.pending_runs, rust.pending_runs) == (2, 1),
        },
        "Reserve",
      ),
      (
        Mutant {
          name: "blockInsideQueueTest",
          from: "pure val replayMode = Normal",
          to: "pure val replayMode = BlockInsideQueue",
          differs: |model, rust| rust.closed && (model.answer, rust.answer) == (Answer::Never, Answer::TurnedAway),
        },
        "Push",
      ),
      (
        Mutant {
          name: "waitForTheSenderInsideTest",
          from: "pure val replayMode = Normal",
          to: "pure val replayMode = WaitForTheSenderInside",
          differs: |model, rust| {
            (model.answer, model.closer.as_str(), rust.closer.as_str()) == (Answer::Never, "Closing", "Closed")
          },
        },
        "CloseInside",
      ),
      (
        Mutant {
          name: "putFirstInsideTheGateTest",
          from: "pure val replayMode = Normal",
          to: "pure val replayMode = PutFirstInsideTheGate",
          differs: |model, rust| {
            rust.queue.first().is_some_and(|first| first == "s2")
              && model.answer == Answer::Never
              && matches!(rust.answer, Answer::Taken | Answer::TurnedAway)
          },
        },
        "Push",
      ),
    ];
    for in_a_team in [false, true] {
      assert_all_rejected(controls.iter().map(|(control, at)| {
        rejected_as_named(control.name, AdmissionDriver::new(in_a_team), Some(*at), control.differs, |driver| {
          if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
            ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &named_mbt_config(SPEC, control.name, SEED), driver)
          } else {
            run_test(driver, named_mbt_config(SPEC, control.name, SEED))
          }
        })
      }));
    }
    assert_rejects_mutants_at_with_start(
      "mailbox_send_admission",
      SPEC,
      (SEED, SAMPLES, STEPS),
      &controls,
      |step| step.action_taken() == "Init",
      AdmissionDriver::default,
    );
  });
}
