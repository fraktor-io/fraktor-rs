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
//! against a real mailbox via `quint-connect` (#2325, #2528).
//!
//! The mailbox counts its senders for a queue that does not close on its
//! drain, so its queue here is a bounded one with room for every sender (#95).
//!
//! s1 sends with the real `Mailbox::enqueue`, and s2 puts its message first
//! with the real `Mailbox::enqueue_first`, each on a thread of its own. The
//! thread stops inside the queue before and after the queue takes the message,
//! which is between its admission and its retirement. In between the queue
//! sends a system message to its own mailbox. The close is the real
//! `Mailbox::close` on another thread, and stops where the queue is drained.
//! A mailbox that held its gate around a call of the queue, or while the close
//! waits for a sender, would leave the queue without an answer, and the replay
//! fails on a thread that neither stops nor ends.
//!
//! A reservation is the real `Mailbox::reserve`, a run takes from the real
//! queue only when the real status lets it, and the end of a run lowers the
//! real scheduled bit and reserves again with the real `Mailbox::reserve`, as
//! `MailboxRun::run` does.
//!
//! After each step the driver compares the closed bit, the count of admitted
//! senders and the count at the seal, the queue, where each message is, the
//! phase of each sender, of the close and of the run, the scheduled bit, the
//! runs handed out, and what the mailbox answered its queue with the model.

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
use std::{env, io, thread};

use fraktor_actor_kernel_domain::actor::Address;
use quint_connect::{runner::run_test, Config, Driver, Result, State, Step};
use serde::{Deserialize, Deserializer};

use super::queue_stops_test::{mismatch, Answer, At, CallingQueue, Stopping, WayBack};
use super::{Keeper, Mailbox};
use crate::kernel::{
  actor::{
    actor_path::{ActorPath, RootActorPath},
    actor_ref::{next_actor_ref, ActorRef},
  },
  dispatch::{
    message_queue::{BoundedQueue, MessageQueue},
    RunLimits, Throughput,
  },
  executor::NoOpBoundary,
  message::{Envelope, Message},
  sync::{Arc, SpinLockFactory, Weak},
  tests::{
    assert_all_rejected, assert_rejects_mutants_at_with_start, dilated, finishes_within, named_mbt_config, pick_value,
    rejected_as_named, run_mbt, TraceMutant,
  },
};

const SPEC: &str = "../../crates/actor/bundle/specs/mailbox_send_admission.qnt";
const SEED: &str = "0x2325";
// Enough random traces for one to end a run with a message left (#2366).
const SAMPLES: usize = 3_000;
const STEPS: usize = 16;
// A close that waited for a sender on this thread would never return, so a
// replay that runs past this fails instead of hanging the job.
const DEADLINE: Duration = Duration::from_secs(300);
const SENDERS: [&str; 2] = ["s1", "s2"];

#[derive(Clone, Debug, PartialEq, Eq)]
struct AdmissionState {
  closed: bool,
  announced: i64,
  sealed_at: i64,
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
      announced: i64,
      sealed_at: i64,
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
      | 1 => "Admitted".to_string(),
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
      | 1 => "Sealed".to_string(),
      | 2 => "Drained".to_string(),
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
      announced: spec.announced,
      sealed_at: spec.sealed_at,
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

/// What the replayed traces reached, so the test can tell that they met
/// the close from every side.
#[derive(Default)]
struct Reached {
  refused: AtomicUsize,
  drained: AtomicUsize,
  rescheduled: AtomicUsize,
  put_while_closing: AtomicUsize,
  put_ahead: AtomicUsize,
}

struct AdmissionDriver {
  reached: Arc<Reached>,
  mailbox: Arc<Mailbox<Keeper>>,
  way_back: Arc<WayBack>,
  sender: ActorRef,
  // The senders on their way, which end with the message they got back.
  on_their_way: BTreeMap<String, Stopping<Option<Envelope>>>,
  // The messages on the real queue, in the order the run would take them.
  queue: Vec<String>,
  senders: BTreeMap<String, String>,
  fate: BTreeMap<String, String>,
  closing: Option<Stopping<Vec<Envelope>>>,
  closer: String,
  sealed_at: i64,
  pending_runs: i64,
  runner: String,
}

impl Default for AdmissionDriver {
  fn default() -> Self {
    let root = RootActorPath::new(Address::new("fraktor", "mailbox-send-admission-mbt"));
    let sender = next_actor_ref(ActorPath::from_root(root), Arc::new(NoOpBoundary));
    let bounded = BoundedQueue::new(SENDERS.len(), &SpinLockFactory);
    let queue = CallingQueue::new(Arc::from(Box::new(bounded) as Box<dyn MessageQueue>));
    let way_back = Arc::clone(&queue.way_back);
    let mailbox = Arc::new(Mailbox::for_actor(
      Arc::from(Box::new(queue) as Box<dyn MessageQueue>),
      RunLimits::new(Throughput::new(5)),
      &SpinLockFactory,
      Weak::new(),
      Mailbox::<Keeper>::recording_refused_route(),
    ));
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
      closer: "Open".to_string(),
      sealed_at: 0,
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
  fn announced(&self) -> i64 {
    i64::try_from(self.mailbox.admissions.announced()).expect("a small count")
  }

  /// The real reservation of a sender or of the end of a run.
  fn reserve(&mut self) {
    if self.mailbox.reserve() {
      self.pending_runs += 1;
    }
  }

  fn set(map: &mut BTreeMap<String, String>, who: &str, value: &str) {
    map.insert(who.to_string(), value.to_string());
  }

  /// Starts the send of `who`, which stops inside the queue or gets its
  /// message back.
  fn announce(&mut self, who: String) -> Result {
    let envelope = Envelope::without_recipient(Message::new(who.clone()), self.sender.clone());
    let mailbox = Arc::clone(&self.mailbox);
    let puts_first = who == "s2";
    let sending = Stopping::start(&[At::Put, At::HasPut], move || {
      if puts_first {
        mailbox.enqueue_first(vec![envelope]).err().and_then(|mut refused| refused.pop())
      } else {
        mailbox.enqueue(envelope).err()
      }
    });
    if sending.next_stop()? == Some(At::Put) {
      Self::set(&mut self.senders, &who, "Admitted");
      self.on_their_way.insert(who, sending);
      return Ok(());
    }
    match sending.ends()? {
      | Some(refused) if named(&refused)? == who => {},
      | _ => return Err(mismatch(format!("{who} neither reached the queue nor got its message back")).into()),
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

  fn retire(&mut self, who: &str) -> Result {
    let sending = self.on_their_way.remove(who).ok_or_else(|| mismatch(format!("{who} is not on its way")))?;
    if sending.goes_on()?.is_some() || sending.ends()?.is_some() {
      return Err(mismatch(format!("{who} got its message back from the queue that took it")).into());
    }
    Self::set(&mut self.senders, who, "Reserving");
    Ok(())
  }

  fn take_message(&mut self) -> Result {
    if !self.mailbox.status.should_process_message() {
      return Err(io::Error::other("the model takes a message the status refuses").into());
    }
    let envelope = self.mailbox.queue.dequeue().ok_or_else(|| io::Error::other("the real queue is empty"))?;
    let who = named(&envelope)?;
    if self.queue.first() != Some(&who) {
      return Err(io::Error::other(format!("the real queue handed out {who} out of order")).into());
    }
    self.queue.remove(0);
    Self::set(&mut self.fate, &who, "Handled");
    Ok(())
  }

  /// Starts the close, and returns once it has left the gate.
  fn seal(&mut self) {
    self.sealed_at = self.announced();
    let mailbox = Arc::clone(&self.mailbox);
    self.closing = Some(Stopping::start(&[At::Drain], move || mailbox.close().messages));
    while !self.mailbox.admissions.is_sealed() {
      thread::yield_now();
    }
    self.mailbox.gate.with(|_| {});
    self.closer = "Sealed".to_string();
  }

  // `Mailbox::close` drains only once every sender admitted before the seal
  // has retired; until then the close is still waiting.
  fn drain(&mut self) -> Result {
    if self.announced() > 0 {
      return Ok(());
    }
    let closing = self.closing.take().ok_or_else(|| mismatch("no close is on its way".into()))?;
    for envelope in closing.ends_from(At::Drain)? {
      self.reached.drained.fetch_add(1, Ordering::Relaxed);
      Self::set(&mut self.fate, &named(&envelope)?, "DrainedOut");
    }
    self.queue.clear();
    self.closer = "Drained".to_string();
    Ok(())
  }
}

impl State<AdmissionDriver> for AdmissionState {
  fn from_driver(driver: &AdmissionDriver) -> Result<Self> {
    if driver.mailbox.number_of_messages() != driver.queue.len() {
      return Err(io::Error::other("the real queue holds another number of messages").into());
    }
    if driver.announced() > 0 && driver.closing.as_ref().is_some_and(|closing| closing.has_stopped().is_some()) {
      return Err(mismatch("the close drains while a sender is on its way".into()).into());
    }
    Ok(Self {
      closed: driver.mailbox.is_closed(),
      announced: driver.announced(),
      sealed_at: driver.sealed_at,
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

impl Driver for AdmissionDriver {
  type State = AdmissionState;

  fn config() -> Config {
    Config { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result {
    let who = || pick_value::<String>(step, "s");
    match step.action_taken.as_str() {
      | "Init" => {
        let reached = Arc::clone(&self.reached);
        *self = Self { reached, ..Self::default() };
      },
      | "Announce" => self.announce(who()?)?,
      | "Push" => self.push(&who()?)?,
      | "Retire" => self.retire(&who()?)?,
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
      | "Seal" => self.seal(),
      | "Drain" => self.drain()?,
      | other => return Err(io::Error::other(format!("unexpected mailbox send admission action `{other}`")).into()),
    }
    Ok(())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn mailbox_send_admission_mbt() {
  finishes_within(dilated(DEADLINE), "the replay of mailbox_send_admission", || {
    for run in [
      "drainTakesTheMessageOfAnAdmittedSenderTest",
      "aSenderAfterTheCloseIsRefusedUncountedTest",
      "aQueueCallsBackWhileTheCloseWaitsTest",
      "theActorPutsItsMessageFirstTest",
      "theDrainTakesWhatTheActorPutFirstTest",
      "racingSendersHandOutOneRunTest",
      "theEndOfARunReservesForTheRestTest",
    ] {
      run_test(AdmissionDriver::default(), named_mbt_config(SPEC, run, SEED))
        .unwrap_or_else(|err| panic!("{run}: {err:#}"));
    }
    let driver = AdmissionDriver::default();
    let reached = Arc::clone(&driver.reached);
    run_mbt("mailbox_send_admission_mbt", SPEC, None, SEED, SAMPLES, STEPS, driver);
    if env::var("QUINT_SEED").is_err() {
      assert!(reached.refused.load(Ordering::Relaxed) > 0, "the traces never refused a sender after the close");
      assert!(reached.drained.load(Ordering::Relaxed) > 0, "the traces never drained a message");
      assert!(reached.rescheduled.load(Ordering::Relaxed) > 0, "the traces never reserved again at the end of a run");
      let called_back = reached.put_while_closing.load(Ordering::Relaxed);
      assert!(called_back > 0, "no queue called its mailbox back while the close waited");
      assert!(reached.put_ahead.load(Ordering::Relaxed) > 0, "the actor never put its message ahead of another");
    }
  });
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
          name: "drainEarlyTest",
          from: "pure val replayMode = Normal",
          to: "pure val replayMode = DrainEarly",
          differs: |model, rust| model.closer == "Drained" && rust.closer == "Sealed" && rust.announced == 1,
        },
        "Drain",
      ),
      (
        Mutant {
          name: "skipCountTest",
          from: "pure val replayMode = Normal",
          to: "pure val replayMode = SkipCount",
          differs: |model, rust| (model.announced, rust.announced) == (0, 1),
        },
        "Announce",
      ),
      (
        Mutant {
          name: "countRefusalTest",
          from: "pure val replayMode = Normal",
          to: "pure val replayMode = CountRefusal",
          differs: |model, rust| (model.announced, rust.announced) == (1, 0),
        },
        "Announce",
      ),
      (
        Mutant {
          name: "keepQueueTest",
          from: "pure val replayMode = Normal",
          to: "pure val replayMode = KeepQueue",
          differs: |model, rust| model.queue == ["s1"] && rust.queue.is_empty(),
        },
        "Drain",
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
          name: "waitInsideTheGateTest",
          from: "pure val replayMode = Normal",
          to: "pure val replayMode = WaitInsideTheGate",
          differs: |model, rust| rust.closed && (model.answer, rust.answer) == (Answer::Never, Answer::TurnedAway),
        },
        "Push",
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
    assert_all_rejected(controls.iter().map(|(control, at)| {
      rejected_as_named(control.name, AdmissionDriver::default(), Some(*at), control.differs, |driver| {
        run_test(driver, named_mbt_config(SPEC, control.name, SEED))
      })
    }));
    assert_rejects_mutants_at_with_start(
      "mailbox_send_admission",
      SPEC,
      (SEED, SAMPLES, STEPS),
      &controls,
      |step| step.action_taken == "Init",
      AdmissionDriver::default,
    );
  });
}
