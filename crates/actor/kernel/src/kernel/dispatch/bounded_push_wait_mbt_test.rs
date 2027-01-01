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

//! The wait of a sender on a full bounded mailbox (#1223), and model-based
//! tests that replay `specs/bounded_push_wait.qnt` traces against a real
//! mailbox and a real [`BlockingBoundedQueue`] via `quint-connect`.
//!
//! Every offer goes through `Mailbox::offer`, every close through
//! [`Mailbox::close`], and every dequeue through the queue. A waiting sender
//! is put among the queue's waiters with a signal that records whether it was
//! raised, in place of the host's signal it would sleep on: the driver keeps
//! where each sender is in its wait (`Gap`, `Blocked`, `Retrying`) as the
//! model keeps it, and moves it on the answers of the gate and the queue. The
//! model's wake-up count (`epoch`) is compared through what it means for each
//! blocked sender: whether it was woken since it blocked.

use crate::kernel::tests::dilated;
use alloc::{
  boxed::Box,
  collections::{BTreeMap, VecDeque},
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::time::Duration;
use std::thread;

use fraktor_actor_port::WakeSignal;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use portable_atomic::{AtomicBool, Ordering};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::{Deserialize, Deserializer};

use super::{Keeper, Mailbox};
use crate::kernel::dispatch::mailbox::offer::Offer;
use crate::kernel::{
  actor::actor_path::{ActorPath, RootActorPath},
  actor::actor_ref::next_actor_ref,
  actor::dispatch_settings::PushTimeout,
  dispatch::{
    message_queue::{BlockingBoundedQueue, MessageQueue, PushWaitDecision, RoomSignal},
    RunLimits, Throughput,
  },
  executor::FunctionBoundary,
  message::{Envelope, Message},
  sync::{Arc, SpinLockFactory},
  tests::{assert_rejects_mutants_with_start, pick_value, run_mbt, TraceMutant},
};
use fraktor_actor_domain::actor::Address;

use core::result;
use std::io;
const SPEC: &str = "../../crates/actor/kernel/specs/impl/bounded_push_wait_impl.qnt";
const SEED: &str = "0x1223";
const SAMPLES: usize = 300;
const STEPS: usize = 20;
const CAPACITY: usize = 1;
const SENDERS: [&str; 3] = ["a", "b", "c"];
const LONG: Duration = Duration::from_secs(30);
const SETTLE: Duration = Duration::from_millis(50);

fn envelope(sender: &'static str) -> Envelope {
  let root = RootActorPath::new(Address::new("fraktor", "bounded-push-wait"));
  let actor = next_actor_ref(ActorPath::from_root(root), Arc::new(FunctionBoundary::ignoring()));
  Envelope::new(actor.clone(), Message::new(sender), actor)
}

fn name(envelope: &Envelope) -> String {
  envelope.message().downcast_ref::<&'static str>().expect("a sender name").to_string()
}

fn bounded_mailbox(push_time_out: Duration) -> (Arc<BlockingBoundedQueue>, Arc<Mailbox<Keeper>>) {
  let queue = Arc::new(BlockingBoundedQueue::new(CAPACITY, push_time_out, &SpinLockFactory));
  let as_queue: Arc<dyn MessageQueue> = queue.clone();
  let mailbox = Arc::new(Mailbox::new(Keeper::default(), as_queue, RunLimits::new(Throughput::new(5))));
  (queue, mailbox)
}

type WaitingSender = thread::JoinHandle<Option<String>>;

// A full mailbox, and b's send to it waiting on a thread of its own. The send
// answers the name of the envelope it got back, if it got one back.
fn full_mailbox_with_sender_waiting() -> (Arc<BlockingBoundedQueue>, Arc<Mailbox<Keeper>>, WaitingSender) {
  let (queue, mailbox) = bounded_mailbox(LONG);
  assert!(mailbox.enqueue(envelope("a")).is_ok(), "the first envelope fits");
  let sender = {
    let mailbox = Arc::clone(&mailbox);
    thread::spawn(move || mailbox.enqueue(envelope("b")).err().map(|refused| name(&refused.into_one())))
  };
  thread::sleep(dilated(SETTLE));
  (queue, mailbox, sender)
}

#[test]
fn a_sender_waiting_on_a_full_mailbox_gets_in_once_the_consumer_made_room() {
  let (queue, _mailbox, sender) = full_mailbox_with_sender_waiting();
  assert_eq!(queue.dequeue().as_ref().map(name).as_deref(), Some("a"));
  assert_eq!(sender.join().expect("the sender returns"), None, "the woken sender's envelope is queued");
  assert_eq!(queue.dequeue().as_ref().map(name).as_deref(), Some("b"));
}

#[test]
fn a_sender_waiting_on_a_full_mailbox_is_turned_away_once_it_closes() {
  let (queue, mailbox, sender) = full_mailbox_with_sender_waiting();
  let drained = mailbox.close();
  assert_eq!(drained.messages.iter().map(name).collect::<Vec<_>>(), ["a"]);
  assert_eq!(sender.join().expect("the sender returns").as_deref(), Some("b"), "the closed gate turned b away");
  assert_eq!(queue.number_of_messages(), 0, "nothing is queued in a closed mailbox");
}

#[test]
fn a_sender_on_a_full_mailbox_gets_the_envelope_back_once_its_push_time_out_passed() {
  let (_queue, mailbox) = bounded_mailbox(Duration::from_millis(50));
  assert!(mailbox.enqueue(envelope("a")).is_ok(), "the first envelope fits");
  let refused = mailbox.enqueue(envelope("b")).expect_err("the push time-out passed").into_one();
  assert_eq!(name(&refused), "b");
}

/// A signal that records whether it was raised, in place of the host's.
struct Recorded(Arc<AtomicBool>);

impl WakeSignal for Recorded {
  fn notify(&self) {
    self.0.store(true, Ordering::SeqCst);
  }

  fn wait(&self, _max: Duration) -> bool {
    self.0.swap(false, Ordering::SeqCst)
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum TimeoutKind {
  Immediate,
  Finite,
  Infinite,
}

impl TimeoutKind {
  fn to_push_timeout(self) -> PushTimeout {
    match self {
      | Self::Immediate => PushTimeout::Immediate,
      | Self::Finite => PushTimeout::Finite(LONG),
      | Self::Infinite => PushTimeout::Infinite,
    }
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Phase {
  Idle,
  Gap,
  Blocked,
  Retrying,
  Done,
}

/// Where a sender is, and, for a blocked one, whether it was woken.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Where {
  phase: Phase,
  woken: bool,
}

#[derive(Debug, PartialEq, Eq)]
struct PushWaitState {
  queue: Vec<String>,
  closed: bool,
  senders: BTreeMap<String, Where>,
  delivered: Vec<String>,
  dead: Vec<String>,
}

impl<'de> Deserialize<'de> for PushWaitState {
  fn deserialize<D>(deserializer: D) -> result::Result<Self, D::Error>
  where
    D: Deserializer<'de>,
  {
    #[derive(Deserialize)]
    struct Sender {
      phase: Phase,
      epoch: i64,
    }
    #[derive(Deserialize)]
    struct Spec {
      queue: Vec<String>,
      closed: bool,
      epoch: i64,
      senders: BTreeMap<String, Sender>,
      delivered: Vec<String>,
      dead: Vec<String>,
    }
    let spec = Spec::deserialize(deserializer)?;
    let senders = spec
      .senders
      .into_iter()
      .map(|(who, sender)| {
        let woken = sender.phase == Phase::Blocked && sender.epoch != spec.epoch;
        (who, Where { phase: sender.phase, woken })
      })
      .collect();
    Ok(Self { queue: spec.queue, closed: spec.closed, senders, delivered: spec.delivered, dead: spec.dead })
  }
}

struct Waiting {
  phase: Phase,
  // The envelope the gate handed back as full, which the sender offers again.
  envelope: Option<Envelope>,
  signal: Option<(RoomSignal, Arc<AtomicBool>)>,
}

impl Waiting {
  fn woken(&self) -> bool {
    self.phase == Phase::Blocked && self.signal.as_ref().is_some_and(|(_, raised)| raised.load(Ordering::SeqCst))
  }
}

struct PushWaitDriver {
  timeout: PushTimeout,
  queue: Arc<BlockingBoundedQueue>,
  mailbox: Arc<Mailbox<Keeper>>,
  // What the queue holds, oldest first, as the driver saw it go in and out.
  queued: VecDeque<String>,
  senders: BTreeMap<String, Waiting>,
  delivered: Vec<String>,
  dead: Vec<String>,
}

impl PushWaitDriver {
  fn with_timeout(timeout: PushTimeout) -> Self {
    let queue = Arc::new(BlockingBoundedQueue::with_push_timeout(CAPACITY, timeout, &SpinLockFactory));
    let as_queue: Arc<dyn MessageQueue> = queue.clone();
    let mailbox = Arc::new(Mailbox::new(Keeper::default(), as_queue, RunLimits::new(Throughput::new(5))));
    let senders = SENDERS
      .iter()
      .map(|w| ((*w).to_string(), Waiting { phase: Phase::Idle, envelope: None, signal: None }))
      .collect();
    Self { timeout, queue, mailbox, queued: VecDeque::new(), senders, delivered: Vec::new(), dead: Vec::new() }
  }
}

impl Default for PushWaitDriver {
  fn default() -> Self {
    Self::with_timeout(PushTimeout::Finite(LONG))
  }
}

fn mismatch(message: String) -> io::Error {
  io::Error::other(message)
}

impl PushWaitDriver {
  fn sender(&mut self, who: &str) -> Result<&mut Waiting> {
    Ok(self.senders.get_mut(who).ok_or_else(|| mismatch(format!("unknown sender {who}")))?)
  }

  fn offer(&mut self, who: &str) -> Result {
    let held = self.sender(who)?.envelope.take();
    let envelope = match held {
      | Some(envelope) => envelope,
      | None => {
        envelope(SENDERS.iter().copied().find(|w| *w == who).ok_or_else(|| mismatch(format!("unknown sender {who}")))?)
      },
    };
    let offered = name(&envelope);
    let (next, kept) = match self.mailbox.offer(envelope, |_| false).0 {
      | Offer::Accepted => {
        self.queued.push_back(offered);
        (Phase::Done, None)
      },
      | Offer::Closed(refused) => {
        self.dead.push(name(&refused));
        (Phase::Done, None)
      },
      | Offer::LateDrained(late) => {
        for refused in late {
          self.dead.push(name(&refused));
        }
        (Phase::Done, None)
      },
      | Offer::Full(refused) => (Phase::Gap, Some(refused)),
      | Offer::Repointed(_) | Offer::TimedOut(_) => {
        return Err(mismatch("a bounded mailbox has no unstarted queue".to_string()).into());
      },
    };
    let sender = self.sender(who)?;
    sender.phase = next;
    sender.envelope = kept;
    Ok(())
  }

  // A sender that leaves its wait goes back to the gate with its envelope.
  fn back_to_the_gate(&mut self, who: &str) -> Result {
    self.stop_waiting(who)?;
    self.sender(who)?.phase = Phase::Retrying;
    Ok(())
  }

  fn stop_waiting(&mut self, who: &str) -> Result {
    if let Some((signal, _)) = self.sender(who)?.signal.take() {
      self.queue.stop_waiting(&signal);
    }
    Ok(())
  }

  // Outside the gate, the sender looks for room under the queue's own lock,
  // or is put among its waiters with a fresh signal if the PushTimeout allows waiting.
  fn look_for_room(&mut self, who: &str) -> Result {
    let has_room = self.queue.number_of_messages() < CAPACITY;
    match PushWaitDecision::decide(CAPACITY, has_room, self.timeout, Duration::ZERO, true, Duration::from_secs(1)) {
      | PushWaitDecision::RetryNow => {
        self.sender(who)?.phase = Phase::Retrying;
        return Ok(());
      },
      | PushWaitDecision::GiveUp => {
        return Ok(());
      },
      | PushWaitDecision::Sleep(_) => {},
    }
    let raised = Arc::new(AtomicBool::new(false));
    let signal: RoomSignal = Arc::new(Box::new(Recorded(Arc::clone(&raised))));
    let blocked = self.queue.wait_on(&signal);
    let sender = self.sender(who)?;
    if blocked {
      sender.phase = Phase::Blocked;
      sender.signal = Some((signal, raised));
    } else {
      sender.phase = Phase::Retrying;
    }
    Ok(())
  }

  fn dequeue(&mut self) -> Result {
    let taken = self.queue.dequeue().ok_or_else(|| mismatch("dequeue on an empty queue".into()))?;
    let taken = name(&taken);
    if self.queued.pop_front().as_ref() != Some(&taken) {
      return Err(mismatch(format!("the queue handed out {taken} out of order")).into());
    }
    self.delivered.push(taken);
    Ok(())
  }

  fn close(&mut self) -> Result {
    let drained: Vec<String> = self.mailbox.close().messages.iter().map(name).collect();
    if drained.iter().ne(self.queued.iter()) {
      return Err(mismatch(format!("closing drained {drained:?}, not {:?}", self.queued)).into());
    }
    self.queued.clear();
    self.dead.extend(drained);
    Ok(())
  }
}

impl State<PushWaitDriver> for PushWaitState {
  fn from_driver(driver: &PushWaitDriver) -> Result<Self> {
    if driver.queue.number_of_messages() != driver.queued.len() {
      return Err(
        mismatch(format!(
          "the queue holds {} envelopes, not {}",
          driver.queue.number_of_messages(),
          driver.queued.len()
        ))
        .into(),
      );
    }
    let senders = driver
      .senders
      .iter()
      .map(|(who, waiting)| (who.clone(), Where { phase: waiting.phase, woken: waiting.woken() }))
      .collect();
    Ok(Self {
      queue: driver.queued.iter().cloned().collect(),
      closed: driver.mailbox.is_closed(),
      senders,
      delivered: driver.delivered.clone(),
      dead: driver.dead.clone(),
    })
  }
}

impl ReplayDriver for PushWaitDriver {
  type State = PushWaitState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &["s"], ..Config::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let who = || pick_value::<String>(step, "who");
    match step.action_taken() {
      | "init" | "step" => {
        let timeout = pick_value::<TimeoutKind>(step, "timeout")?.to_push_timeout();
        *self = Self::with_timeout(timeout);
      },
      | "offer" => self.offer(&who()?)?,
      | "enterWait" => {
        let who = who()?;
        if self.sender(&who)?.phase != Phase::Gap {
          return Err(mismatch(format!("{who} waits without having been refused")).into());
        }
        self.look_for_room(&who)?;
      },
      | "wake" => {
        let who = who()?;
        if !self.sender(&who)?.woken() {
          return Err(mismatch(format!("{who} woke without a wake-up")).into());
        }
        self.back_to_the_gate(&who)?;
      },
      | "sleepEnds" => {
        let who = who()?;
        if self.sender(&who)?.phase != Phase::Blocked {
          return Err(mismatch(format!("{who} slept without waiting")).into());
        }
        self.back_to_the_gate(&who)?;
      },
      | "timeOut" => {
        let who = who()?;
        let full = self.queue.number_of_messages() >= CAPACITY;
        if self.sender(&who)?.phase != Phase::Gap || !full {
          return Err(mismatch(format!("{who} timed out with room or while waiting")).into());
        }
        if matches!(
          PushWaitDecision::decide(CAPACITY, !full, self.timeout, LONG, true, Duration::from_secs(1)),
          PushWaitDecision::GiveUp
        ) {
          let sender = self.sender(&who)?;
          sender.phase = Phase::Done;
          let refused = sender.envelope.take().ok_or_else(|| mismatch(format!("{who} holds no envelope")))?;
          self.dead.push(name(&refused));
        }
      },
      | "dequeue" => self.dequeue()?,
      | "close" => self.close()?,
      | action => return Err(mismatch(format!("unexpected action `{action}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for PushWaitDriver {
  type State = PushWaitState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn bounded_push_wait_matches_quint_spec() {
  run_mbt("bounded_push_wait_matches_quint_spec", SPEC, None, SEED, SAMPLES, STEPS, PushWaitDriver::default());
}

// Negative controls: each mutant starts the model in one of the mistakes the
// spec names, and the real gate and queue reject its traces.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn bounded_push_wait_rejects_each_mutant() {
  assert_rejects_mutants_with_start(
    "bounded_push_wait_matches_quint_spec",
    SPEC,
    (SEED, SAMPLES, STEPS),
    &[
      // A woken sender offers again without looking at the closed bit.
      TraceMutant {
        name: "late-enqueue",
        from: "action init = initWith(Normal)",
        to: "action init = initWith(LateEnqueue)",
        differs: |model: &PushWaitState, rust: &PushWaitState| model.queue != rust.queue,
      },
      // Closing drains the queue but wakes no waiting sender.
      TraceMutant {
        name: "close-no-wake",
        from: "action init = initWith(Normal)",
        to: "action init = initWith(CloseNoWake)",
        differs: |model: &PushWaitState, rust: &PushWaitState| model.senders != rust.senders,
      },
      // pushTimeOut = 0 wrongly blocks when the queue is full.
      TraceMutant {
        name: "immediate-waits",
        from: "action init = initWith(Normal)",
        to: "action init = initImmediateWaits",
        differs: |model: &PushWaitState, rust: &PushWaitState| model.senders != rust.senders,
      },
      // Negative pushTimeOut wrongly times out when the queue is full.
      TraceMutant {
        name: "infinite-times-out",
        from: "action init = initWith(Normal)",
        to: "action init = initInfiniteTimesOut",
        differs: |model: &PushWaitState, rust: &PushWaitState| model.dead != rust.dead,
      },
    ],
    |step| matches!(step.action_taken(), "init" | "step"),
    PushWaitDriver::default,
  );
}
