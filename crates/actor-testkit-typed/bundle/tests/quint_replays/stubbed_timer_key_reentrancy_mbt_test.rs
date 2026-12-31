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

//! Replays crates/actor-testkit-typed/bundle/specs/boundary/stubbed_timer_key_reentrancy_boundary.qnt on
//! the timers of a `BehaviorTestKit` (#3928).
//!
//! The test kit runs on a thread of its own. One call has up to two lookups, as in Pekko: the first one reads,
//! and `+=` or `-=` is the second one. `Eq` of the timer keys holds the thread at the first comparison of each
//! of them. The replay then has `Eq` call the same timers, or lets it answer. It stops at the first action after
//! which the test kit neither rests nor compares in time.

use std::{
  collections::{BTreeMap, BTreeSet},
  fmt,
  hash::{Hash, Hasher},
  io,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc, Mutex, PoisonError,
  },
  thread::{self, JoinHandle},
  time::Duration,
};

use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors},
  timer::{TimerKey, TimerScheduler},
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{
  behavior_test_kit::{
    effect::{Effect, TimerScheduled},
    BehaviorTestKit,
  },
  TestKitSettings,
};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::walks::{Recorder, Walks};

const SPEC: &str = "specs/boundary/stubbed_timer_key_reentrancy_boundary.qnt";
const MAIN: &str = "stubbed_timer_key_reentrancy_boundary";
const SEED: &str = "0x3928";
/// The random walks of the replay, and the steps of each.
const WALKS: (usize, usize) = (100, 12);

const DELAY: Duration = Duration::from_secs(1);
const KEYS: [&str; 2] = ["First", "Second"];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
enum Phase {
  Rests,
  Comparing,
  Hangs,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Answer {
  NotAsked,
  Active,
  Inactive,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
enum Record {
  Scheduled { key: String, number: u32, overriding: bool },
  Cancelled(String),
}

/// What the replay sees. The test reads the effects and the messages when the behavior rests, so they are
/// empty until then.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(from = "SpecVariables")]
struct Observed {
  phase: Phase,
  /// Which of [`KEYS`] have a timer.
  active: [bool; 2],
  answer: Answer,
  /// How many calls of `Eq` have returned.
  returned: u32,
  records: Vec<Record>,
  sent: Vec<u32>,
}

impl Observed {
  fn at_rest_only(mut self) -> Self {
    if self.phase != Phase::Rests {
      self.records.clear();
      self.sent.clear();
    }
    self
  }
}

/// A value of a sum type of the spec, by its name.
#[derive(Deserialize)]
struct Tagged {
  tag: String,
}

#[derive(Deserialize)]
struct SpecTimer {
  number: u32,
}

#[derive(Deserialize)]
struct SpecTimers {
  first: SpecTimer,
  second: SpecTimer,
}

#[derive(Deserialize)]
#[serde(tag = "tag", content = "value")]
enum SpecRecord {
  Scheduled { key: Tagged, number: u32, overriding: bool },
  Cancelled(Tagged),
}

#[derive(Deserialize)]
struct SpecContract {
  timers: SpecTimers,
  records: Vec<SpecRecord>,
  sent: Vec<u32>,
  returned: u32,
}

#[derive(Deserialize)]
struct SpecState {
  phase: Tagged,
  answer: Answer,
  seen: SpecContract,
}

#[derive(Deserialize)]
struct SpecVariables {
  state: SpecState,
}

impl From<SpecVariables> for Observed {
  fn from(SpecVariables { state }: SpecVariables) -> Self {
    let phase = match state.phase.tag.as_str() {
      | "Rests" => Phase::Rests,
      | "Comparing" => Phase::Comparing,
      | "Hangs" => Phase::Hangs,
      | other => panic!("the spec has no phase `{other}`"),
    };
    let SpecTimers { first, second } = state.seen.timers;
    let records = state.seen.records.into_iter().map(|record| match record {
      | SpecRecord::Scheduled { key, number, overriding } => Record::Scheduled { key: key.tag, number, overriding },
      | SpecRecord::Cancelled(key) => Record::Cancelled(key.tag),
    });
    Self {
      phase,
      active: [first.number != 0, second.number != 0],
      answer: state.answer,
      returned: state.seen.returned,
      records: records.collect(),
      sent: state.seen.sent,
    }
    .at_rest_only()
  }
}

/// A call to the timers. A start has the number of its timer.
#[derive(Clone, Copy, Debug)]
enum Call {
  Start(&'static str, u32),
  Repeat(&'static str, u32),
  Cancel(&'static str),
  Ask(&'static str),
  CancelAll,
}

/// What the test does with the test kit.
enum Order {
  Run(Call),
  /// Runs the send action of the last effect of the key.
  Send(&'static str),
}

#[derive(Clone, Debug)]
enum Command {
  Use(Call),
  Due(u32),
}

/// The comparisons of one lookup so far.
struct Lookup {
  /// The number of the last start when the lookup began.
  last: u32,
  /// The names that it has been compared with. A map has each of them once.
  compared: Vec<&'static str>,
  /// The last comparison has found the timer.
  found: bool,
}

/// What the behavior, `Eq` of the keys and the replay share.
struct Shared {
  timers: Option<TimerScheduler<Command>>,
  seen: Observed,
  /// The number of the last start.
  last: u32,
  /// `Eq` holds the lookups of the running call. It never holds those of a call that it makes itself.
  holds: bool,
  lookup: Option<Lookup>,
}

/// Tells the replay where the test kit stands, and `Eq` how to go on.
#[derive(Clone)]
struct Journal {
  shared: Arc<Mutex<Shared>>,
  stands: Sender<Phase>,
  /// What `Eq` calls next, or `None` when it is to answer.
  next: Arc<Mutex<Receiver<Option<Call>>>>,
}

impl Journal {
  fn with<R>(&self, change: impl FnOnce(&mut Shared) -> R) -> R {
    change(&mut self.shared.lock().unwrap_or_else(PoisonError::into_inner))
  }

  fn key(&self, name: &'static str, number: u32) -> TimerKey {
    TimerKey::new(HeldKey { name, number, journal: self.clone() })
  }

  fn timers(&self) -> TimerScheduler<Command> {
    self.with(|shared| shared.timers.clone()).expect("the behavior has started")
  }

  fn make(&self, call: Call) {
    let timers = self.timers();
    match call {
      | Call::Start(key, number) => {
        self.with(|shared| shared.last = number);
        timers
          .start_single_timer(self.key(key, number), Command::Due(number), DELAY)
          .expect("the test kit takes the timer");
      },
      | Call::Repeat(key, number) => {
        self.with(|shared| shared.last = number);
        timers
          .start_timer_with_fixed_delay(self.key(key, number), Command::Due(number), DELAY)
          .expect("the test kit takes the timer");
      },
      | Call::Cancel(key) => timers.cancel(self.key(key, 0)),
      | Call::Ask(key) => {
        let answer = if timers.is_timer_active(self.key(key, 0)) { Answer::Active } else { Answer::Inactive };
        self.with(|shared| shared.seen.answer = answer);
      },
      | Call::CancelAll => timers.cancel_all(),
    }
  }

  /// Looks at the timers. No lookup is held here.
  fn look(&self) {
    let timers = self.timers();
    let active = KEYS.map(|key| timers.is_timer_active(self.key(key, 0)));
    self.with(|shared| shared.seen.active = active);
  }

  /// Whether a comparison with `timer` begins another lookup of the running call.
  ///
  /// It does when the last lookup was over. That one was over when it had found its timer, or had compared all of
  /// its map. In that case the next map begins with a name that the last one had, or with a key that `Eq` has
  /// put there since.
  fn begins_a_lookup(&self, timer: &HeldKey) -> bool {
    self.with(|shared| {
      let goes_on = shared
        .lookup
        .as_ref()
        .is_some_and(|lookup| !lookup.found && timer.number <= lookup.last && !lookup.compared.contains(&timer.name));
      if !shared.holds || goes_on {
        return false;
      }
      shared.lookup = Some(Lookup { last: shared.last, compared: Vec::new(), found: false });
      true
    })
  }

  fn has_compared(&self, name: &'static str, found: bool) {
    self.with(|shared| {
      if let Some(lookup) = shared.lookup.as_mut().filter(|_| shared.holds) {
        lookup.compared.push(name);
        lookup.found = found;
      }
    });
  }

  /// Holds the lookup, and makes the calls of the replay until it lets `Eq` answer.
  fn hold(&self) {
    let next = self.next.lock().unwrap_or_else(PoisonError::into_inner);
    loop {
      // Both ends are gone when the walk is over.
      if self.stands.send(Phase::Comparing).is_err() {
        return;
      }
      let Ok(Some(call)) = next.recv() else { return };
      self.with(|shared| shared.holds = false);
      self.make(call);
      self.look();
      self.with(|shared| {
        shared.holds = true;
        shared.seen.returned += 1;
      });
    }
  }

  fn behavior(self) -> Behavior<Command> {
    Behaviors::with_timers(move |timers: TimerScheduler<Command>| {
      self.with(|shared| shared.timers = Some(timers));
      let journal = self.clone();
      Behaviors::receive_message(move |command: Command| {
        match command {
          | Command::Use(call) => journal.make(call),
          | Command::Due(number) => panic!("the test runs no timer, but {number} is due"),
        }
        Behaviors::same()
      })
    })
  }

  /// Runs the test kit until the walk is over.
  fn serve(&self, orders: &Receiver<Order>) {
    let mut kit = BehaviorTestKit::new(self.clone().behavior());
    let mut effects: BTreeMap<String, TimerScheduled<Command>> = BTreeMap::new();
    while let Ok(order) = orders.recv() {
      self.with(|shared| {
        shared.holds = true;
        shared.lookup = None;
      });
      match order {
        | Order::Run(call) => kit.run(Command::Use(call)),
        | Order::Send(key) => effects.get(key).expect("the key has been started").send(),
      }
      self.with(|shared| shared.holds = false);
      self.look();
      for effect in kit.retrieve_all_effects() {
        let record = match effect {
          | Effect::TimerScheduled(timer) => {
            let (key, overriding, number) = (timer.key().to_string(), timer.overriding(), number_of(timer.msg()));
            effects.insert(key.clone(), timer);
            Record::Scheduled { key, number, overriding }
          },
          | Effect::TimerCancelled(key) => Record::Cancelled(key.to_string()),
          | other => panic!("a timer records no effect like {other:?}"),
        };
        self.with(|shared| shared.seen.records.push(record));
      }
      let sent = kit.self_inbox().receive_all();
      self.with(|shared| shared.seen.sent.extend(sent.iter().map(number_of)));
      if self.stands.send(Phase::Rests).is_err() {
        return;
      }
    }
  }
}

fn number_of(message: &Command) -> u32 {
  match message {
    | Command::Due(number) => *number,
    | Command::Use(call) => panic!("{call:?} is no message of a timer"),
  }
}

/// A key that is equal to a key of the same name. `number` is the one of the start that made it, or 0.
struct HeldKey {
  name: &'static str,
  number: u32,
  journal: Journal,
}

impl PartialEq for HeldKey {
  /// The timers compare the key that is looked up with the key of a timer.
  fn eq(&self, timer: &Self) -> bool {
    if self.journal.begins_a_lookup(timer) {
      self.journal.hold();
    }
    let equal = self.name == timer.name;
    self.journal.has_compared(timer.name, equal);
    equal
  }
}

impl Eq for HeldKey {}

impl Hash for HeldKey {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.name.hash(state);
  }
}

impl fmt::Debug for HeldKey {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.name)
  }
}

/// A test kit on its thread.
struct Running {
  shared: Arc<Mutex<Shared>>,
  orders: Option<Sender<Order>>,
  next: Option<Sender<Option<Call>>>,
  stands: Receiver<Phase>,
  thread: Option<JoinHandle<()>>,
  /// The number of the next timer.
  number: u32,
}

impl Running {
  fn start() -> Self {
    let ((orders, ordered), (stand, stands), (next, going_on)) = (channel(), channel(), channel());
    let seen = Observed {
      phase: Phase::Rests,
      active: [false; 2],
      answer: Answer::NotAsked,
      returned: 0,
      records: Vec::new(),
      sent: Vec::new(),
    };
    let shared = Arc::new(Mutex::new(Shared { timers: None, seen, last: 0, holds: false, lookup: None }));
    let journal = Journal { shared: shared.clone(), stands: stand, next: Arc::new(Mutex::new(going_on)) };
    let thread = thread::spawn(move || journal.serve(&ordered));
    Self { shared, orders: Some(orders), next: Some(next), stands, thread: Some(thread), number: 1 }
  }

  fn with<R>(&self, change: impl FnOnce(&mut Shared) -> R) -> R {
    change(&mut self.shared.lock().unwrap_or_else(PoisonError::into_inner))
  }

  /// Waits until the test kit rests, or stands in `Eq`.
  fn wait(&self) -> Result {
    let limit = TestKitSettings::new().dilated(Duration::from_secs(5));
    let phase = self.stands.recv_timeout(limit).unwrap_or(Phase::Hangs);
    self.with(|shared| shared.seen.phase = phase);
    if phase == Phase::Hangs {
      return Err(io::Error::other("the call waits for itself: the test kit neither rests nor compares a key").into());
    }
    Ok(())
  }

  fn order(&self, order: Order) -> Result {
    self
      .orders
      .as_ref()
      .expect("the walk goes on")
      .send(order)
      .map_err(|_| io::Error::other("the test kit is gone"))?;
    self.wait()
  }

  /// Lets `Eq` make `call`, or answer.
  fn go_on(&self, call: Option<Call>) -> Result {
    if self.with(|shared| shared.seen.phase) != Phase::Comparing {
      return Err(io::Error::other("no key is being compared").into());
    }
    self.next.as_ref().expect("the walk goes on").send(call).map_err(|_| io::Error::other("the test kit is gone"))?;
    self.wait()
  }

  /// The call that the action `name` stands for, or `None` for an action of another kind.
  fn call_of(&mut self, name: &str) -> Option<Call> {
    let key = KEYS.into_iter().find(|key| name.ends_with(key))?;
    let call = name.strip_suffix(key)?;
    match call.strip_prefix("reenter").unwrap_or(call) {
      | "start" | "Start" => Some(Call::Start(key, self.count())),
      | "repeat" => Some(Call::Repeat(key, self.count())),
      | "cancel" | "Cancel" => Some(Call::Cancel(key)),
      | "ask" | "Ask" => Some(Call::Ask(key)),
      | _ => None,
    }
  }

  fn take(&mut self, action: &str) -> Result {
    match action {
      // The real test kit does in place of a broken step what the correct one does.
      | "finish"
      | "mutantFinishReadsTheMapOfNow"
      | "mutantUpdateReplacesTheKey"
      | "mutantStartRecordsAheadOfInner"
      | "mutantCancelRecordsBehindInner" => self.go_on(None),
      | "mutantReentrantCallHangs" => self.go_on(Some(Call::Ask(KEYS[0]))),
      | "cancelAll" => self.order(Order::Run(Call::CancelAll)),
      | "sendFirst" => self.order(Order::Send(KEYS[0])),
      | "sendSecond" => self.order(Order::Send(KEYS[1])),
      | other => match self.call_of(other) {
        | Some(call) if other.starts_with("reenter") => self.go_on(Some(call)),
        | Some(call) => self.order(Order::Run(call)),
        | None => Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
      },
    }
  }

  fn count(&mut self) -> u32 {
    self.number += 1;
    self.number - 1
  }
}

impl Drop for Running {
  fn drop(&mut self) {
    // A thread that waits for itself never ends.
    if self.with(|shared| shared.seen.phase) == Phase::Hangs {
      return;
    }
    drop((self.next.take(), self.orders.take()));
    if let Some(thread) = self.thread.take() {
      let ended = thread.join();
      assert!(ended.is_ok() || thread::panicking(), "the thread of the test kit panicked");
    }
    // The timers hold the keys, and the keys the timers.
    let timers = self.with(|shared| shared.timers.take());
    drop(timers);
  }
}

#[derive(Default)]
struct Timers {
  running: Option<Running>,
}

impl State<Timers> for Observed {
  fn from_driver(driver: &Timers) -> Result<Self> {
    let running = driver.running.as_ref().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    Ok(running.with(|shared| shared.seen.clone()).at_rest_only())
  }
}

impl ReplayDriver for Timers {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => {
        self.running = Some(Running::start());
        Ok(())
      },
      | action => self.running.as_mut().ok_or_else(|| io::Error::other("a walk starts with `init`"))?.take(action),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Timers {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Replays `samples` walks of `steps` steps each, which `step` of the spec chooses.
fn replay(step: &str, (samples, steps): (usize, usize), mode: ReplayMode) -> Walks {
  let (recorder, walks) = Recorder::over(Timers::default());
  let config = Config {
    test_name: format!("stubbed_timer_key_reentrancy {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_owned(),
      main: Some(MAIN.to_owned()),
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: SEED.to_owned(),
    },
  };
  let outcome = if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, recorder)
  } else {
    run_test(recorder, config)
  };
  walks.finish(outcome)
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

fn assert_matches_the_model(mode: ReplayMode) {
  let walks = replay("step", WALKS, mode);
  assert_eq!(walks.divergences, BTreeSet::new(), "the timers part from the spec");
  let expected = [
    "init",
    "startFirst",
    "startSecond",
    "repeatFirst",
    "cancelFirst",
    "cancelSecond",
    "askFirst",
    "askSecond",
    "sendFirst",
    "sendSecond",
    "cancelAll",
    "reenterStartFirst",
    "reenterStartSecond",
    "reenterCancelFirst",
    "reenterCancelSecond",
    "reenterAskFirst",
    "reenterAskSecond",
    "finish",
  ];
  assert_eq!(walks.actions, expected.map(str::to_owned).into(), "the walks take every action");
  // What `Eq` changes while a map is about to be written back is lost, as in Pekko. Each walk has a call from
  // `Eq` in the second lookup, and ends with the effects of `cancel_all`, which name the timers that are left.
  for (walk, steps, inner) in [
    ("stepUpdateOverwrites", 7, "reenterCancelSecond"),
    ("stepCancelOverwrites", 7, "reenterStartSecond"),
    ("stepSendOverwrites", 9, "reenterStartSecond"),
  ] {
    let overwritten = replay(walk, (1, steps), mode);
    assert_eq!(overwritten.divergences, BTreeSet::new(), "`{walk}` parts from the spec");
    for action in [inner, "cancelAll"] {
      assert!(overwritten.actions.contains(action), "`{walk}` takes no `{action}`: {:?}", overwritten.actions);
    }
  }
}

/// Each broken step parts from the timers in the one place where its rule shows.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  let cases: [(&str, usize, &str, &[&str]); 9] = [
    ("mutantStepReentrantCallHangs", 3, "mutantReentrantCallHangs", &["answer", "phase", "returned"]),
    ("mutantStepUpdateKeepsInnerChange", 5, "mutantFinishReadsTheMapOfNow", &["active"]),
    ("mutantStepRemovalKeepsInnerChange", 5, "mutantFinishReadsTheMapOfNow", &["active"]),
    ("mutantStepAnswerSeesInnerCalls", 4, "mutantFinishReadsTheMapOfNow", &["answer"]),
    // Nothing is left to compare, so the start is over. It has overridden a timer, or none.
    ("mutantStepStartSeesInnerCalls", 4, "mutantFinishReadsTheMapOfNow", &["records"]),
    ("mutantStepSendSeesInnerCalls", 7, "mutantFinishReadsTheMapOfNow", &["sent"]),
    // The key object in the map shows when the send action has to compare it, and stands in `Eq`.
    ("mutantStepUpdateReplacesTheKey", 5, "sendFirst", &["active", "phase", "records", "sent"]),
    ("mutantStepStartRecordsAheadOfInner", 5, "mutantStartRecordsAheadOfInner", &["records"]),
    ("mutantStepCancelRecordsBehindInner", 5, "mutantCancelRecordsBehindInner", &["records"]),
  ];
  for (walk, steps, action, fields) in cases {
    let expected = (action.to_owned(), fields.iter().map(|field| (*field).to_owned()).collect());
    let divergences = replay(walk, (1, steps), mode).divergences;
    assert_eq!(divergences, BTreeSet::from([expected]), "`{walk}` parts where its rule is broken");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stubbed_timer_key_reentrancy_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stubbed_timer_key_reentrancy_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
}

#[test]
fn stubbed_timer_key_reentrancy_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn stubbed_timer_key_reentrancy_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}
