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
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `adapter_creation.qnt` against `ActorSystem::cached_adapter`.
//!
//! Each of the model's contexts is a thread that shares one classic system. A
//! thread stops inside the creation, when it asks its execution host for a
//! signal, and when it sleeps on it, so the trace decides who comes first.
//! After each step the driver compares what each context does and got, how
//! often an adapter was created, and which signals are raised.

mod support {
  mod first_difference;

  pub(super) use first_difference::{Difference, WatchedDriver};
}

use std::sync::LazyLock;
use std::time::Instant;
use std::{
  cell::{Cell, RefCell},
  collections::{BTreeMap, BTreeSet, VecDeque},
  env, io,
  panic::{self, AssertUnwindSafe},
  rc::Rc,
  result,
  sync::{
    atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering},
    mpsc::{self, Receiver, Sender},
    Arc, Mutex, Weak,
  },
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    extension::{Extension, ExtensionError, ExtensionId},
  },
  executor::ShardBoundary,
  message::Envelope,
};
use fraktor_actor_port::{define_execution_host, ExecutionHost, PanicPayload, WakeSignal};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use support::{Difference, WatchedDriver};

const SPEC: &str = "specs/interface/adapter_creation_contract.qnt";
const SEED: &str = "0x2535";
const SAMPLES: usize = 300;
const STEPS: usize = 16;
const CONTEXTS: [&str; 3] = ["A", "B", "C"];
/// The host of the thread of this context has no wait signal.
const CANNOT_WAIT: &str = "C";

/// How long an answer that must come may take.
const PATIENCE: Duration = Duration::from_secs(10);

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|value| value.trim().parse::<f64>().ok());
  duration.mul_f64(factor.unwrap_or(1.0))
}

enum Cmd {
  Convert,
  /// Return from the call to the host that the thread is in.
  GoOn,
  /// Return from the wait as if its time were over.
  Expire,
  AskAgain,
  Publish,
  Fail,
}

enum Ack {
  Creating,
  FoundCreating(Arc<AtomicBool>),
  Asleep,
  Inside(String),
  Got(Answer),
}

type Answer = result::Result<Arc<Adapter>, String>;

struct Adapter(ActorSystem);

/// The payload that ends a thread or a creation. It is raised with
/// `resume_unwind`, which skips the panic hook.
struct Unwinding;

#[derive(Clone)]
struct Script {
  cmds: Rc<Receiver<Cmd>>,
  acks: Sender<Ack>,
}

static NEXT_CONTEXT: AtomicUsize = AtomicUsize::new(1);

thread_local! {
  static CONTEXT: usize = NEXT_CONTEXT.fetch_add(1, Ordering::Relaxed);
  static HAS_A_NAME: Cell<bool> = const { Cell::new(true) };
  static CAN_WAIT: Cell<bool> = const { Cell::new(true) };
  /// Set only while the thread converts the system.
  static SCRIPT: RefCell<Option<Script>> = const { RefCell::new(None) };
}

impl Script {
  /// Tells the driver where the thread is, and returns whether it goes on
  /// before its time is over.
  fn stop_at(&self, ack: Ack) -> bool {
    self.acks.send(ack).ok();
    match self.cmds.recv() {
      | Ok(Cmd::GoOn) => true,
      | Ok(Cmd::Expire) => false,
      | Ok(_) => panic!("a context that waits takes no other step"),
      | Err(_) => panic::resume_unwind(Box::new(Unwinding)),
    }
  }
}

/// Runs `convert` with the host's calls under the control of the driver.
fn scripted<T>(script: &Script, convert: impl FnOnce() -> T) -> T {
  struct End;
  impl Drop for End {
    fn drop(&mut self) {
      SCRIPT.set(None);
    }
  }
  SCRIPT.set(Some(script.clone()));
  let _end = End;
  convert()
}

fn stop_at(ack: Ack) -> Option<bool> {
  SCRIPT.with_borrow(Option::clone).map(|script| script.stop_at(ack))
}

struct ScriptedSignal(Arc<AtomicBool>);

impl WakeSignal for ScriptedSignal {
  fn notify(&self) {
    self.0.store(true, Ordering::SeqCst);
  }

  fn wait(&self, _max: Duration) -> bool {
    let in_time = stop_at(Ack::Asleep).expect("only a context of the model waits");
    in_time && self.0.swap(false, Ordering::SeqCst)
  }
}

struct ScriptedHost;

impl ExecutionHost for ScriptedHost {
  fn catch(&self, body: &mut dyn FnMut()) -> result::Result<(), PanicPayload> {
    panic::catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    HAS_A_NAME.get().then(|| CONTEXT.with(|id| *id))
  }

  fn random_u64(&self) -> u64 {
    0x5eed
  }

  fn new_wait_signal(&self) -> Option<Box<dyn WakeSignal>> {
    if !CAN_WAIT.get() {
      return None;
    }
    let raised = Arc::new(AtomicBool::new(false));
    stop_at(Ack::FoundCreating(Arc::clone(&raised)))?;
    Some(Box::new(ScriptedSignal(raised)))
  }
}

define_execution_host!(ScriptedHost);

#[derive(Default)]
struct Queue(Mutex<(bool, VecDeque<Envelope>)>);

impl ShardBoundary for Queue {
  fn post(&self, envelope: Envelope) {
    let mut queue = self.0.lock().unwrap();
    if !queue.0 {
      queue.1.push_back(envelope);
    }
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.lock().unwrap().1.pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.0.lock().unwrap().1.is_empty()
  }

  fn close(&self) {
    self.0.lock().unwrap().0 = true;
  }

  fn monotonic_time(&self) -> Option<Duration> {
    static STARTED: LazyLock<Instant> = LazyLock::new(Instant::now);
    Some(STARTED.elapsed())
  }
}

fn answer(result: result::Result<Arc<Adapter>, ExtensionError>) -> Answer {
  result.map_err(|error| match error.cause_name() {
    | "ExtensionInProgress" => "inProgress".to_string(),
    | "ExtensionCreationTimedOut" => "timedOut".to_string(),
    | "ExtensionCreationPanicked" => "creationPanicked".to_string(),
    | other => other.to_string(),
  })
}

/// Creates an adapter as the driver tells it to.
fn create(view: ActorSystem, system: &ActorSystem, script: &Script, factories: &AtomicI64) -> Adapter {
  let counted = |view| {
    factories.fetch_add(1, Ordering::Relaxed);
    Adapter(view)
  };
  factories.fetch_add(1, Ordering::Relaxed);
  script.acks.send(Ack::Creating).ok();
  loop {
    match script.cmds.recv() {
      | Ok(Cmd::AskAgain) => {
        // The creation can reach the system itself and the view it got.
        let [owner, view] = [system, &view].map(|system| match answer(system.cached_adapter(counted)) {
          | Ok(_) => "adapter".to_string(),
          | Err(error) => error,
        });
        script.acks.send(Ack::Inside(if owner == view { owner } else { format!("{owner} and {view}") })).ok();
      },
      | Ok(Cmd::Publish) => return Adapter(view),
      | Ok(Cmd::Fail) | Err(_) => panic::resume_unwind(Box::new(Unwinding)),
      | Ok(_) => panic!("a context that creates takes no other step"),
    }
  }
}

fn serve(system: &ActorSystem, script: &Script, factories: &AtomicI64) {
  while let Ok(cmd) = script.cmds.recv() {
    assert!(matches!(cmd, Cmd::Convert), "the context neither waits nor creates");
    let converted = panic::catch_unwind(AssertUnwindSafe(|| {
      scripted(script, || system.cached_adapter(|view| create(view, system, script, factories)))
    }));
    let got = match converted {
      | Ok(result) => answer(result),
      | Err(payload) if payload.is::<Unwinding>() => Err("unwound".to_string()),
      | Err(payload) => panic::resume_unwind(payload),
    };
    script.acks.send(Ack::Got(got)).ok();
  }
}

struct Worker {
  cmds: Sender<Cmd>,
  acks: Receiver<Ack>,
}

impl Worker {
  // The thread is not joined: closing its command channel ends it, also in the
  // middle of a wait.
  fn spawn(context: &str, system: Arc<ActorSystem>, factories: Arc<AtomicI64>) -> Self {
    let (cmds, cmd_rx) = mpsc::channel();
    let (ack_tx, acks) = mpsc::channel();
    let can_wait = context != CANNOT_WAIT;
    thread::spawn(move || {
      CAN_WAIT.set(can_wait);
      serve(&system, &Script { cmds: Rc::new(cmd_rx), acks: ack_tx }, &factories);
    });
    Self { cmds, acks }
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct CreationState {
  factories: i64,
  phase: BTreeMap<String, String>,
  got: BTreeMap<String, String>,
  inside: String,
  raised: BTreeSet<String>,
}

// How often a replay took the steps that the conversion is for. The traces are
// random, so the replay counts only when it took them.
#[derive(Default)]
struct Reached {
  woken_with_the_adapter: AtomicUsize,
  woken_after_a_panic: AtomicUsize,
  found_the_end_after_the_signal: AtomicUsize,
  timed_out: AtomicUsize,
  refused_without_a_signal: AtomicUsize,
  asked_from_inside: AtomicUsize,
}

struct CreationDriver {
  reached: Arc<Reached>,
  workers: BTreeMap<String, Worker>,
  signals: BTreeMap<String, Arc<AtomicBool>>,
  adapter: Option<Arc<Adapter>>,
  factories: Arc<AtomicI64>,
  phase: BTreeMap<String, String>,
  got: BTreeMap<String, String>,
  inside: String,
}

fn everybody(what: &str) -> BTreeMap<String, String> {
  CONTEXTS.iter().map(|c| ((*c).to_string(), what.to_string())).collect()
}

fn mismatch(message: String) -> io::Error {
  io::Error::other(message)
}

impl CreationDriver {
  fn new(reached: Arc<Reached>) -> Self {
    let factories = Arc::new(AtomicI64::new(0));
    let system = Arc::new(ActorSystem::new("AdapterCreation", Arc::new(Queue::default())));
    let worker = |c: &&str| ((*c).to_string(), Worker::spawn(c, Arc::clone(&system), Arc::clone(&factories)));
    Self {
      reached,
      workers: CONTEXTS.iter().map(worker).collect(),
      signals: BTreeMap::new(),
      adapter: None,
      factories,
      phase: everybody("idle"),
      got: everybody("nothing"),
      inside: "nothing".to_string(),
    }
  }

  fn count(&self, counter: fn(&Reached) -> &AtomicUsize, reached: bool) {
    counter(&self.reached).fetch_add(usize::from(reached), Ordering::Relaxed);
  }

  /// Notes the answer of a conversion. Every adapter must be the first one.
  fn note(&mut self, c: &str, answer: Answer) -> Result {
    self.signals.remove(c);
    let what = match answer {
      | Ok(adapter) => {
        let first = self.adapter.get_or_insert_with(|| Arc::clone(&adapter));
        if !Arc::ptr_eq(first, &adapter) {
          return Err(mismatch(format!("{c} got another adapter")).into());
        }
        assert_eq!(adapter.0.name(), "AdapterCreation", "the adapter wraps its system");
        "adapter".to_string()
      },
      | Err(error) => error,
    };
    self.got.insert(c.to_string(), what);
    Ok(())
  }

  /// Lets the context take one step and notes where it stops.
  fn tell(&mut self, c: &str, cmd: Cmd) -> Result {
    let worker = self.workers.get(c).ok_or_else(|| mismatch(format!("the context {c} is gone")))?;
    worker.cmds.send(cmd).map_err(|_| mismatch(format!("the thread of {c} ended")))?;
    let ack = worker.acks.recv_timeout(dilated(PATIENCE)).map_err(|_| mismatch(format!("{c} gives no answer")))?;
    let phase = match ack {
      | Ack::Creating => "creating",
      | Ack::FoundCreating(raised) => {
        self.signals.insert(c.to_string(), raised);
        "foundCreating"
      },
      | Ack::Asleep => "asleep",
      | Ack::Inside(what) => {
        self.inside = what;
        "creating"
      },
      | Ack::Got(answer) => {
        self.note(c, answer)?;
        "idle"
      },
    };
    self.phase.insert(c.to_string(), phase.to_string());
    Ok(())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken().starts_with("init") {
      *self = Self::new(Arc::clone(&self.reached));
      return Ok(());
    }
    let c = step.nondet_pick("c").ok_or_else(|| mismatch(format!("{} names no context", step.action_taken())))?;
    let c = String::deserialize(c.clone())?;
    match step.action_taken() {
      | "convert" => {
        self.tell(&c, Cmd::Convert)?;
        self.count(|reached| &reached.refused_without_a_signal, self.got[&c] == "inProgress");
      },
      | "register" => {
        self.tell(&c, Cmd::GoOn)?;
        self.count(|reached| &reached.found_the_end_after_the_signal, self.phase[&c] == "idle");
      },
      | "wake" => {
        self.tell(&c, Cmd::GoOn)?;
        self.count(|reached| &reached.woken_with_the_adapter, self.got[&c] == "adapter");
        self.count(|reached| &reached.woken_after_a_panic, self.got[&c] == "creationPanicked");
      },
      | "expire" => {
        self.tell(&c, Cmd::Expire)?;
        self.count(|reached| &reached.timed_out, true);
      },
      | "askAgain" => {
        self.tell(&c, Cmd::AskAgain)?;
        self.count(|reached| &reached.asked_from_inside, true);
      },
      | "publish" => self.tell(&c, Cmd::Publish)?,
      | "failWhileCreating" => self.tell(&c, Cmd::Fail)?,
      | action => return Err(mismatch(format!("unexpected action `{action}`")).into()),
    }
    Ok(())
  }
}

impl State<CreationDriver> for CreationState {
  fn from_driver(driver: &CreationDriver) -> Result<Self> {
    let raised = driver.signals.iter().filter(|(_, raised)| raised.load(Ordering::SeqCst));
    Ok(Self {
      factories: driver.factories.load(Ordering::Relaxed),
      phase: driver.phase.clone(),
      got: driver.got.clone(),
      inside: driver.inside.clone(),
      raised: raised.map(|(c, _)| c.clone()).collect(),
    })
  }
}

impl ReplayDriver for CreationDriver {
  type State = CreationState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    Self::step(self, step)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for CreationDriver {
  type State = CreationState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of the model that starts with `init`.
fn replay<D: Driver + ReplayDriver<State = <D as Driver>::State>>(init: &str, seed: String, driver: D) -> Result {
  let config = Config {
    test_name: init.to_string(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: None,
      init: Some(init.to_string()),
      step: None,
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed,
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
    } else {
      run_test(driver, config)
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn adapter_creation_mbt() {
  let reached = Arc::new(Reached::default());
  let seed = env::var("QUINT_SEED").ok().filter(|seed| !seed.is_empty()).unwrap_or_else(|| SEED.to_string());
  if let Err(error) = replay("init", seed, CreationDriver::new(Arc::clone(&reached))) {
    panic!("{error:#}");
  }
  for (step, count) in [
    ("woke a context that got the adapter", &reached.woken_with_the_adapter),
    ("woke a context after a panic", &reached.woken_after_a_panic),
    ("found the end after asking for a signal", &reached.found_the_end_after_the_signal),
    ("let a context time out", &reached.timed_out),
    ("refused a context without a signal", &reached.refused_without_a_signal),
    ("asked from inside the creation", &reached.asked_from_inside),
  ] {
    assert!(count.load(Ordering::Relaxed) > 0, "no trace {step}");
  }
}

type CreationDifference = Difference<CreationState>;

impl CreationState {
  fn is(&self, c: &str, phase: &str) -> bool {
    self.phase[c] == phase
  }

  /// The context `c` returns with `what`.
  fn returns(&mut self, c: &str, what: &str) {
    self.phase.insert(c.to_string(), "idle".to_string());
    self.got.insert(c.to_string(), what.to_string());
  }
}

/// A model that breaks one promise of the conversion. `shows` tells whether a
/// first difference is the one that the broken promise makes: the step, the
/// field and the direction, with every other field the same.
struct Mutant {
  init: &'static str,
  shows: fn(&CreationDifference) -> bool,
}

const MUTANTS: &[Mutant] = &[
  Mutant { init: "initCreatesTwice", shows: the_real_system_leaves_the_creation_to_the_first },
  Mutant { init: "initRetriesAfterAPanic", shows: the_real_system_keeps_the_panic },
  Mutant { init: "initWakesNobody", shows: the_real_creation_wakes_every_sleeper },
  Mutant { init: "initSleepsWithoutLooking", shows: the_real_context_finds_the_end_of_the_creation },
  Mutant { init: "initSleepsWithoutSignal", shows: the_real_context_without_a_signal_returns_at_once },
];

fn the_real_system_leaves_the_creation_to_the_first(first: &CreationDifference) -> bool {
  let c = &first.context;
  first.is_after(&["convert"])
    && first.model.is(c, "creating")
    && CONTEXTS.iter().any(|other| other != c && first.rust.is(other, "creating"))
    && first.is_only(|state| {
      state.factories -= 1;
      if c == CANNOT_WAIT {
        state.returns(c, "inProgress");
      } else {
        state.phase.insert(c.clone(), "foundCreating".to_string());
      }
    })
}

fn the_real_system_keeps_the_panic(first: &CreationDifference) -> bool {
  let c = &first.context;
  first.is_after(&["convert"])
    && first.model.is(c, "creating")
    && first.model.got.values().any(|got| got == "unwound")
    && first.is_only(|state| {
      state.factories -= 1;
      state.returns(c, "creationPanicked");
    })
}

fn the_real_creation_wakes_every_sleeper(first: &CreationDifference) -> bool {
  let sleepers = CONTEXTS.iter().filter(|c| first.model.is(c, "asleep")).map(|c| (*c).to_string()).collect();
  first.is_after(&["publish", "failWhileCreating"])
    && first.model.raised.is_empty()
    && first.is_only(|state| state.raised = sleepers)
}

fn the_real_context_finds_the_end_of_the_creation(first: &CreationDifference) -> bool {
  let c = &first.context;
  let answer = first.rust.got[c].as_str();
  first.is_after(&["register"])
    && first.model.is(c, "asleep")
    && ["adapter", "creationPanicked"].contains(&answer)
    && first.is_only(|state| state.returns(c, answer))
}

fn the_real_context_without_a_signal_returns_at_once(first: &CreationDifference) -> bool {
  let c = &first.context;
  first.is_after(&["convert"])
    && c == CANNOT_WAIT
    && first.model.is(c, "asleep")
    && first.is_only(|state| state.returns(c, "inProgress"))
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn adapter_creation_mbt_rejects_each_mutant() {
  for Mutant { init, shows } in MUTANTS {
    let (watched, found) = WatchedDriver::new(CreationDriver::new(Arc::new(Reached::default())));

    if let Err(error) = replay(init, SEED.to_string(), watched) {
      panic!("{init} stopped the replay: {error:#}");
    }

    let found = found();
    assert!(!found.is_empty(), "the real conversion agrees with {init}");
    for first in found {
      assert!(shows(&first), "{init} differs in another way: {first:#?}");
    }
  }
}

/// Without a name the system cannot tell a call from inside the creation from
/// one of another context. Neither may keep the caller for ever.
#[test]
fn a_call_from_inside_returns_where_the_host_neither_names_nor_blocks() {
  HAS_A_NAME.set(false);
  CAN_WAIT.set(false);
  let system = ActorSystem::new("AdapterCreation", Arc::new(Queue::default()));
  let mut inside = None;

  let adapter = system.cached_adapter(|view| {
    inside = Some(answer(system.cached_adapter(Adapter)).err());
    Adapter(view)
  });

  assert_eq!(inside, Some(Some("inProgress".to_string())));
  let adapter = adapter.expect("the first caller creates the adapter");
  assert!(Arc::ptr_eq(&adapter, &system.cached_adapter(Adapter).expect("the adapter is ready")));
}

struct AdapterUser {
  adapter: Weak<Adapter>,
  reached: Arc<AtomicBool>,
}

impl Extension for AdapterUser {}

impl Drop for AdapterUser {
  fn drop(&mut self) {
    self.reached.store(self.adapter.upgrade().is_some(), Ordering::Relaxed);
  }
}

struct AdapterUserId<const N: usize>(Arc<AtomicBool>);

impl<const N: usize> ExtensionId for AdapterUserId<N> {
  type Ext = AdapterUser;

  fn create_extension(&self, system: &mut ActorSystem) -> result::Result<AdapterUser, ExtensionError> {
    let adapter = system.cached_adapter(Adapter)?;
    Ok(AdapterUser { adapter: Arc::downgrade(&adapter), reached: Arc::clone(&self.0) })
  }
}

/// The table sorts its entries by type, in an order that a program cannot
/// choose. Of eight types, some come after the adapter.
#[test]
fn the_adapter_outlives_every_extension_of_its_system() {
  let mut system = ActorSystem::new("AdapterCreation", Arc::new(Queue::default()));
  let mut reached = Vec::new();
  macro_rules! register {
    ($($n:literal)*) => {$(
      let reaches = Arc::new(AtomicBool::new(false));
      system.register_extension(&AdapterUserId::<$n>(Arc::clone(&reaches))).expect("the extension is new");
      reached.push(reaches);
    )*};
  }
  register!(0 1 2 3 4 5 6 7);
  let adapter = Arc::downgrade(&system.cached_adapter(Adapter).expect("the adapter is ready"));

  drop(system);

  for (n, reached) in reached.iter().enumerate() {
    assert!(reached.load(Ordering::Relaxed), "the extension {n} went after the adapter");
  }
  assert!(adapter.upgrade().is_none(), "the system keeps nothing alive");
}

/// A view that outlives the adapter tells a creation that failed and a system
/// that is gone from a creation that still runs.
#[test]
fn a_view_without_an_adapter_tells_why() {
  let ask = |view: &ActorSystem| view.cached_adapter::<Adapter>(|_| panic!("a view creates no adapter")).err();
  let cause = |view: &ActorSystem| ask(view).map(|error| error.cause_name());

  let system = ActorSystem::new("AdapterCreation", Arc::new(Queue::default()));
  let mut kept = None;
  let created = panic::catch_unwind(AssertUnwindSafe(|| {
    system.cached_adapter::<Adapter>(|view| {
      assert_eq!(cause(&view), Some("ExtensionInProgress"));
      kept = Some(view);
      panic::resume_unwind(Box::new(Unwinding))
    })
  }));
  assert!(created.is_err_and(|payload| payload.is::<Unwinding>()));
  let view = kept.expect("the creation kept its view");
  assert_eq!(cause(&view), Some("ExtensionCreationPanicked"));

  let weak = system.downgrade();
  let from_weak = || weak.cached_adapter(Adapter).err().map(|error| error.cause_name());
  assert_eq!(from_weak(), Some("ExtensionCreationPanicked"));

  drop(system);

  assert_eq!(cause(&view), Some("ActorSystemGone"));
  assert_eq!(from_weak(), Some("ActorSystemGone"));
}
