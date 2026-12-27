// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the walks of
//! `../kernel/specs/interface/bounded_blocking_queue_refusal_contract.qnt` on a real
//! `BoundedBlockingQueue` (#3040).
//!
//! Each `put` and `take` runs on a thread of its own, since it may wait. The drains go into a
//! second real queue, which refuses an element once it is full. The conditions are those of the
//! host. A wrapper notes who enrolled and what was signalled, so a caller that sleeps on is seen by
//! its enrolment and not by a time limit.

use std::{
  cell::RefCell,
  collections::{BTreeSet, VecDeque},
  fmt, io, mem,
  num::NonZeroUsize,
  rc::Rc,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  thread::{self, JoinHandle},
  time::{Duration, Instant},
};

use fraktor_actor_adaptor_std::condvar::CondvarQueueConditionFactory;
use fraktor_actor_kernel::kernel::{
  collections::bounded_blocking_queue::{
    BackingQueue, BoundedBlockingQueue, BoundedBlockingQueueError, QueueDrainError, QueueOfferError, Tagged,
  },
  sync::SpinLockFactory,
};
use fraktor_actor_port::{ConditionTicket, QueueCondition, QueueConditionFactory};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};

const SPEC: &str = "../kernel/specs/interface/bounded_blocking_queue_refusal_contract.qnt";
const SEED: &str = "0x3040";
const SAMPLES: usize = 150;
const MUTANT_SAMPLES: usize = 25;
const STEPS: usize = 14;
const CAPACITY: NonZeroUsize = NonZeroUsize::MIN.saturating_add(1);
/// What fills the places of a target that has less room than the queue.
const FILLER: i64 = -1;
/// How long the replay waits for the threads to settle.
const SETTLE: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Insertion {
  Put,
  Offer,
  OfferFor,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
enum Signal {
  NotEmpty,
  NotFull,
  EveryNotFull,
}

/// How the last call ended.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Answer {
  NotAsked,
  Waits,
  Stored,
  Took(i64),
  Moved(usize),
  TargetRefused(i64),
  BackingRefused(i64),
  BackingGaveNothing,
}

/// What the callers see: the fields of `State` in the model that are not its ghosts.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Seen {
  queue: Vec<i64>,
  putters: Vec<i64>,
  takers: usize,
  target: Vec<i64>,
  out: BTreeSet<i64>,
  answer: Answer,
  signalled: BTreeSet<Signal>,
}

impl Seen {
  fn differences(&self, system: &Self) -> Vec<&'static str> {
    [
      ("queue", self.queue == system.queue),
      ("putters", self.putters == system.putters),
      ("takers", self.takers == system.takers),
      ("target", self.target == system.target),
      ("out", self.out == system.out),
      ("answer", self.answer == system.answer),
      ("signalled", self.signalled == system.signalled),
    ]
    .into_iter()
    .filter_map(|(field, agrees)| (!agrees).then_some(field))
    .collect()
  }
}

/// What the wrappers of both conditions note.
#[derive(Default)]
struct Notes {
  waiting_for_room: AtomicUsize,
  waiting_for_elements: AtomicUsize,
  signalled: Mutex<BTreeSet<Signal>>,
}

/// A condition of the host that notes its waiters and its signals. The queue enrols and signals
/// while it is held, so the count is right whenever nobody holds the queue.
struct Noted {
  condition: Box<dyn QueueCondition>,
  notes: Arc<Notes>,
  one: Signal,
  every: Signal,
}

impl Noted {
  fn waiting(&self) -> &AtomicUsize {
    if self.one == Signal::NotEmpty {
      &self.notes.waiting_for_elements
    } else {
      &self.notes.waiting_for_room
    }
  }

  fn note(&self, signal: Signal) {
    self.notes.signalled.lock().unwrap().insert(signal);
  }
}

impl QueueCondition for Noted {
  fn enroll(&self) -> ConditionTicket {
    let ticket = self.condition.enroll();
    self.waiting().fetch_add(1, Ordering::SeqCst);
    ticket
  }

  fn await_signal(&self, ticket: ConditionTicket) {
    self.condition.await_signal(ticket);
  }

  fn await_signal_for(&self, ticket: ConditionTicket, timeout: Duration) -> Duration {
    self.condition.await_signal_for(ticket, timeout)
  }

  fn signal(&self) {
    self.note(self.one);
    let waiting = self.waiting().load(Ordering::SeqCst);
    self.waiting().store(waiting.saturating_sub(1), Ordering::SeqCst);
    self.condition.signal();
  }

  fn signal_all(&self) {
    self.note(self.every);
    self.waiting().store(0, Ordering::SeqCst);
    self.condition.signal_all();
  }
}

/// The faults of a backing queue that breaks its contract, each on for one call.
#[derive(Default)]
struct Faults {
  refuses: AtomicBool,
  gives_nothing: AtomicBool,
}

struct Backing {
  elements: VecDeque<Tagged<i64>>,
  faults: Arc<Faults>,
}

impl BackingQueue<Tagged<i64>> for Backing {
  fn offer(&mut self, element: Tagged<i64>) -> Result<(), Tagged<i64>> {
    if self.faults.refuses.swap(false, Ordering::SeqCst) {
      return Err(element);
    }
    self.elements.offer(element)
  }

  fn poll(&mut self) -> Option<Tagged<i64>> {
    if self.faults.gives_nothing.swap(false, Ordering::SeqCst) {
      return None;
    }
    self.elements.poll()
  }

  fn peek(&self) -> Option<Tagged<i64>> {
    self.elements.peek()
  }

  fn size(&self) -> usize {
    self.elements.size()
  }

  fn clear(&mut self) {
    BackingQueue::clear(&mut self.elements);
  }

  fn remove_first(&mut self, matches: &mut dyn FnMut(&Tagged<i64>) -> bool) -> bool {
    self.elements.remove_first(matches)
  }

  fn any(&self, matches: &mut dyn FnMut(&Tagged<i64>) -> bool) -> bool {
    self.elements.any(matches)
  }

  fn retain_where(&mut self, keep: &mut dyn FnMut(&Tagged<i64>) -> bool) -> bool {
    self.elements.retain_where(keep)
  }

  fn to_vec(&self) -> Vec<Tagged<i64>> {
    self.elements.to_vec()
  }
}

type Target = BoundedBlockingQueue<i64, VecDeque<Tagged<i64>>>;

struct World {
  queue: Arc<BoundedBlockingQueue<i64, Backing>>,
  faults: Arc<Faults>,
  notes: Arc<Notes>,
  putters: Vec<(i64, JoinHandle<()>)>,
  takers: Vec<JoinHandle<i64>>,
  target: Vec<i64>,
  out: BTreeSet<i64>,
  answer: Answer,
  next_element: i64,
}

impl World {
  fn new() -> Self {
    let faults = Arc::<Faults>::default();
    let notes = Arc::<Notes>::default();
    let noted = |one, every| {
      Box::new(Noted { condition: CondvarQueueConditionFactory.new_condition(), notes: Arc::clone(&notes), one, every })
    };
    let queue = BoundedBlockingQueue::with_conditions(
      CAPACITY,
      Backing { elements: VecDeque::new(), faults: Arc::clone(&faults) },
      &SpinLockFactory,
      // Nothing signals every caller that waits for an element.
      noted(Signal::NotEmpty, Signal::NotEmpty),
      noted(Signal::NotFull, Signal::EveryNotFull),
    )
    .expect("a new backing queue is empty");
    Self {
      queue: Arc::new(queue),
      faults,
      notes,
      putters: Vec::new(),
      takers: Vec::new(),
      target: Vec::new(),
      out: BTreeSet::new(),
      answer: Answer::NotAsked,
      next_element: 0,
    }
  }

  fn new_element(&mut self) -> i64 {
    let element = self.next_element;
    self.next_element += 1;
    element
  }

  fn put(&mut self) {
    let element = self.new_element();
    let queue = Arc::clone(&self.queue);
    self.putters.push((element, thread::spawn(move || queue.put(element).expect("the backing queue takes it"))));
    self.settle();
    let waits = self.putters.iter().any(|(waiting, _)| *waiting == element);
    self.answer = if waits { Answer::Waits } else { Answer::Stored };
  }

  fn take(&mut self) {
    let queue = Arc::clone(&self.queue);
    self.takers.push(thread::spawn(move || queue.take().expect("the backing queue gives its head")));
    self.answer = self.settle().map_or(Answer::Waits, Answer::Took);
  }

  /// Drains at most `most` elements into a queue that has `room` places left.
  fn drain(&mut self, room: usize, most: usize) {
    let target =
      Target::new(CAPACITY, VecDeque::new(), &SpinLockFactory, &CondvarQueueConditionFactory).expect("an empty queue");
    for _ in room..CAPACITY.get() {
      target.put(FILLER).expect("room for a filler");
    }
    let mut refusing: &Target = &target;
    let drained = self.queue.drain_to_max(&mut refusing, most);
    self.settle();
    self.target = target.to_vec().into_iter().filter(|element| *element != FILLER).collect();
    self.out.extend(&self.target);
    self.answer = match drained {
      | Ok(count) => Answer::Moved(count),
      | Err(QueueDrainError::TargetRefused(element)) => {
        self.out.insert(element);
        Answer::TargetRefused(element)
      },
      | Err(other) => panic!("the target is another queue: {other}"),
    };
  }

  fn refused(&mut self, insertion: Insertion) {
    let element = self.new_element();
    self.faults.refuses.store(true, Ordering::SeqCst);
    let ended = match insertion {
      | Insertion::Put => self.queue.put(element),
      | Insertion::Offer => self.queue.offer(element),
      | Insertion::OfferFor => self.queue.offer_timeout(element, Duration::ZERO),
    };
    self.settle();
    self.answer = match ended {
      | Ok(()) => Answer::Stored,
      | Err(QueueOfferError::Refused(element)) => {
        self.out.insert(element);
        Answer::BackingRefused(element)
      },
      | Err(QueueOfferError::Full(element)) => panic!("{insertion:?} of {element} found the queue full"),
    };
  }

  fn take_of_nothing(&mut self) {
    self.faults.gives_nothing.store(true, Ordering::SeqCst);
    let taken = self.queue.take();
    self.settle();
    self.answer = match taken {
      | Err(BoundedBlockingQueueError::BackingGaveNoElement) => Answer::BackingGaveNothing,
      | other => panic!("a backing queue that gave nothing ended the take with {other:?}"),
    };
  }

  fn apply(&mut self, step: &dyn StepView) -> ReplayResult {
    self.notes.signalled.lock().unwrap().clear();
    self.target.clear();
    match step.action_taken() {
      | "putElement" => self.put(),
      | "takeElement" => self.take(),
      | "drain" => self.drain(picked(step, "room")?, picked(step, "most")?),
      | "refusedInsertion" => self.refused(picked(step, "insertion")?),
      | "takeOfNothing" | "mutantTakeOfNothingSignals" => self.take_of_nothing(),
      | "mutantRefusedDrainWakes" | "mutantRefusedElementStays" | "mutantRefusedDrainRollsBack" => {
        self.drain(1, CAPACITY.get());
      },
      | "mutantDrainWakesNobody" => self.drain(CAPACITY.get(), CAPACITY.get()),
      | "mutantRefusedInsertionIsHidden" | "mutantRefusedInsertionSignals" => self.refused(Insertion::Offer),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  /// Joins the threads that returned, and answers whether every other one waits on its condition.
  fn is_settled(&mut self, taken: &mut Option<i64>) -> bool {
    let (done, waiting): (Vec<_>, Vec<_>) =
      mem::take(&mut self.putters).into_iter().partition(|(_, handle)| handle.is_finished());
    self.putters = waiting;
    for (_, handle) in done {
      handle.join().expect("a putter returned");
    }
    let (done, waiting): (Vec<_>, Vec<_>) = mem::take(&mut self.takers).into_iter().partition(JoinHandle::is_finished);
    self.takers = waiting;
    for handle in done {
      let element = handle.join().expect("a taker returned");
      self.out.insert(element);
      *taken = Some(element);
    }
    self.putters.len() == self.notes.waiting_for_room.load(Ordering::SeqCst)
      && self.takers.len() == self.notes.waiting_for_elements.load(Ordering::SeqCst)
  }

  /// Waits until every caller has returned or waits, and returns what a taker took meanwhile.
  fn settle(&mut self) -> Option<i64> {
    let deadline = Instant::now() + TestTimeFactor::from_env().dilated(SETTLE);
    let mut taken = None;
    while !self.is_settled(&mut taken) {
      assert!(Instant::now() < deadline, "a caller neither returned nor waits");
      thread::yield_now();
    }
    taken
  }

  fn seen(&self) -> Seen {
    Seen {
      queue: self.queue.to_vec(),
      putters: self.putters.iter().map(|(element, _)| *element).collect(),
      takers: self.takers.len(),
      target: self.target.clone(),
      out: self.out.clone(),
      answer: self.answer,
      signalled: self.notes.signalled.lock().unwrap().clone(),
    }
  }

  /// Lets every waiting caller return, so that no thread outlives its walk.
  fn end(mut self) {
    if !self.takers.is_empty() {
      self.queue.offer(FILLER).expect("a taker waits, so the queue is empty");
      self.settle();
    }
    self.queue.clear();
    self.settle();
    assert!(self.putters.is_empty() && self.takers.is_empty(), "no caller outlives its walk");
  }
}

fn picked<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> ReplayResult<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

/// The first state of a walk in which the model and the queue differ.
#[derive(Clone, Debug)]
struct Divergence {
  step: usize,
  action: String,
  fields: Vec<&'static str>,
  model: Seen,
  system: Seen,
}

/// The walks of one replay, each compared with a queue of its own up to its first divergence.
#[derive(Default)]
struct Walks {
  current: Option<World>,
  started: usize,
  step: usize,
  action: String,
  /// The answers compared, each with whether a caller waited for room and for an element after it.
  compared: BTreeSet<String>,
  divergences: Vec<Divergence>,
}

impl Walks {
  fn apply(&mut self, step: &dyn StepView) -> ReplayResult {
    self.action = step.action_taken().to_owned();
    if self.action == "init" {
      self.finish();
      self.started += 1;
      self.step = 0;
      self.current = Some(World::new());
      return Ok(());
    }
    self.step += 1;
    self.current.as_mut().map_or(Ok(()), |world| world.apply(step))
  }

  fn finish(&mut self) {
    if let Some(world) = self.current.take() {
      world.end();
    }
  }

  fn compare(&mut self, model: &Seen) {
    let Some(system) = self.current.as_ref().map(World::seen) else { return };
    let answer = format!("{:?}", system.answer);
    let answer = answer.split('(').next().unwrap_or_default();
    let waiting = (system.putters.len(), system.takers, system.queue.len());
    self.compared.insert(format!("{answer} {waiting:?}"));
    let fields = model.differences(&system);
    if !fields.is_empty() {
      self.finish();
      let action = self.action.clone();
      self.divergences.push(Divergence { step: self.step, action, fields, model: model.clone(), system });
    }
  }
}

struct QueueDriver(Rc<RefCell<Walks>>);

/// The model's state, or the walks that compare themselves with it.
#[derive(Debug)]
enum Compared {
  Model(Seen),
  Walks(WalksHandle),
}

struct WalksHandle(Rc<RefCell<Walks>>);

impl fmt::Debug for WalksHandle {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.0.borrow().divergences.fmt(f)
  }
}

impl<'de> Deserialize<'de> for Compared {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    #[derive(Deserialize)]
    struct Vars {
      state: Seen,
    }
    Vars::deserialize(deserializer).map(|vars| Self::Model(vars.state))
  }
}

impl PartialEq for Compared {
  /// Notes a divergence and lets the replay go on with the next walk.
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      | (Self::Model(model), Self::Walks(walks)) | (Self::Walks(walks), Self::Model(model)) => {
        walks.0.borrow_mut().compare(model);
        true
      },
      | _ => false,
    }
  }
}

impl State<QueueDriver> for Compared {
  fn from_driver(driver: &QueueDriver) -> ReplayResult<Self> {
    Ok(Self::Walks(WalksHandle(Rc::clone(&driver.0))))
  }
}

impl ReplayDriver for QueueDriver {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    self.0.borrow_mut().apply(step)
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for QueueDriver {
  type State = Compared;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays `samples` walks of the model that take `step`.
fn replay(step: &str, samples: usize, mode: ReplayMode) -> Walks {
  let walks = Rc::new(RefCell::new(Walks::default()));
  let config = Config {
    test_name: step.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some("bounded_blocking_queue_refusal_contract".to_owned()),
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(samples),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let driver = QueueDriver(Rc::clone(&walks));
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let mut walks = walks.take();
  walks.finish();
  assert_eq!(walks.started, samples, "{step}: every walk is replayed");
  walks
}

fn assert_matches_the_model(mode: ReplayMode) {
  let walks = replay("step", SAMPLES, mode);
  assert!(walks.divergences.is_empty(), "the queue left the model: {:#?}", walks.divergences);
  // Each answer with the callers that wait for room, those that wait for an element, and the size.
  for seen in [
    // A caller sleeps on beside one free place, and beside two.
    "TargetRefused (1, 0, 1)",
    "TargetRefused (1, 0, 0)",
    "Stored (1, 0, 1)",
    // The caller that slept on, or one that waited at a full queue, is woken.
    "Took (0, 0, 2)",
    "Moved (0, 0, 1)",
    "BackingRefused (0, 1, 0)",
    "BackingGaveNothing (1, 0, 2)",
  ] {
    assert!(walks.compared.contains(seen), "no walk compares {seen}: {:?}", walks.compared);
  }
}

/// Each broken action parts from the queue at its own step, in the fields that it breaks.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  for (walk, action, broken) in [
    ("mutantStepRefusedDrainWakes", "mutantRefusedDrainWakes", vec!["queue", "putters", "signalled"]),
    ("mutantStepRefusedElementStays", "mutantRefusedElementStays", vec!["queue", "out"]),
    ("mutantStepRefusedDrainRollsBack", "mutantRefusedDrainRollsBack", vec!["queue", "target", "out"]),
    ("mutantStepDrainWakesNobody", "mutantDrainWakesNobody", vec!["queue", "putters", "signalled"]),
    ("mutantStepRefusedInsertionIsHidden", "mutantRefusedInsertionIsHidden", vec!["out", "answer"]),
    ("mutantStepRefusedInsertionSignals", "mutantRefusedInsertionSignals", vec!["signalled"]),
    ("mutantStepTakeOfNothingSignals", "mutantTakeOfNothingSignals", vec!["signalled"]),
  ] {
    let walks = replay(walk, MUTANT_SAMPLES, mode);
    assert!(!walks.divergences.is_empty(), "{walk}: no walk takes `{action}`");
    for Divergence { step, action: at, fields, model, system } in &walks.divergences {
      assert_eq!(at, action, "{walk}, step {step}: the action at which {model:?} parts from {system:?}");
      assert_eq!(fields, &broken, "{walk}, step {step}: the fields in which {model:?} differs from {system:?}");
    }
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn bounded_blocking_queue_refusal_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn bounded_blocking_queue_refusal_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
}

#[test]
fn bounded_blocking_queue_refusal_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn bounded_blocking_queue_refusal_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}
