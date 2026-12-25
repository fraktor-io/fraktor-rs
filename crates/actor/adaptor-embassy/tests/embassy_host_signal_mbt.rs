// SPDX-License-Identifier: Apache-2.0

//! 1:1 `quint-connect` model-based tests replaying
//! `specs/boundary/embassy_host_signal_boundary.qnt` directly against [`EmbassyWakeSignal`],
//! [`EmbassyBoundary`], and [`EmbassyClock`], with negative controls verifying
//! that each mutated model is rejected at its diverging action and field.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  env,
  future::Future,
  io, mem,
  pin::Pin,
  rc::Rc,
  result,
  sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  task::{Context, Poll, Wake, Waker},
  time::Duration,
};

use fraktor_actor_adaptor_embassy::{
  EmbassyBoundary, EmbassyClock, EmbassyExecutionHost, EmbassyHost, EmbassyWakeSignal,
};
use fraktor_actor_kernel::kernel::{actor::actor_system::ActorSystem, executor::ShardBoundary, message::Envelope};
use fraktor_actor_port::{
  define_execution_host, AsyncWakeSignal, Clock, DeadlineDecision, DeadlineJob, DeadlineTimer, ExecutionHost,
  PanicPayload, WakeSignal,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

const SPEC: &str = "specs/boundary/embassy_host_signal_boundary.qnt";
const SEED: &str = "0x2063";
const SAMPLES: usize = 80;
/// Few walks drop a registered wait and then raise the signal, so the mutants need more of them.
const MUTANT_SAMPLES: usize = 400;
const STEPS: usize = 15;
const BOUNDARY_CAP: usize = 2;
const CLOCK_TICK_MS: u64 = 10;
const VIRTUAL_WAIT_LIMIT: Duration = Duration::from_millis(25);
const UNKNOWN_TIMER_TOKEN: u32 = u32::MAX - 1;

static MBT_RNG_SEQ: AtomicU64 = AtomicU64::new(0x2063_0001);

fn next_mbt_rng() -> u64 {
  MBT_RNG_SEQ.fetch_add(1, Ordering::AcqRel)
}

struct TestEmbassyExecutionHost;

impl ExecutionHost for TestEmbassyExecutionHost {
  fn catch(&self, body: &mut dyn FnMut()) -> result::Result<(), PanicPayload> {
    EmbassyExecutionHost.catch(body)
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    EmbassyExecutionHost.resume(payload)
  }

  fn context_id(&self) -> Option<usize> {
    EmbassyExecutionHost.context_id()
  }

  fn wait_time(&self) -> Option<Duration> {
    EmbassyExecutionHost.wait_time()
  }

  fn random_u64(&self) -> u64 {
    EmbassyExecutionHost.random_u64()
  }
}

impl DeadlineTimer for TestEmbassyExecutionHost {
  fn schedule_after(&self, _delay: Duration, _decide: DeadlineDecision) -> DeadlineJob {
    Box::new(|| {})
  }
}

define_execution_host!(TestEmbassyExecutionHost, deadlines);

#[derive(Default)]
struct FakeMbtHost {
  now_ms: AtomicU64,
  armed: Mutex<BTreeSet<u32>>,
  newly_armed: Mutex<Vec<u32>>,
}

impl FakeMbtHost {
  fn advance_ms(&self, delta_ms: u64) {
    self.now_ms.fetch_add(delta_ms, Ordering::AcqRel);
  }

  fn take_newly_armed(&self) -> Vec<u32> {
    mem::take(&mut *self.newly_armed.lock().expect("lock newly_armed"))
  }

  fn armed_tokens(&self) -> BTreeSet<u32> {
    self.armed.lock().expect("lock armed").clone()
  }

  fn fire(&self, token: u32) -> bool {
    self.armed.lock().expect("lock armed").remove(&token)
  }
}

impl EmbassyHost for FakeMbtHost {
  fn now(&self) -> Duration {
    Duration::from_millis(self.now_ms.load(Ordering::Acquire))
  }

  fn set_timer(&self, token: u32, _after: Duration) {
    let inserted = self.armed.lock().expect("lock armed").insert(token);
    assert!(inserted, "duplicate host timer token {token}");
    self.newly_armed.lock().expect("lock newly_armed").push(token);
  }

  fn clear_timer(&self, token: u32) {
    self.armed.lock().expect("lock armed").remove(&token);
  }

  fn request_pump(&self) {}
}

#[derive(Default)]
struct CountingWaker(AtomicUsize);

impl CountingWaker {
  fn count(&self) -> usize {
    self.0.load(Ordering::Acquire)
  }
}

impl Wake for CountingWaker {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.fetch_add(1, Ordering::AcqRel);
  }
}

struct EnvelopeFactory {
  system: ActorSystem,
  harvest_boundary: Arc<EmbassyBoundary>,
}

impl EnvelopeFactory {
  fn new() -> Self {
    EmbassyExecutionHost::set_random_provider(Some(next_mbt_rng));
    let host = Arc::new(FakeMbtHost::default());
    let signal = Arc::new(EmbassyWakeSignal::new(host.clone()));
    let harvest_boundary = Arc::new(EmbassyBoundary::with_capacity(host, signal, 8));
    let system = ActorSystem::new("embassy-mbt-envelopes", harvest_boundary.clone());
    while harvest_boundary.poll().is_some() {}
    Self { system, harvest_boundary }
  }

  fn next_envelope(&self, seq: u32) -> Envelope {
    let selection = self.system.actor_selection(&self.system.guardian().path());
    selection.tell(seq, self.system.dead_letters());
    self.harvest_boundary.poll().expect("selection.tell must enqueue an envelope")
  }
}

fn wait_owned(
  signal: Arc<EmbassyWakeSignal>,
  limit: Option<Duration>,
) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
  Box::pin(async move {
    signal.wait_async(limit).await;
  })
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct EmbassySignalState {
  waiting0: bool,
  waiting1: bool,
  armed: BTreeSet<i64>,
  completed: i64,
  wakes: i64,
  ignored: i64,
  queue_len: i64,
  dropped_envelopes: i64,
  try_post_rejected: i64,
  closed: bool,
  clock_ticks: i64,
  last_action: String,
}

struct EmbassySignalDriver {
  envelopes: EnvelopeFactory,
  host: Arc<FakeMbtHost>,
  signal: Arc<EmbassyWakeSignal>,
  boundary: Arc<EmbassyBoundary>,
  clock: EmbassyClock,
  waker0: Arc<CountingWaker>,
  waker1: Arc<CountingWaker>,
  wait0: Option<Pin<Box<dyn Future<Output = ()> + Send + 'static>>>,
  wait1: Option<Pin<Box<dyn Future<Output = ()> + Send + 'static>>>,
  slot_host_token: [Option<u32>; 2],
  host_to_model_token: BTreeMap<u32, i64>,
  next_model_token: i64,
  completed: i64,
  ignored: i64,
  queue_len: i64,
  try_post_rejected: i64,
  seq: u32,
  last_action: &'static str,
}

impl Default for EmbassySignalDriver {
  fn default() -> Self {
    let envelopes = EnvelopeFactory::new();
    let mut driver = Self::with_factory(envelopes);
    driver.reset();
    driver
  }
}

impl EmbassySignalDriver {
  fn with_factory(envelopes: EnvelopeFactory) -> Self {
    let host = Arc::new(FakeMbtHost::default());
    let signal = Arc::new(EmbassyWakeSignal::new(host.clone()));
    let boundary = Arc::new(EmbassyBoundary::with_capacity(host.clone(), Arc::clone(&signal), BOUNDARY_CAP));
    let clock = EmbassyClock::new(host.clone());
    Self {
      envelopes,
      host,
      signal,
      boundary,
      clock,
      waker0: Arc::new(CountingWaker::default()),
      waker1: Arc::new(CountingWaker::default()),
      wait0: None,
      wait1: None,
      slot_host_token: [None, None],
      host_to_model_token: BTreeMap::new(),
      next_model_token: 0,
      completed: 0,
      ignored: 0,
      queue_len: 0,
      try_post_rejected: 0,
      seq: 0,
      last_action: "init",
    }
  }

  fn reset(&mut self) {
    self.wait0 = None;
    self.wait1 = None;
    self.host = Arc::new(FakeMbtHost::default());
    self.signal = Arc::new(EmbassyWakeSignal::new(self.host.clone()));
    self.boundary = Arc::new(EmbassyBoundary::with_capacity(self.host.clone(), Arc::clone(&self.signal), BOUNDARY_CAP));
    self.clock = EmbassyClock::new(self.host.clone());
    self.waker0 = Arc::new(CountingWaker::default());
    self.waker1 = Arc::new(CountingWaker::default());
    self.slot_host_token = [None, None];
    self.host_to_model_token.clear();
    self.next_model_token = 0;
    self.completed = 0;
    self.ignored = 0;
    self.queue_len = 0;
    self.try_post_rejected = 0;
    self.last_action = "init";
  }

  fn poll_slot(&mut self, slot: usize) -> Result {
    let waker = Waker::from(Arc::clone(if slot == 0 { &self.waker0 } else { &self.waker1 }));
    let wait_slot = if slot == 0 { &mut self.wait0 } else { &mut self.wait1 };
    let pending = wait_slot.as_mut().ok_or_else(|| io::Error::other(format!("pollWait{slot} without active wait")))?;
    let polled = pending.as_mut().poll(&mut Context::from_waker(&waker));
    for host_token in self.host.take_newly_armed() {
      let model_token = self.next_model_token;
      self.next_model_token += 1;
      self.host_to_model_token.insert(host_token, model_token);
      self.slot_host_token[slot] = Some(host_token);
    }
    if polled == Poll::Ready(()) {
      *wait_slot = None;
      self.slot_host_token[slot] = None;
      self.completed += 1;
    }
    Ok(())
  }

  fn drop_slot(&mut self, slot: usize) {
    if slot == 0 {
      self.wait0 = None;
    } else {
      self.wait1 = None;
    }
    self.slot_host_token[slot] = None;
  }

  fn fire_slot(&mut self, slot: usize) -> Result {
    let token = self.slot_host_token[slot]
      .ok_or_else(|| io::Error::other(format!("fireTimer{slot} without armed host token")))?;
    if !self.host.fire(token) {
      return Err(io::Error::other(format!("host had no armed token {token} for slot {slot}")).into());
    }
    if !self.signal.on_timer(token) {
      self.ignored += 1;
    }
    Ok(())
  }

  fn observe(&self) -> EmbassySignalState {
    let armed: BTreeSet<i64> = self
      .host
      .armed_tokens()
      .into_iter()
      .map(|token| *self.host_to_model_token.get(&token).expect("every armed host token has a model token"))
      .collect();
    let monotonic = self.clock.monotonic();
    assert_eq!(self.boundary.capacity(), BOUNDARY_CAP, "boundary capacity must stay invariant");
    assert_eq!(self.boundary.monotonic_time(), Some(monotonic), "boundary clock must match EmbassyClock");
    assert_eq!(self.boundary.has_pending(), self.queue_len > 0, "has_pending must match queue length");
    EmbassySignalState {
      waiting0: self.wait0.is_some(),
      waiting1: self.wait1.is_some(),
      armed,
      completed: self.completed,
      wakes: i64::try_from(self.waker0.count() + self.waker1.count()).expect("wakes fit i64"),
      ignored: self.ignored,
      queue_len: self.queue_len,
      dropped_envelopes: i64::try_from(self.boundary.dropped_envelopes()).expect("drops fit i64"),
      try_post_rejected: self.try_post_rejected,
      closed: self.boundary.is_closed(),
      clock_ticks: i64::try_from(u64::try_from(monotonic.as_millis()).expect("ms fits u64") / CLOCK_TICK_MS)
        .expect("clock ticks fit i64"),
      last_action: String::from(self.last_action),
    }
  }
}

impl State<EmbassySignalDriver> for EmbassySignalState {
  fn from_driver(driver: &EmbassySignalDriver) -> Result<Self> {
    Ok(driver.observe())
  }
}

impl ReplayDriver for EmbassySignalDriver {
  type State = EmbassySignalState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" | "initLosesEarlyRaise" | "initKeepsEndedTimer" | "initWakesDroppedWait" | "initCountsTryPostAsDrop" => {
        self.reset();
      },
      | "notifyStep" => {
        self.signal.notify();
        self.last_action = "notifyStep";
      },
      | "beginWait0Limited" => {
        self.wait0 = Some(wait_owned(Arc::clone(&self.signal), Some(VIRTUAL_WAIT_LIMIT)));
        self.last_action = "beginWait0Limited";
      },
      | "beginWait0Unlimited" => {
        self.wait0 = Some(wait_owned(Arc::clone(&self.signal), None));
        self.last_action = "beginWait0Unlimited";
      },
      | "beginWait1Limited" => {
        self.wait1 = Some(wait_owned(Arc::clone(&self.signal), Some(VIRTUAL_WAIT_LIMIT)));
        self.last_action = "beginWait1Limited";
      },
      | "beginWait1Unlimited" => {
        self.wait1 = Some(wait_owned(Arc::clone(&self.signal), None));
        self.last_action = "beginWait1Unlimited";
      },
      | "pollWait0" => {
        self.poll_slot(0)?;
        self.last_action = "pollWait0";
      },
      | "pollWait1" => {
        self.poll_slot(1)?;
        self.last_action = "pollWait1";
      },
      | "dropWait0" => {
        self.drop_slot(0);
        self.last_action = "dropWait0";
      },
      | "dropWait1" => {
        self.drop_slot(1);
        self.last_action = "dropWait1";
      },
      | "fireTimer0" => {
        self.fire_slot(0)?;
        self.last_action = "fireTimer0";
      },
      | "fireTimer1" => {
        self.fire_slot(1)?;
        self.last_action = "fireTimer1";
      },
      | "lateTimerCallback" => {
        if !self.signal.on_timer(UNKNOWN_TIMER_TOKEN) {
          self.ignored += 1;
        }
        self.last_action = "lateTimerCallback";
      },
      | "boundaryTryPostStep" => {
        self.seq = self.seq.wrapping_add(1);
        let env = self.envelopes.next_envelope(self.seq);
        match self.boundary.try_post(env) {
          | Ok(()) => self.queue_len += 1,
          | Err(_rejected) => self.try_post_rejected += 1,
        }
        self.last_action = "boundaryTryPostStep";
      },
      | "boundaryPostStep" => {
        self.seq = self.seq.wrapping_add(1);
        let env = self.envelopes.next_envelope(self.seq);
        let before_drops = self.boundary.dropped_envelopes();
        let closed_before = self.boundary.is_closed();
        self.boundary.post(env);
        let after_drops = self.boundary.dropped_envelopes();
        if !closed_before && after_drops == before_drops {
          self.queue_len += 1;
        }
        self.last_action = "boundaryPostStep";
      },
      | "boundaryPollStep" => {
        if self.boundary.poll().is_some() {
          self.queue_len -= 1;
        }
        self.last_action = "boundaryPollStep";
      },
      | "boundaryCloseStep" => {
        self.boundary.close();
        self.last_action = "boundaryCloseStep";
      },
      | "advanceClockStep" => {
        self.host.advance_ms(CLOCK_TICK_MS);
        self.last_action = "advanceClockStep";
      },
      | other => {
        return Err(io::Error::other(format!("unexpected action `{other}`")).into());
      },
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for EmbassySignalDriver {
  type State = EmbassySignalState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn resolve_seed(default_seed: &str) -> String {
  match env::var("QUINT_SEED") {
    | Ok(value) if !value.is_empty() => value,
    | _ => default_seed.to_string(),
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn embassy_host_signal_matches_quint_spec() {
  let config = Config {
    test_name: String::from("embassy_host_signal_matches_quint_spec"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: Some(String::from("init")),
      step: Some(String::from("step")),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: resolve_seed(SEED),
    },
  };
  let replay_result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, EmbassySignalDriver::default())
  } else {
    run_test(EmbassySignalDriver::default(), config)
  };
  if let Err(err) = replay_result {
    panic!("embassy_host_signal replay failed: {err:#}");
  }
}

/// First divergence of one walk.
#[derive(Debug)]
struct WalkDivergence {
  action: String,
  fields: Vec<&'static str>,
  model: EmbassySignalState,
  rust: EmbassySignalState,
}

/// Collects the first divergence of every walk. `quint-connect` reads the walks in the order of the
/// file system, so a verdict on the first one alone would differ between machines (#49).
#[derive(Debug, Default)]
struct DivergenceWatch {
  current_action: String,
  walk_diverged: bool,
  found: Vec<WalkDivergence>,
}

#[derive(Debug)]
struct WatchedState {
  state: EmbassySignalState,
  watch: Option<Rc<RefCell<DivergenceWatch>>>,
}

impl PartialEq for WatchedState {
  /// Records a difference and reports agreement, so that the replay reaches every walk.
  fn eq(&self, other: &Self) -> bool {
    let (model, rust, watch) = match (&self.watch, &other.watch) {
      | (Some(watch), _) => (&other.state, &self.state, watch),
      | (None, Some(watch)) => (&self.state, &other.state, watch),
      | (None, None) => return self.state == other.state,
    };
    let mut watch = watch.borrow_mut();
    if !watch.walk_diverged && model != rust {
      watch.walk_diverged = true;
      let action = watch.current_action.clone();
      let fields = differing_fields(model, rust);
      watch.found.push(WalkDivergence { action, fields, model: model.clone(), rust: rust.clone() });
    }
    true
  }
}

fn differing_fields(model: &EmbassySignalState, rust: &EmbassySignalState) -> Vec<&'static str> {
  [
    ("armed", model.armed != rust.armed),
    ("clockTicks", model.clock_ticks != rust.clock_ticks),
    ("closed", model.closed != rust.closed),
    ("completed", model.completed != rust.completed),
    ("droppedEnvelopes", model.dropped_envelopes != rust.dropped_envelopes),
    ("ignored", model.ignored != rust.ignored),
    ("lastAction", model.last_action != rust.last_action),
    ("queueLen", model.queue_len != rust.queue_len),
    ("tryPostRejected", model.try_post_rejected != rust.try_post_rejected),
    ("waiting0", model.waiting0 != rust.waiting0),
    ("waiting1", model.waiting1 != rust.waiting1),
    ("wakes", model.wakes != rust.wakes),
  ]
  .into_iter()
  .filter_map(|(field, differs)| differs.then_some(field))
  .collect()
}

impl<'de> Deserialize<'de> for WatchedState {
  fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    Ok(Self { state: EmbassySignalState::deserialize(deserializer)?, watch: None })
  }
}

struct WatchedDriver {
  inner: EmbassySignalDriver,
  watch: Rc<RefCell<DivergenceWatch>>,
}

impl State<WatchedDriver> for WatchedState {
  fn from_driver(driver: &WatchedDriver) -> Result<Self> {
    Ok(Self { state: driver.inner.observe(), watch: Some(Rc::clone(&driver.watch)) })
  }
}

impl ReplayDriver for WatchedDriver {
  type State = WatchedState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let mut watch = self.watch.borrow_mut();
    // Only the first action of a walk is an `init`. After a divergence, the rest of the walk says
    // nothing more.
    watch.walk_diverged &= !step.action_taken().starts_with("init");
    if watch.walk_diverged {
      return Ok(());
    }
    watch.current_action.clear();
    watch.current_action.push_str(step.action_taken());
    drop(watch);
    ReplayDriver::step(&mut self.inner, step)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for WatchedDriver {
  type State = WatchedState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

struct MutantCase {
  name: &'static str,
  init_action: &'static str,
  /// Every way in which the broken rule can show first: the actions, and the fields that differ.
  ways: &'static [(&'static [&'static str], &'static [&'static str])],
  /// How the values of these fields differ.
  differs: fn(&EmbassySignalState, &EmbassySignalState) -> bool,
}

const MUTANTS: &[MutantCase] = &[
  MutantCase {
    name: "loses-early-raise",
    init_action: "initLosesEarlyRaise",
    ways: &[
      // The wait ends in the adaptor, and the model still waits for the raise that it has lost.
      (&["pollWait0"], &["completed", "waiting0"]),
      (&["pollWait1"], &["completed", "waiting1"]),
      // The same for a limited wait. The model arms its timer, or keeps the armed one.
      (&["pollWait0"], &["armed", "completed", "waiting0"]),
      (&["pollWait1"], &["armed", "completed", "waiting1"]),
    ],
    differs: |model, rust| model.completed + 1 == rust.completed,
  },
  MutantCase {
    name: "keeps-ended-timer",
    init_action: "initKeepsEndedTimer",
    // The limited wait ends or is dropped, and only the adaptor clears its timer.
    ways: &[(&["pollWait0", "pollWait1", "dropWait0", "dropWait1"], &["armed"])],
    differs: |model, rust| model.armed.len() == rust.armed.len() + 1 && model.armed.is_superset(&rust.armed),
  },
  MutantCase {
    name: "wakes-dropped-wait",
    init_action: "initWakesDroppedWait",
    // Each of these raises the signal, and the model also wakes a wait that was dropped.
    ways: &[(&["notifyStep", "boundaryTryPostStep", "boundaryPostStep", "boundaryCloseStep"], &["wakes"])],
    differs: |model, rust| model.wakes > rust.wakes,
  },
  MutantCase {
    name: "counts-try-post-as-drop",
    init_action: "initCountsTryPostAsDrop",
    // The queue is full, and only the model counts the refused envelope as a silent drop.
    ways: &[(&["boundaryTryPostStep"], &["droppedEnvelopes"])],
    differs: |model, rust| model.dropped_envelopes == rust.dropped_envelopes + 1,
  },
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn embassy_host_signal_rejects_each_mutant() {
  for mutant in MUTANTS {
    let watch = Rc::new(RefCell::new(DivergenceWatch::default()));
    let driver = WatchedDriver { inner: EmbassySignalDriver::default(), watch: Rc::clone(&watch) };
    let config = Config {
      test_name: format!("embassy_host_signal_mutant_{}", mutant.name),
      gen_config: RunConfig {
        spec: String::from(SPEC),
        main: None,
        init: Some(String::from(mutant.init_action)),
        step: Some(String::from("step")),
        max_samples: Some(MUTANT_SAMPLES),
        max_steps: Some(STEPS),
        seed: String::from(SEED),
      },
    };
    let replay_result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
    } else {
      run_test(driver, config)
    };
    if let Err(error) = replay_result {
      panic!("mutant `{}` stopped the replay: {error:#}", mutant.name);
    }
    assert_every_divergence(mutant, &watch.take().found);
  }
}

/// Checks that some walk of `mutant` diverges, and that each one first diverges as `ways` lists.
fn assert_every_divergence(mutant: &MutantCase, found: &[WalkDivergence]) {
  assert!(!found.is_empty(), "mutant `{}` unexpectedly matched production Embassy adaptor", mutant.name);
  for WalkDivergence { action, fields, model, rust } in found {
    assert!(
      mutant.ways.iter().any(|(actions, expected)| actions.contains(&action.as_str()) && fields == expected)
        && (mutant.differs)(model, rust),
      "mutant `{}` diverged unexpectedly at `{action}` on {fields:?} (expected one of {:?}):\n  model: {model:?}\n  rust:  {rust:?}",
      mutant.name,
      mutant.ways,
    );
  }
}

/// Divergences that the watch records when the model of each walk differs from the adaptor as
/// `changes` says.
fn watched(changes: &[fn(&mut EmbassySignalState)]) -> Vec<WalkDivergence> {
  let rust = EmbassySignalDriver::default().observe();
  let watch = Rc::new(RefCell::new(DivergenceWatch::default()));
  for change in changes {
    let mut model = rust.clone();
    change(&mut model);
    *watch.borrow_mut() =
      DivergenceWatch { current_action: "boundaryTryPostStep".into(), found: watch.take().found, ..Default::default() };
    let model = WatchedState { state: model, watch: None };
    assert_eq!(model, WatchedState { state: rust.clone(), watch: Some(Rc::clone(&watch)) }, "the replay goes on");
  }
  watch.take().found
}

fn try_post_mutant() -> &'static MutantCase {
  MUTANTS.iter().find(|mutant| mutant.name == "counts-try-post-as-drop").expect("a listed mutant")
}

#[test]
fn a_listed_divergence_in_every_walk_is_accepted() {
  let one_drop: fn(&mut EmbassySignalState) = |model| model.dropped_envelopes += 1;
  assert_every_divergence(try_post_mutant(), &watched(&[one_drop, one_drop]));
}

#[test]
#[should_panic(expected = "diverged unexpectedly at `boundaryTryPostStep` on [\"wakes\"]")]
fn an_unlisted_divergence_after_a_listed_one_is_reported() {
  assert_every_divergence(
    try_post_mutant(),
    &watched(&[|model| model.dropped_envelopes += 1, |model| model.wakes += 1]),
  );
}

#[test]
#[should_panic(expected = "diverged unexpectedly at `boundaryTryPostStep` on [\"droppedEnvelopes\"]")]
fn a_listed_field_with_another_value_is_reported() {
  assert_every_divergence(try_post_mutant(), &watched(&[|model| model.dropped_envelopes += 2]));
}

#[test]
#[should_panic(expected = "unexpectedly matched production Embassy adaptor")]
fn a_mutant_that_never_diverges_is_reported() {
  assert_every_divergence(try_post_mutant(), &watched(&[|_| {}]));
}
