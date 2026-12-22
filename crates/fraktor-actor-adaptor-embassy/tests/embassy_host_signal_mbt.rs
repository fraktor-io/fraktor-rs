// SPDX-License-Identifier: Apache-2.0

//! 1:1 `quint-connect` model-based tests replaying
//! `specs/embassy_host_signal.qnt` directly against [`EmbassyWakeSignal`],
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
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

const SPEC: &str = "specs/embassy_host_signal.qnt";
const SEED: &str = "0x2063";
const SAMPLES: usize = 80;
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

impl Driver for EmbassySignalDriver {
  type State = EmbassySignalState;

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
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
  if let Err(err) = run_test(EmbassySignalDriver::default(), config) {
    panic!("embassy_host_signal replay failed: {err:#}");
  }
}

#[derive(Debug, Default)]
struct DivergenceWatch {
  current_step: usize,
  current_action: String,
  first_divergence: Option<(usize, String, EmbassySignalState, EmbassySignalState)>,
}

#[derive(Debug)]
struct WatchedState {
  state: EmbassySignalState,
  watch: Option<Rc<RefCell<DivergenceWatch>>>,
}

impl PartialEq for WatchedState {
  fn eq(&self, other: &Self) -> bool {
    if self.state == other.state {
      return true;
    }
    let watch = self.watch.as_ref().or(other.watch.as_ref());
    if let Some(watch) = watch {
      let mut slot = watch.borrow_mut();
      if slot.first_divergence.is_none() {
        let (model, rust) = if self.watch.is_some() {
          (other.state.clone(), self.state.clone())
        } else {
          (self.state.clone(), other.state.clone())
        };
        slot.first_divergence = Some((slot.current_step, slot.current_action.clone(), model, rust));
      }
    }
    false
  }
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

impl Driver for WatchedDriver {
  type State = WatchedState;

  fn step(&mut self, step: &Step) -> Result {
    {
      let mut watch = self.watch.borrow_mut();
      if step.action_taken.starts_with("init") {
        watch.current_step = 0;
      } else {
        watch.current_step += 1;
      }
      watch.current_action.clone_from(&step.action_taken);
    }
    self.inner.step(step)
  }
}

struct MutantCase {
  name: &'static str,
  init_action: &'static str,
  expected_field: &'static str,
  matches: fn(&str, &EmbassySignalState, &EmbassySignalState) -> bool,
}

fn loses_early_raise_differs(action: &str, model: &EmbassySignalState, rust: &EmbassySignalState) -> bool {
  (action == "pollWait0" || action == "pollWait1") && model.completed + 1 == rust.completed
}

fn keeps_ended_timer_differs(action: &str, model: &EmbassySignalState, rust: &EmbassySignalState) -> bool {
  matches!(action, "pollWait0" | "pollWait1" | "dropWait0" | "dropWait1") && model.armed.len() > rust.armed.len()
}

fn wakes_dropped_wait_differs(action: &str, model: &EmbassySignalState, rust: &EmbassySignalState) -> bool {
  matches!(action, "notifyStep" | "boundaryTryPostStep" | "boundaryPostStep" | "boundaryCloseStep")
    && model.wakes > rust.wakes
}

fn counts_try_post_as_drop_differs(action: &str, model: &EmbassySignalState, rust: &EmbassySignalState) -> bool {
  action == "boundaryTryPostStep" && model.dropped_envelopes == rust.dropped_envelopes + 1
}

const MUTANTS: &[MutantCase] = &[
  MutantCase {
    name: "loses-early-raise",
    init_action: "initLosesEarlyRaise",
    expected_field: "completed",
    matches: loses_early_raise_differs,
  },
  MutantCase {
    name: "keeps-ended-timer",
    init_action: "initKeepsEndedTimer",
    expected_field: "armed",
    matches: keeps_ended_timer_differs,
  },
  MutantCase {
    name: "wakes-dropped-wait",
    init_action: "initWakesDroppedWait",
    expected_field: "wakes",
    matches: wakes_dropped_wait_differs,
  },
  MutantCase {
    name: "counts-try-post-as-drop",
    init_action: "initCountsTryPostAsDrop",
    expected_field: "droppedEnvelopes",
    matches: counts_try_post_as_drop_differs,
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
        max_samples: Some(SAMPLES),
        max_steps: Some(STEPS),
        seed: String::from(SEED),
      },
    };
    let outcome = run_test(driver, config);
    let recorded = watch.borrow().first_divergence.clone();
    let (step, action, model, rust) = match (outcome, recorded) {
      | (Err(_), Some(divergence)) => divergence,
      | (Ok(()), _) => panic!("mutant `{}` unexpectedly matched production Embassy adaptor", mutant.name),
      | (Err(err), None) => {
        panic!("mutant `{}` failed without recording a state divergence: {err:#}", mutant.name)
      },
    };
    assert!(
      (mutant.matches)(&action, &model, &rust),
      "mutant `{}` diverged on unexpected field at step {step} action `{action}` (expected field `{}`):\n  model: {model:?}\n  rust:  {rust:?}",
      mutant.name,
      mutant.expected_field,
    );
  }
}
