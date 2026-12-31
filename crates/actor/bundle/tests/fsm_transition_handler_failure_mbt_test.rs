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
//! `../kernel/specs/interface/fsm_transition_handler_failure_contract.qnt` on real actor systems
//! (#3040).
//!
//! The machine has three transition handlers, and the second one starts a timer that the scheduler
//! refuses when the walk says so. The state functions, the handlers, the listener, and the sender of
//! the events note what they hear in one list, so the replay compares the order as well. The state
//! timeout is read from the scheduler, and the state from the `CurrentState` that a new listener is
//! told, because an event would start the timeout again. The system has no failure catcher, so a
//! panic ends the test.

mod support {
  mod no_catcher_boundary;
  mod replay_trail;

  pub(super) use no_catcher_boundary::NoCatcherBoundary;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::{
  cell::RefCell,
  io, mem,
  rc::Rc,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, PoisonError,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    error::FsmInitializationError,
    fsm::{
      CurrentState, Fsm, FsmState, SubscribeTransitionCallBack, Transition, UnsubscribeTransitionCallBack,
      FSM_TIMER_MAX_DELAY,
    },
    scheduler::{Cancellable, ScheduleError, Scheduler, SchedulerTask, TaskExecutor},
    setup::{ActorSystemSetup, SchedulerSetup},
    supervision::{ActorError, Directive, FailureCause, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  message::Message,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::Deserialize;
use support::{differences_after, Compared, Differences, Fields, NoCatcherBoundary, Trail};

const SPEC: &str = "../kernel/specs/interface/fsm_transition_handler_failure_contract.qnt";
const SEED: &str = "0x3040";
/// The random walks of a replay, and the steps of each.
const WALKS: (usize, usize) = (60, 6);

const STATE_TIMEOUT: Duration = Duration::from_secs(60);
const TAKEN: Duration = Duration::from_secs(1);
/// One nanosecond more than the scheduler takes.
const REFUSED: Duration = FSM_TIMER_MAX_DELAY.checked_add(Duration::from_nanos(1)).unwrap();

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Phase {
  NotStarted,
  Running,
  Ended,
}

/// A state of the machine, or no answer.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Place {
  Nowhere,
  A,
  B,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Cause {
  #[serde(rename = "NoCause")]
  Nothing,
  Refusal,
  FailedStart,
}

/// One thing that a step did.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Effect {
  Handled { at: Place, data: u32 },
  Replied,
  FirstHeard { from: Place, to: Place },
  Refused,
  LaterHeard { from: Place, to: Place },
  Notified { from: Place, to: Place },
  Told(Place),
}

/// What an observer sees after a step.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  phase: Phase,
  at: Place,
  has_timeout: bool,
  effects: Vec<Effect>,
  cause: Cause,
}

impl Fields for Seen {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("phase", format!("{:?}", self.phase)),
      ("at", format!("{:?}", self.at)),
      ("hasTimeout", self.has_timeout.to_string()),
      ("effects", format!("{:?}", self.effects)),
      ("cause", format!("{:?}", self.cause)),
    ]
  }
}

/// A reservation that stands until it is cancelled.
#[derive(Default)]
struct Reservation(AtomicBool);

impl Cancellable for Reservation {
  fn cancel(&self) -> bool {
    !self.0.swap(true, Ordering::SeqCst)
  }

  fn is_cancelled(&self) -> bool {
    self.0.load(Ordering::SeqCst)
  }
}

/// A scheduler that notes the delays of its tasks and runs none of them. It refuses a delay beyond
/// the limit of Pekko's scheduler.
#[derive(Default)]
struct HeldScheduler(Mutex<Vec<(Duration, Arc<Reservation>)>>);

impl HeldScheduler {
  /// How many reservations with this delay stand.
  fn standing(&self, delay: Duration) -> usize {
    let reserved = self.0.lock().unwrap_or_else(PoisonError::into_inner);
    reserved.iter().filter(|(found, reservation)| *found == delay && !reservation.is_cancelled()).count()
  }

  fn reserve(&self, delay: Duration) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    if delay > FSM_TIMER_MAX_DELAY {
      return Err(ScheduleError::DelayTooLong(format!("{delay:?} is too long")));
    }
    let reservation = Arc::new(Reservation::default());
    self.0.lock().unwrap_or_else(PoisonError::into_inner).push((delay, Arc::clone(&reservation)));
    Ok(reservation)
  }
}

impl Scheduler for HeldScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.reserve(delay)
  }

  fn schedule_with_fixed_delay(
    &self,
    initial_delay: Duration,
    _delay: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.reserve(initial_delay)
  }

  fn schedule_at_fixed_rate(
    &self,
    initial_delay: Duration,
    _interval: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.reserve(initial_delay)
  }

  fn max_frequency(&self) -> f64 {
    1_000.0
  }
}

/// A list that the actors of a system add to.
struct Notes<T>(Arc<Mutex<Vec<T>>>);

impl<T> Clone for Notes<T> {
  fn clone(&self) -> Self {
    Self(Arc::clone(&self.0))
  }
}

impl<T> Notes<T> {
  fn new() -> Self {
    Self(Arc::new(Mutex::new(Vec::new())))
  }

  fn add(&self, note: T) {
    self.0.lock().unwrap_or_else(PoisonError::into_inner).push(note);
  }

  fn take(&self) -> Vec<T> {
    mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner))
  }
}

/// The machine, which enters its first state when it starts.
struct Machine(Fsm<Place, u32>);

impl Machine {
  fn new(context: &mut ActorContext<'_>, effects: &Notes<Effect>, refuses: &Arc<AtomicBool>) -> Self {
    let mut fsm = Fsm::new(context);
    fsm.start_with(Place::A, 0);
    for (state, other) in [(Place::A, Place::B), (Place::B, Place::A)] {
      let handled = effects.clone();
      fsm.when_with_state_timeout(state, Some(STATE_TIMEOUT), move |_, view, event, data| {
        handled.add(Effect::Handled { at: *view.state_name(), data: *data });
        Ok(match event.downcast_ref::<&'static str>() {
          | Some(&"move") => Some(FsmState::goto(other).using(*data + 1).replying("replied")),
          | Some(&"stay") => Some(FsmState::stay()),
          | _ => None,
        })
      });
    }
    let first = effects.clone();
    fsm.on_transition(move |_, from, to| first.add(Effect::FirstHeard { from: *from, to: *to }));
    let (refused, refuses) = (effects.clone(), Arc::clone(refuses));
    fsm.on_transition_with_view(move |_, view, _, _| {
      let delay = if refuses.load(Ordering::SeqCst) { REFUSED } else { TAKEN };
      view.start_single_timer("timer", Message::new("due"), delay).inspect_err(|_| refused.add(Effect::Refused))?;
      Ok(())
    });
    let later = effects.clone();
    fsm.on_transition(move |_, from, to| later.add(Effect::LaterHeard { from: *from, to: *to }));
    Self(fsm)
  }
}

impl Actor for Machine {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.0.initialize(context)?;
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.receive(context, message)
  }
}

/// Reads what the machine failed with. A running machine goes on, and one that did not start stops.
fn decide(cause: &FailureCause) -> (Cause, Directive) {
  if cause.is::<ScheduleError>() {
    return (Cause::Refusal, Directive::Resume);
  }
  let is_refusal = |error: &FsmInitializationError| matches!(error, FsmInitializationError::TransitionHandler(thrown) if thrown.is::<ScheduleError>());
  let start = cause.cause().and_then(|start| start.with_ref(is_refusal).ok().flatten());
  assert_eq!(start, Some(true), "the machine failed with {cause:?}");
  (Cause::FailedStart, Directive::Stop)
}

struct Supervisor {
  machine: Props,
  causes: Notes<Cause>,
  started: Notes<ActorRef>,
}

impl Actor for Supervisor {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let causes = self.causes.clone();
    SupervisorStrategy::one_for_one(1000).with_decider(move |_: &ActorRef, failure: &FailureCause| {
      let (cause, directive) = decide(failure);
      causes.add(cause);
      directive
    })
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.started.add(context.actor_of(self.machine.clone(), "machine")?);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct World {
  system: ActorSystem,
  scheduler: Arc<HeldScheduler>,
  /// Whether the scheduler refuses the timer of the second handler.
  refuses: Arc<AtomicBool>,
  effects: Notes<Effect>,
  causes: Notes<Cause>,
  machine: Option<ActorRef>,
  listener: ActorRef,
  asker: ActorRef,
  /// Subscribes for one `CurrentState` at a time.
  prober: ActorRef,
  told: Notes<Place>,
  seen: Seen,
}

impl World {
  fn new() -> Self {
    let scheduler = Arc::new(HeldScheduler::default());
    let given = Arc::clone(&scheduler);
    let setup = ActorSystemSetup::empty()
      .with_setup(SchedulerSetup::new(move |_, _, _| Arc::clone(&given) as Arc<dyn Scheduler>));
    let mut system =
      ActorSystem::with_setup("fsm-transition-handler-failure", Arc::new(NoCatcherBoundary::new()), setup);
    let effects = Notes::new();
    let heard = effects.clone();
    let listener = system.function_ref("listener", move |_: Option<&ActorRef>, message: Message| {
      if let Some(current) = message.downcast_ref::<CurrentState<Place>>() {
        heard.add(Effect::Told(current.state));
      } else if let Some(Transition { from, to, .. }) = message.downcast_ref::<Transition<Place>>() {
        heard.add(Effect::Notified { from: *from, to: *to });
      }
    });
    let replies = effects.clone();
    let asker = system.function_ref("asker", move |_: Option<&ActorRef>, message: Message| {
      assert_eq!(message.downcast_ref(), Some(&"replied"));
      replies.add(Effect::Replied);
    });
    let told = Notes::new();
    let answers = told.clone();
    let prober = system.function_ref("prober", move |_: Option<&ActorRef>, message: Message| {
      answers.add(message.downcast_ref::<CurrentState<Place>>().map_or(Place::Nowhere, |current| current.state));
    });
    let seen = Seen {
      phase: Phase::NotStarted,
      at: Place::Nowhere,
      has_timeout: false,
      effects: Vec::new(),
      cause: Cause::Nothing,
    };
    Self {
      system,
      scheduler,
      refuses: Arc::default(),
      effects,
      causes: Notes::new(),
      machine: None,
      listener,
      asker,
      prober,
      told,
      seen,
    }
  }

  fn start(&mut self, refuses: bool) {
    self.refuses.store(refuses, Ordering::SeqCst);
    let (effects, refuses) = (self.effects.clone(), Arc::clone(&self.refuses));
    let machine = Props::with_context(move |context| Machine::new(context, &effects, &refuses));
    let (causes, started) = (self.causes.clone(), Notes::new());
    let child = started.clone();
    self.system.actor_of(Props::new(move || Supervisor {
      machine: machine.clone(),
      causes: causes.clone(),
      started: started.clone(),
    }));
    self.system.run_until_idle();
    self.machine = child.take().pop();
    self.look();
  }

  fn send(&mut self, event: &'static str, refuses: bool) {
    self.refuses.store(refuses, Ordering::SeqCst);
    self.machine().tell(event, self.asker.clone());
    self.system.run_until_idle();
    self.look();
  }

  fn subscribe(&mut self) {
    self.machine().tell(SubscribeTransitionCallBack(self.listener.clone()), self.asker.clone());
    self.system.run_until_idle();
    self.look();
  }

  fn machine(&self) -> &ActorRef {
    self.machine.as_ref().expect("the walk has started the machine")
  }

  /// Reads what the last step did.
  fn look(&mut self) {
    let effects = self.effects.take();
    let cause = match self.causes.take().as_slice() {
      | [] => Cause::Nothing,
      | [cause] => *cause,
      | more => panic!("a step fails once, not as {more:?}"),
    };
    let timeouts = self.scheduler.standing(STATE_TIMEOUT);
    assert!(timeouts <= 1, "{timeouts} state timeouts wait");
    let has_ended = self.system.is_actor_terminated(self.machine());
    let phase = if has_ended { Phase::Ended } else { Phase::Running };
    self.seen = Seen { phase, at: self.place(), has_timeout: timeouts == 1, effects, cause };
  }

  /// Asks for the state as a listener, which leaves the state timeout alone.
  fn place(&mut self) -> Place {
    self.machine().tell(SubscribeTransitionCallBack(self.prober.clone()), self.asker.clone());
    self.machine().tell(UnsubscribeTransitionCallBack(self.prober.clone()), self.asker.clone());
    self.system.run_until_idle();
    self.told.take().pop().unwrap_or(Place::Nowhere)
  }
}

impl Drop for World {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

struct FailureDriver {
  trail: Rc<RefCell<Trail>>,
  world: World,
}

fn picked(step: &dyn StepView) -> ReplayResult<bool> {
  let value = step.nondet_pick("refuses").ok_or_else(|| io::Error::other("the step picks no `refuses`"))?;
  Ok(bool::deserialize(value.clone())?)
}

impl State<FailureDriver> for Compared<Seen> {
  fn from_driver(driver: &FailureDriver) -> ReplayResult<Self> {
    Ok(Self::observed(driver.world.seen.clone(), &driver.trail))
  }
}

impl ReplayDriver for FailureDriver {
  type State = Compared<Seen>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["state"], nondet: &[] })
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    if !self.trail.borrow_mut().begin(step.action_taken()) {
      return Ok(());
    }
    match step.action_taken() {
      | "init" => self.world = World::new(),
      | "start" => self.world.start(picked(step)?),
      | "mutantInitializeGoesOn" => self.world.start(true),
      | "subscribe" => self.world.subscribe(),
      | "stay" => self.world.send("stay", true),
      | "move" => self.world.send("move", picked(step)?),
      | "mutantLaterHandlerHears"
      | "mutantListenerHears"
      | "mutantMoveIsMade"
      | "mutantTimeoutStarts"
      | "mutantReplyIsKept"
      | "mutantFailureIsHidden" => self.world.send("move", true),
      | "idle" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for FailureDriver {
  type State = Compared<Seen>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays walks that take the steps of the action `step`.
fn replay(step: &str, mode: ReplayMode) -> (usize, Differences) {
  let trail = Rc::default();
  let driver = FailureDriver { trail: Rc::clone(&trail), world: World::new() };
  let config = Config {
    test_name: step.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some("fsm_transition_handler_failure_contract".to_owned()),
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(WALKS.0),
      max_steps: Some(WALKS.1),
      seed: SEED.to_owned(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let outcome = trail.borrow().outcome();
  outcome
}

fn assert_matches_the_model(mode: ReplayMode) {
  let (steps, differences) = replay("step", mode);
  assert_eq!(steps, WALKS.0 * (WALKS.1 + 1), "every step of every walk is replayed");
  assert_eq!(differences, Differences::new(), "the machine follows the model");
}

/// The ways in which a walk may leave a broken model. Each is every field that differs then, with its
/// value in the model and its value in the system.
type Ways<'a> = &'a [&'a [(&'static str, &'a str, &'a str)]];

/// Each broken action parts from the machine at its own step, in the fields that it breaks.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  let started = "[FirstHeard { from: A, to: A }, Refused]";
  let went_on = "[FirstHeard { from: A, to: A }, Refused, LaterHeard { from: A, to: A }]";
  let broken: [(&str, Ways<'_>); 4] = [
    ("MoveIsMade", &[&[("at", "A", "B")], &[("at", "B", "A")]]),
    ("TimeoutStarts", &[&[("hasTimeout", "true", "false")]]),
    ("FailureIsHidden", &[&[("cause", "Nothing", "Refusal")]]),
    (
      "InitializeGoesOn",
      &[&[
        ("phase", "Running", "Ended"),
        ("at", "A", "Nowhere"),
        ("hasTimeout", "true", "false"),
        ("effects", went_on, started),
        ("cause", "Nothing", "FailedStart"),
      ]],
    ),
  ];
  for (name, found) in broken {
    let (_, differences) = replay(&format!("mutantStep{name}"), mode);
    let expected: Differences =
      found.iter().flat_map(|found| differences_after(&format!("mutant{name}"), found)).collect();
    assert_eq!(differences, expected, "{name}");
  }

  for (name, effect, only_in_the_model) in
    [("LaterHandlerHears", "LaterHeard", true), ("ListenerHears", "Notified", true), ("ReplyIsKept", "Replied", false)]
  {
    let (_, differences) = replay(&format!("mutantStep{name}"), mode);
    let action = format!("mutant{name}");
    assert!(!differences.is_empty(), "{name}: no walk parts from the machine");
    for (parting, fields) in &differences {
      assert_eq!(*parting, action, "{name}: the action that parts from the machine");
      let [("effects", model, machine)] = fields.iter().collect::<Vec<_>>()[..] else {
        panic!("{name}: the effects alone differ, not {fields:?}");
      };
      assert_eq!(model.contains(effect), only_in_the_model, "{name}: `{effect}` in the model's {model}");
      assert_eq!(machine.contains(effect), !only_in_the_model, "{name}: `{effect}` in the machine's {machine}");
      assert!(machine.ends_with("Refused]"), "{name}: nothing follows the refusal in {machine}");
    }
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_transition_handler_failure_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_transition_handler_failure_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
}

#[test]
fn fsm_transition_handler_failure_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn fsm_transition_handler_failure_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}
