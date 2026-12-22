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

// Replays `crates/fraktor-actor/specs/test_fsm_ref.qnt` traces from the fixed
// fixture `test_fsm_ref_traces.json` (written by scripts/test_fsm_ref_traces.py,
// which also says which traces it selects and why) on a real `TestFsmRef`, on a
// system with a 10 ms scheduler tick and a clock the test moves.
//
// The machine has the model's states: 1 without a state timeout, 2 with the
// finite default DEFAULT_MS, 3 with a default over the limit, and no state
// function for 9. It starts in the state the trace starts in. Every event it
// handles (an ordinary message, a named timer's message, a `StateTimeout`)
// moves to the step's target with the step's data, or stays when the target
// has no state function, and arms no state timer for it (`forMax(Infinite)`):
// the model leaves out the state timer an event's answer could arm.
//
// Before each step the clock moves to the step's reading. The steps:
// - `sendEvent`: an ordinary message through the mailbox, then a run.
// - `setState`: `TestFsmRef::set_state` on the calling thread; whether it
//   panics is compared with the model's `lastCall`.
// - `publicQueue`, `publicDirect`: the public `FsmControl::SetState` message,
//   told and run, or handed to the machine with `receive_directly`.
// - `startTimer`, `cancelTimer`: on the machine through the `TestFsmRef`.
// - `acceptNamed`, `acceptState`: the reading is the planned deadline of the
//   timer whose mark the model accepts; a run fires it and the machine handles
//   the mark. `timerDue`, `stateTimerDue`, `dropNamed`, `dropState`: nothing.
// - `restart`: a message whose handling panics; the guardian restarts it.
// - `setStateStartingTimer` (named runs only): `set_state` into the step's
//   target, whose transition handler starts the single timer the step names.
// - `settle` (named runs only): a run of the system.
//
// After each step the test compares the handle's snapshot of the state and
// the data, whether the state timer is active, the names of the active named
// timers, and whether a synchronous `set_state` panicked.
//
// The negative control replays traces of six mutants of the spec (a cancelled
// timer stays in the table, a named or a state mark is accepted whatever its
// generation, a restart keeps the named timers, an omitted timeout does not
// take state 2's default, a `set_state` first cancels the state timer as
// before #370), which the machine must reject.
//
// The named runs replay the spec's runs for three more fixes. The machine
// follows the fixed shape and must reject the shape before the fix: the
// timer a transition handler starts is in the table when `set_state` returns
// (#380), a `set_state` moves before it decides its panic (#390), and an
// event in a state without a state function fails before `when_unhandled`
// (#448), which the machine registers so that the shape before the fix
// could have moved it.

use core::time::Duration;
use std::fmt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::fsm::Fsm;
use fraktor_actor_kernel::kernel::actor::fsm::FsmState;
use fraktor_actor_kernel::kernel::actor::fsm::FsmTimeout;
use fraktor_actor_kernel::kernel::actor::fsm::FsmView;
use fraktor_actor_kernel::kernel::actor::fsm::StateTimeout;
use fraktor_actor_kernel::kernel::actor::fsm::FSM_TIMER_MAX_DELAY;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::test_support::fsm::{FsmControl, FsmDataSlot};
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::Clock;
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;
use fraktor_testkit::test_fsm_ref::TestFsmRef;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use serde::Deserialize;

use fraktor_actor::adaptor;
use std::thread;
const TICK: Duration = Duration::from_millis(10);
/// The finite default timeout of state 2 (`DEFAULT_MS` of the generator).
const DEFAULT_MS: u64 = 1_000_000_000;
const NAMES: [&str; 2] = ["a", "b"];
const REGISTERED: [u8; 3] = [1, 2, 3];
/// How long one replay may take before the test reports where it stopped.
const REPLAY_LIMIT: Duration = Duration::from_secs(60);

#[derive(Deserialize)]
struct Fixture {
  traces: Vec<Vec<Step>>,
  cancel_keeps: Vec<MutantTrace>,
  named_any_generation: Vec<MutantTrace>,
  state_any_generation: Vec<MutantTrace>,
  restart_keeps_timers: Vec<MutantTrace>,
  default_ignored: Vec<MutantTrace>,
  set_state_cancels_first: Vec<MutantTrace>,
  runs: Vec<NamedRun>,
}

#[derive(Deserialize)]
struct MutantTrace {
  steps: Vec<Step>,
  divergence_index: usize,
  unmutated: Compare,
}

/// A named run of the spec; `outcome` says whether the machine follows it
/// (`follows`) or departs from it (`rejects`).
#[derive(Deserialize)]
struct NamedRun {
  label: String,
  outcome: String,
  steps: Vec<Step>,
}

#[derive(Deserialize)]
struct Step {
  step: String,
  picks: Picks,
  time: u64,
  delay: u64,
  compare: Compare,
}

/// The picks of a step; a step that uses none of them carries "", 0, or false.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Picks {
  target: u8,
  next_data: u32,
  name: String,
  repeat: bool,
  use_name: bool,
  use_data: bool,
  arg: String,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Compare {
  snap_state: u8,
  snap_data: u32,
  st_active: bool,
  timers: Vec<String>,
  panicked: bool,
}

fn fixture() -> Fixture {
  serde_json::from_str(include_str!("test_fsm_ref_traces.json")).expect("decode the test fsm ref traces")
}

#[derive(Clone)]
struct ControlledClock(Arc<AtomicU64>);

impl ControlledClock {
  fn move_to(&self, ms: u64) -> Result<(), String> {
    let target = Duration::from_millis(ms).as_nanos() as u64;
    if target < self.0.load(Ordering::SeqCst) {
      return Err(format!("the plan moves the clock back to {ms} ms"));
    }
    self.0.store(target, Ordering::SeqCst);
    Ok(())
  }
}

impl Clock for ControlledClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

/// The target and the data of the event of the current step.
type Cell = Arc<Mutex<Option<(u8, u32)>>>;
/// The single timer the next transition handler starts, with its delay.
type TransitionTimer = Arc<Mutex<Option<(String, Duration)>>>;

#[derive(Clone, Copy)]
struct Ordinary;
#[derive(Clone, Copy)]
struct Crash;
#[derive(Clone, Copy)]
struct NamedTimerMessage;

fn transition(cell: &Cell, message: &Message) -> Option<FsmState<u8, u32>> {
  assert!(!message.is::<Crash>(), "the replay restarts the machine");
  if !(message.is::<Ordinary>() || message.is::<NamedTimerMessage>() || message.is::<StateTimeout>()) {
    return None;
  }
  let (target, data) = cell.lock().unwrap().expect("the step leaves its event before the machine runs");
  let next = if REGISTERED.contains(&target) { FsmState::goto(target).using(data) } else { FsmState::stay() };
  // A `stay` re-arms the current state's default too (over the limit in
  // state 3), so every answer leaves the state timer alone.
  Some(next.for_max(FsmTimeout::Infinite))
}

fn over_limit() -> Duration {
  FSM_TIMER_MAX_DELAY.checked_add(Duration::from_nanos(1)).expect("the limit is finite")
}

fn machine(start: u8, cell: Cell, transition_timer: TransitionTimer) -> Fsm<u8, u32> {
  let mut fsm = Fsm::new();
  fsm.start_with(start, 0);
  for (state, timeout) in [(1_u8, None), (2, Some(Duration::from_millis(DEFAULT_MS))), (3, Some(over_limit()))] {
    let cell = Arc::clone(&cell);
    fsm.when_with_state_timeout(
      state,
      timeout,
      move |_: &mut ActorContext<'_>, _: &FsmView<u8>, message: &Message, _: &u32| transition(&cell, message),
    );
  }
  // Reached only when a state function answers `None`, which these never do
  // for an event: the code before #448 also sent an event in state 9 here.
  fsm.when_unhandled(move |_: &mut ActorContext<'_>, _: &FsmView<u8>, message: &Message, _: &u32| {
    transition(&cell, message)
  });
  fsm.on_transition_with_view(move |_, view, _, _| {
    let started = transition_timer.lock().unwrap().take();
    if let Some((name, delay)) = started {
      view.start_single_timer(&name, Message::new(NamedTimerMessage), delay);
    }
  });
  fsm.initialize();
  fsm
}

struct World {
  system: ActorSystem,
  clock: ControlledClock,
  cell: Cell,
  transition_timer: TransitionTimer,
  fsm: TestFsmRef<u8, u32>,
}

impl World {
  fn new(start: u8) -> Self {
    // A `TestFsmRef` runs its machine on the calling-thread dispatcher, which
    // a `FraktorSpec` system defines; this system defines it the same way.
    let calling_thread =
      DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::CallingThread };
    let setup =
      ActorSystemSetup::empty().with_setup(SchedulerSettings::new(TICK)).and(Dispatchers::new(vec![calling_thread]));
    let mut system = ActorSystem::with_setup_and_failure_catcher(
      "TestFsmRefMbt",
      Arc::new(ChannelBoundary::new()),
      setup,
      Arc::new(UnwindCatcher),
    );
    adaptor::attach_wait_driver(&system);
    let clock = ControlledClock(Arc::new(AtomicU64::new(0)));
    system.set_clock(Arc::new(clock.clone()));
    let cell: Cell = Arc::new(Mutex::new(None));
    let for_machine = Arc::clone(&cell);
    let transition_timer = TransitionTimer::default();
    let timer_for_machine = Arc::clone(&transition_timer);
    let fsm =
      TestFsmRef::new(&mut system, move || machine(start, Arc::clone(&for_machine), Arc::clone(&timer_for_machine)));
    system.run_until_idle();
    Self { system, clock, cell, transition_timer, fsm }
  }

  fn event(&self, step: &Step) {
    *self.cell.lock().unwrap() = Some((step.picks.target, step.picks.next_data));
  }

  fn timeout(step: &Step) -> Result<Option<Duration>, String> {
    Ok(match step.picks.arg.as_str() {
      | "Omitted" => None,
      | "Finite" => Some(Duration::from_millis(step.delay)),
      | "Disabled" => Some(Duration::from_nanos(i64::MAX as u64)),
      | "OverLimit" => Some(over_limit()),
      | other => return Err(format!("unexpected timeout argument `{other}`")),
    })
  }

  fn name(step: &Step) -> Result<&str, String> {
    let name = step.picks.name.as_str();
    NAMES.iter().copied().find(|known| *known == name).ok_or_else(|| format!("unexpected timer name `{name}`"))
  }

  /// Runs the step and answers whether a `set_state` on the calling thread
  /// panicked.
  fn apply(&mut self, step: &Step) -> Result<bool, String> {
    self.clock.move_to(step.time)?;
    let picks = &step.picks;
    let state = picks.use_name.then_some(picks.target);
    let data = picks.use_data.then_some(picks.next_data);
    match step.step.as_str() {
      | "init" | "timerDue" | "stateTimerDue" | "dropNamed" | "dropState" => {},
      | "sendEvent" => {
        self.event(step);
        self.fsm.tell(Ordinary, self.system.dead_letters());
        self.system.run_until_idle();
      },
      | "acceptNamed" | "acceptState" => {
        self.event(step);
        self.system.run_until_idle();
      },
      | "setState" => {
        let timeout = Self::timeout(step)?;
        let fsm = &self.fsm;
        let panicked = catch_unwind(AssertUnwindSafe(|| fsm.set_state(state, data, timeout))).is_err();
        return Ok(panicked);
      },
      | "publicQueue" | "publicDirect" => {
        // Number 0 leaves the handle's processed number where it is: a higher
        // number would pass the sentinels `TestFsmRef` numbers from the same
        // count, and its later calls would stop waiting for them.
        let control =
          FsmControl::SetState { sequence: 0, state, data: data.map(FsmDataSlot::new), timeout: Self::timeout(step)? };
        let sender = self.system.dead_letters();
        if step.step == "publicDirect" {
          let _outcome = self.system.downgrade().receive_directly(&self.fsm.actor_ref(), Message::new(control), sender);
        } else {
          self.fsm.tell(control, sender);
          self.system.run_until_idle();
        }
      },
      | "setStateStartingTimer" => {
        let name = Self::name(step)?.to_string();
        *self.transition_timer.lock().unwrap() = Some((name, Duration::from_millis(step.delay)));
        let fsm = &self.fsm;
        return Ok(catch_unwind(AssertUnwindSafe(|| fsm.set_state(state, data, None))).is_err());
      },
      | "settle" => self.system.run_until_idle(),
      | "startTimer" => {
        let name = Self::name(step)?;
        let delay = Duration::from_millis(step.delay);
        if picks.repeat {
          self.fsm.start_timer_with_fixed_delay(name, Message::new(NamedTimerMessage), delay);
        } else {
          self.fsm.start_single_timer(name, Message::new(NamedTimerMessage), delay);
        }
      },
      | "cancelTimer" => self.fsm.cancel_timer(Self::name(step)?),
      | "restart" => {
        self.fsm.tell(Crash, self.system.dead_letters());
        self.system.run_until_idle();
      },
      | other => return Err(format!("unexpected step `{other}`")),
    }
    Ok(false)
  }

  fn observe(&self, panicked: bool) -> Compare {
    Compare {
      snap_state: self.fsm.state_name(),
      snap_data: self.fsm.state_data(),
      st_active: self.fsm.is_state_timer_active(),
      timers: NAMES.iter().filter(|name| self.fsm.is_timer_active(name)).map(|name| name.to_string()).collect(),
      panicked,
    }
  }
}

impl Drop for World {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

/// How far a replay has gone, for the report of one that does not answer.
type Progress = Arc<Mutex<String>>;

#[derive(Debug)]
enum ReplayFailure {
  CannotReplay(String),
  Diverged { index: usize, action: String, time: u64, observed: Compare, model: Compare },
}

impl fmt::Display for ReplayFailure {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::CannotReplay(reason) => f.write_str(reason),
      | Self::Diverged { index, action, time, observed, model } => {
        write!(f, "step {index} ({action}) at {time} ms: observed {observed:?}, the model {model:?}")
      },
    }
  }
}

fn replay(trace: Vec<Step>, progress: &Progress) -> Result<(), ReplayFailure> {
  let start = trace.first().ok_or_else(|| ReplayFailure::CannotReplay("an empty trace".to_owned()))?.compare.snap_state;
  let mut world = World::new(start);
  for (index, step) in trace.into_iter().enumerate() {
    *progress.lock().unwrap() = format!("step {index} ({}) at {} ms", step.step, step.time);
    let panicked = world
      .apply(&step)
      .map_err(|error| ReplayFailure::CannotReplay(format!("step {index} ({}): {error}", step.step)))?;
    let observed = world.observe(panicked);
    if observed != step.compare {
      return Err(ReplayFailure::Diverged { index, action: step.step, time: step.time, observed, model: step.compare });
    }
  }
  Ok(())
}

/// Replays `trace` on a thread of its own, and fails with the step it had
/// reached when it does not answer within the scaled replay limit.
fn replay_within_limit(label: &str, trace: Vec<Step>) -> Result<(), ReplayFailure> {
  let progress: Progress = Arc::new(Mutex::new(String::from("before the first step")));
  let (answer, answered) = mpsc::channel();
  let reached = Arc::clone(&progress);
  thread::spawn(move || {
    let _ = answer.send(replay(trace, &reached));
  });
  let replay_limit = TestTimeFactor::from_env().dilated(REPLAY_LIMIT);
  match answered.recv_timeout(replay_limit) {
    | Ok(result) => result,
    | Err(_) => panic!("{label}: no answer within {replay_limit:?}, last at {}", progress.lock().unwrap()),
  }
}

#[test]
fn test_fsm_ref_replays_the_selected_traces() {
  let fixture = fixture();
  assert!(!fixture.traces.is_empty(), "the fixture holds traces");
  for (index, trace) in fixture.traces.into_iter().enumerate() {
    if let Err(departure) = replay_within_limit(&format!("trace {index}"), trace) {
      panic!("trace {index}: {departure}");
    }
  }
}

#[test]
fn test_fsm_ref_rejects_each_mutant() {
  let fixture = fixture();
  for (name, traces) in [
    ("cancel_keeps", fixture.cancel_keeps),
    ("named_any_generation", fixture.named_any_generation),
    ("state_any_generation", fixture.state_any_generation),
    ("restart_keeps_timers", fixture.restart_keeps_timers),
    ("default_ignored", fixture.default_ignored),
    ("set_state_cancels_first", fixture.set_state_cancels_first),
  ] {
    assert!(!traces.is_empty(), "{name}: the fixture holds traces of the mutant");
    for (index, trace) in traces.into_iter().enumerate() {
      let label = format!("{name} trace {index}");
      match replay_within_limit(&label, trace.steps) {
        | Err(ReplayFailure::Diverged { index, action, observed, .. }) => {
          assert_eq!(index, trace.divergence_index, "{label}: first differs at the wrong step ({action})");
          assert_eq!(observed, trace.unmutated, "{label}: unexpected state at step {index} ({action})");
        },
        | Err(failure) => panic!("{label}: {failure}"),
        | Ok(()) => panic!("{label}: the machine follows the mutant"),
      }
    }
  }
}

fn named_runs(outcome: &str) -> Vec<NamedRun> {
  let runs: Vec<NamedRun> = fixture().runs.into_iter().filter(|run| run.outcome == outcome).collect();
  assert!(!runs.is_empty(), "the fixture holds named runs the machine {outcome}");
  runs
}

#[test]
fn test_fsm_ref_replays_the_named_runs() {
  for run in named_runs("follows") {
    if let Err(departure) = replay_within_limit(&run.label, run.steps) {
      panic!("{}: {departure}", run.label);
    }
  }
}

#[test]
fn test_fsm_ref_rejects_the_shapes_before_the_fixes() {
  for run in named_runs("rejects") {
    match replay_within_limit(&run.label, run.steps) {
      | Err(ReplayFailure::Diverged { index: 1, action, observed, model, .. }) => match run.label.as_str() {
        | "transition_timer_deferred" => {
          assert_eq!(action, "setStateStartingTimer");
          assert_eq!(observed.timers, ["a"]);
          assert!(model.timers.is_empty());
        },
        | "bug_queued_set_state" => {
          assert_eq!((action.as_str(), observed.snap_state, model.snap_state), ("setState", 1, 9));
        },
        | "bug_unhandled_in_missing_state" => {
          assert_eq!(action, "sendEvent");
          assert_eq!((observed.snap_state, observed.snap_data), (9, 0));
          assert_eq!((model.snap_state, model.snap_data), (1, 1));
        },
        | label => panic!("unknown negative run {label}"),
      },
      | Err(departure) => panic!("{}: departs elsewhere: {departure}", run.label),
      | Ok(()) => panic!("{}: the machine follows the shape before the fix", run.label),
    }
  }
}
