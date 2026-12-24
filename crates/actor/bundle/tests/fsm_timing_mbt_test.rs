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

// Replays `specs/fsm_timing.qnt` traces from the fixed fixture
// `fsm_timing_traces.json` (written by scripts/fsm_timing_traces.py, which
// also says which traces it selects and why) on a real `Fsm` behind a
// `TestFsmRef`, with a clock the test moves. Random traces use the
// default 10 ms tick. The named runs also use a 20 ms system.
//
// The machine has the model's states: 0 without a state timeout, 1 and 2
// with the default timeout DEFAULT_MS, and no state function for 9. Every
// event it handles (an ordinary message, a named timer's message, a
// `StateTimeout`) makes the transition the trace picked for that step, which
// the test leaves in a shared cell before the step.
//
// Before each step the clock moves to the step's reading. The steps:
// - `ordinary`: the message goes to the mailbox and the system runs.
// - `start:*`, `cancel:*`: `TestFsmRef` starts (with the planned delay) or
//   cancels the named timer on the machine, outside its receive.
// - `acceptNamed`, `acceptState`: the reading is the planned deadline of the
//   timer whose mark the model accepts, so running the system fires the timer
//   and the machine handles its mark.
// - `namedDue`, `stateDue`, `drop*`: nothing. The generator fires a timer late,
//   at the step that accepts its mark; a mark the model drops came from a
//   timer the machine has already cancelled, replaced, or left behind.
// - `restart`: a message whose handling panics; the guardian restarts the
//   machine. `stop`: `ActorSystem::stop`. `stopFromState`: an ordinary
//   message the machine handles with `FsmState::stop()`.
// - `crashQueued`, `ordinaryQueued`: the failing message, and an ordinary
//   message, told without a run. The failure suspends the mailbox until the
//   guardian restarts the machine, so the ordinary message waits behind it.
//   The test does not compare after them, as the machine has not run them.
// - `receiveStateMark`: the clock moves to the state timer's deadline and the
//   system runs. The executor fires the timer before it runs the guardian, so
//   the mark waits behind both and the new instance takes it after them.
// - `startFromRequest`: a message from a requester, on which the machine
//   starts the named timer (the requester is the one Pekko must not forward
//   the timer's message to).
//
// After each step the test compares whether the machine is alive and, while
// it is, its state, whether its state timer is active, and the names of its
// active named timers.
//
// Fixed timer runs drive PoisonPill deadlines. An expired PoisonPill
// bypasses the named mark's generation check, so actor termination
// exposes a cancellation that reached the scheduler too late.
//
// The Pekko boundary runs also say which named timers are reserved. The
// scheduler holds the message of a timer until it has sent it or the timer
// is cancelled, so the test looks at which messages still exist. A
// `PoisonPill` cannot show that. The runs that look at the reservations take
// a message that can, and no timer of theirs that stands for a `PoisonPill`
// comes due.
//
// The random negative controls replay traces of six mutants of the spec
// (scripts/quint_fsm_timing_cases.py: M01, M02, M03 select the state timer
// wrongly, M09 keeps a cancelled timer, M14 keeps an accepted single timer,
// M22 keeps the named timers over a restart), which the machine must reject.
// Named runs also check the stop reason, cancellation on unwind,
// zero-period rejection, and the deadline limit.
//
// Three named runs check the shapes before four fixes, each against the
// mutant that stands for it: a prior instance's state mark is dropped when
// the new instance has no state timer (G1, the guard #356 removed) or comes
// from another instance (M06, #424); the stop clears the state timer slot
// (M13, #361), which the test reads through an `FsmHandle` of its own on a
// plain actor, since `TestFsmRef` refuses to read a stopped machine; and
// the accepted named timer's message comes from the requester or goes on to
// it (M31, M32, #369), which the test sees in the sender the machine reads
// and in what the requester receives.

use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::collections::VecDeque;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex, Weak};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::fsm::Fsm;
use fraktor_actor_kernel::kernel::actor::fsm::FsmState;
use fraktor_actor_kernel::kernel::actor::fsm::FsmTimeout;
use fraktor_actor_kernel::kernel::actor::fsm::FsmView;
use fraktor_actor_kernel::kernel::actor::fsm::StateTimeout;
use fraktor_actor_kernel::kernel::actor::fsm::SubscribeTransitionCallBack;
use fraktor_actor_kernel::kernel::actor::fsm::Transition;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{Directive, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::test_support::fsm::FsmHandle;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::supervision::RunOutcome;
use fraktor_actor_port::Clock;
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;
use fraktor_testkit::test_fsm_ref::TestFsmRef;
use serde::Deserialize;

use fraktor_actor::adaptor;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::mem;
use std::thread;
const DEFAULT_TICK_MS: u64 = 10;
/// The default state timeout of states 1 and 2 (`DEFAULT_MS` of the generator).
const DEFAULT_MS: u64 = 1_000_000_000;
const NAMES: [&str; 2] = ["a", "b"];
/// How long one replay may take before the test reports where it stopped.
const REPLAY_LIMIT: Duration = Duration::from_secs(60);
const CANCEL_HANDLER_FAILURE: &str = "cancelled the timer before failing";

#[derive(Deserialize)]
struct Fixture {
  traces: Vec<Vec<Step>>,
  m01: Vec<Vec<Step>>,
  m02: Vec<Vec<Step>>,
  m03: Vec<Vec<Step>>,
  m09: Vec<Vec<Step>>,
  m14: Vec<Vec<Step>>,
  m22: Vec<Vec<Step>>,
  recorded_reason: Vec<Step>,
  stop_from_state: Vec<Step>,
  m33: Vec<Step>,
  m34: Vec<Step>,
  prior_state_mark: Vec<Step>,
  g1: Vec<Step>,
  m06: Vec<Step>,
  stop_slot: Vec<Step>,
  m13: Vec<Step>,
  named_dispatch: Vec<Step>,
  m31: Vec<Step>,
  m32: Vec<Step>,
  initialize_default_timeout: Vec<Step>,
  replying_on_stop: Vec<Step>,
  replying_on_missing_state: Vec<Step>,
  when_unhandled_replacement: Vec<Step>,
  timer_boundaries: Vec<TimerBoundary>,
}

#[derive(Deserialize)]
struct TimerBoundary {
  run: String,
  tick_ms: u64,
  steps: Vec<Step>,
  mutants: Vec<MutantTrace>,
}

#[derive(Deserialize)]
struct MutantTrace {
  ident: String,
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
struct Picks {
  kind: String,
  target: u8,
  ov: String,
  name: String,
  repeat: bool,
  #[serde(default)]
  handler: String,
  #[serde(default, rename = "unhandledEv")]
  unhandled_ev: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Compare {
  alive: bool,
  state: u8,
  #[serde(rename = "stActive")]
  st_active: bool,
  timers: Vec<String>,
  #[serde(default)]
  replies: Vec<u8>,
  #[serde(default)]
  failure: String,
  /// The deliveries of the named timer messages of the step, as (to, from);
  /// only the run that starts the timer from a request has them.
  #[serde(default)]
  dispatch: Option<Vec<Vec<String>>>,
  #[serde(default)]
  boundary: Option<BoundaryObservation>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BoundaryObservation {
  scheduled: Vec<String>,
  noticed: Vec<u8>,
  stopped_fires: usize,
}

#[derive(Default)]
struct BoundaryEvents {
  notices: Arc<Mutex<Vec<u8>>>,
  dead_letters: Arc<Mutex<Vec<ActorRef>>>,
}

impl BoundaryEvents {
  fn attach(world: &mut World) -> Self {
    let result = Self::default();
    let notices = result.notices.clone();
    let dead_letters = result.dead_letters.clone();
    let collector = world.system.function_ref("boundary", move |_: Option<&ActorRef>, message: Message| {
      if let Some(notice) = message.downcast_ref::<Transition<u8>>() {
        notices.lock().unwrap().push(notice.to);
      } else if let Some(letter) = message.downcast_ref::<DeadLetter>() {
        if letter.message().payload_type_name().ends_with("::FsmTimerMark") {
          dead_letters.lock().unwrap().push(letter.recipient().clone());
        }
      }
    });
    assert!(world.system.event_stream().subscribe(Some(collector.clone()), EventClass::of::<DeadLetter>()));
    world.fsm.tell(SubscribeTransitionCallBack(collector), world.system.dead_letters());
    world.system.run_until_idle();
    result
  }

  fn observe(&self, world: &World) -> BoundaryObservation {
    let actor = world.fsm.actor_ref();
    BoundaryObservation {
      scheduled: world.reserved_timers(),
      noticed: mem::take(&mut *self.notices.lock().unwrap()),
      stopped_fires: mem::take(&mut *self.dead_letters.lock().unwrap())
        .into_iter()
        .filter(|target| target == &actor)
        .count(),
    }
  }
}

fn fixture() -> Fixture {
  itf::from_str(include_str!("fsm_timing_traces.json")).expect("decode the fsm timing traces")
}

#[derive(Clone)]
struct ControlledClock(Arc<AtomicU64>);

impl ControlledClock {
  fn move_to(&self, ms: u64) -> Result<(), String> {
    let target = Duration::from_millis(ms).as_nanos() as u64;
    let now = self.0.load(Ordering::SeqCst);
    if target < now {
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

/// The transition the machine makes for the event of the current step.
#[derive(Clone, Copy)]
struct Instruction {
  kind: Kind,
  target: u8,
  timeout: Option<FsmTimeout>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
  Goto,
  Stay,
  Unhandled,
}

/// The instructions for the events of the current step, in order. The last
/// one stays for any later event of the same step.
type Cell = Arc<Mutex<VecDeque<Instruction>>>;
/// The senders of the named timer messages the machine handled.
type Senders = Arc<Mutex<Vec<ActorRef>>>;

#[derive(Clone, Copy)]
struct Ordinary;
#[derive(Clone, Copy)]
struct OrdinaryReplying;
#[derive(Clone, Copy)]
struct Crash;
/// The event of a named timer, which shows as long as something holds it.
struct NamedTimerMessage {
  _event: Arc<()>,
}
#[derive(Clone, Copy)]
struct StopFromState;
#[derive(Clone, Copy)]
struct StopFromStateReplying;
#[derive(Clone, Copy)]
enum UnhandledKind {
  Default,
  CustomA,
  CustomB,
}
#[derive(Clone, Copy)]
struct ReplaceWhenUnhandled(UnhandledKind);
#[derive(Clone, Copy)]
struct UnhandledMsgA;
#[derive(Clone, Copy)]
struct UnhandledMsgB;
type Replies = Arc<Mutex<Vec<u8>>>;
struct StartFromRequest {
  name: &'static str,
  message: Message,
  delay: Duration,
}

#[derive(Clone, Copy)]
struct CancelAtDeadline {
  name: &'static str,
  deadline_ms: u64,
}

impl CancelAtDeadline {
  fn fail(self, view: &FsmView<u8>, clock: &ControlledClock) -> ! {
    view.cancel_timer(self.name);
    clock.move_to(self.deadline_ms).expect("move across the old timer's deadline");
    panic!("{CANCEL_HANDLER_FAILURE}");
  }
}

fn timer_failure(message: &str) -> &'static str {
  if message == CANCEL_HANDLER_FAILURE {
    "handler"
  } else if message.contains("creating an infinite loop") {
    "zeroPeriod"
  } else if message.contains("which is too far in future") {
    "tooFar"
  } else {
    panic!("unexpected failure during timer replay: {message}");
  }
}

fn caller_failure(action: impl FnOnce()) -> &'static str {
  match catch_unwind(AssertUnwindSafe(action)) {
    | Ok(()) => "",
    | Err(payload) => {
      let message = payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| payload.downcast_ref::<&str>().copied())
        .expect("timer panic carries a message");
      timer_failure(message)
    },
  }
}

fn transition(cell: &Cell, message: &Message) -> Option<FsmState<u8, ()>> {
  assert!(!message.is::<Crash>(), "the replay restarts the machine");
  if message.is::<StopFromState>() {
    return Some(FsmState::stop());
  }
  if message.is::<StopFromStateReplying>() {
    return Some(FsmState::stop().replying(1_u8).replying(2_u8));
  }
  if let Some(replace) = message.downcast_ref::<ReplaceWhenUnhandled>() {
    return Some(match replace.0 {
      | UnhandledKind::Default => FsmState::stay().clear_unhandled(),
      | UnhandledKind::CustomA => {
        FsmState::stay().with_unhandled(|_, _, msg, _| msg.is::<UnhandledMsgA>().then(|| FsmState::goto(1)))
      },
      | UnhandledKind::CustomB => {
        FsmState::stay().with_unhandled(|_, _, msg, _| msg.is::<UnhandledMsgB>().then(|| FsmState::goto(2)))
      },
    });
  }
  let replying = message.is::<OrdinaryReplying>();
  if !(message.is::<Ordinary>() || replying || message.is::<NamedTimerMessage>() || message.is::<StateTimeout>()) {
    return None;
  }
  let instruction = {
    let mut instructions = cell.lock().unwrap();
    let next = if instructions.len() > 1 { instructions.pop_front() } else { instructions.front().copied() };
    next.expect("the step leaves an instruction before the machine runs")
  };
  let state = match instruction.kind {
    | Kind::Goto => FsmState::goto(instruction.target),
    | Kind::Stay => FsmState::stay(),
    | Kind::Unhandled => return None,
  };
  let state = match instruction.timeout {
    | Some(timeout) => state.for_max(timeout),
    | None => state,
  };
  Some(if replying { state.replying(1_u8).replying(2_u8) } else { state })
}

type TransitionCancel = Arc<Mutex<Option<CancelAtDeadline>>>;

fn machine(
  initial_state: u8,
  cell: Cell,
  clock: ControlledClock,
  cancel_on_transition: TransitionCancel,
  senders: Senders,
) -> Fsm<u8, ()> {
  let mut fsm = Fsm::new();
  fsm.start_with(initial_state, ());
  for (state, timeout) in
    [(0_u8, None), (1, Some(Duration::from_millis(DEFAULT_MS))), (2, Some(Duration::from_millis(DEFAULT_MS)))]
  {
    let cell = Arc::clone(&cell);
    let clock = clock.clone();
    let senders = Arc::clone(&senders);
    fsm.when_with_state_timeout(
      state,
      timeout,
      move |context: &mut ActorContext<'_>, view: &FsmView<u8>, message: &Message, _: &()| {
        if let Some(cancel) = message.downcast_ref::<CancelAtDeadline>() {
          cancel.fail(view, &clock);
        }
        if let Some(request) = message.downcast_ref::<StartFromRequest>() {
          view.start_single_timer(request.name, request.message.clone(), request.delay);
          return Some(FsmState::stay());
        }
        if message.is::<NamedTimerMessage>() {
          senders.lock().unwrap().push(context.sender());
        }
        transition(&cell, message)
      },
    );
  }
  fsm.on_transition_with_view(move |_, view, _, _| {
    let cancel = cancel_on_transition.lock().unwrap().take();
    if let Some(cancel) = cancel {
      cancel.fail(view, &clock);
    }
  });
  fsm.initialize();
  fsm
}

struct World {
  system: ActorSystem,
  clock: ControlledClock,
  cell: Cell,
  cancel_on_transition: TransitionCancel,
  parent: ActorRef,
  fsm: TestFsmRef<u8, ()>,
  /// Set by a step that leaves its message in the mailbox: the next step's
  /// instruction goes behind the queued one instead of replacing it.
  queued: bool,
  senders: Senders,
  replies: Replies,
  requester: ActorRef,
  requester_received: Arc<AtomicU64>,
  /// The event of each named timer the test started, by the timer's name.
  events: Vec<(&'static str, Weak<()>)>,
}

struct SuspendForQueue;

struct ResumingGrandparent;

impl Actor for ResumingGrandparent {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one(100).with_logging_enabled(false).with_decider(|_, _| Directive::Resume)
  }
}

struct RestartingParent;

impl Actor for RestartingParent {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(!message.is::<SuspendForQueue>(), "suspend child mailbox for queued replay");
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one(100).with_logging_enabled(false).with_decider(|_, _| Directive::Restart)
  }
}

impl World {
  fn new_with_initial_state(tick_ms: u64, initial_state: u8) -> Self {
    // A `TestFsmRef` runs its machine on the calling-thread dispatcher, which
    // a `FraktorSpec` system defines; this system defines it the same way.
    let calling_thread =
      DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::CallingThread };
    let setup = ActorSystemSetup::empty().and(Dispatchers::new(vec![calling_thread]));
    let setup = if tick_ms == DEFAULT_TICK_MS {
      setup
    } else {
      setup.with_setup(SchedulerSettings::new(Duration::from_millis(tick_ms)))
    };
    let mut system = ActorSystem::with_setup_and_failure_catcher(
      "FsmTimingMbt",
      Arc::new(ChannelBoundary::new()),
      setup,
      Arc::new(UnwindCatcher),
    );
    adaptor::attach_wait_driver(&system);
    let clock = ControlledClock(Arc::new(AtomicU64::new(0)));
    system.set_clock(Arc::new(clock.clone()));
    let cell: Cell = Cell::default();
    let for_machine = Arc::clone(&cell);
    let cancel_on_transition = TransitionCancel::default();
    let machine_cancel = Arc::clone(&cancel_on_transition);
    let machine_clock = clock.clone();
    let senders = Senders::default();
    let machine_senders = Arc::clone(&senders);
    let grandparent = system.actor_of(Props::new(|| ResumingGrandparent));
    system.run_until_idle();
    let strategy = SupervisorStrategy::one_for_one(100).with_logging_enabled(false);
    let parent =
      system.downgrade().spawn_child(&grandparent, Props::new(|| RestartingParent), Some("parent"), strategy);
    system.run_until_idle();
    let fsm = TestFsmRef::with_supervisor(
      &mut system,
      move || {
        machine(
          initial_state,
          Arc::clone(&for_machine),
          machine_clock.clone(),
          Arc::clone(&machine_cancel),
          Arc::clone(&machine_senders),
        )
      },
      &parent,
    );
    let requester_received = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&requester_received);
    let replies: Replies = Replies::default();
    let recorded_replies = Arc::clone(&replies);
    let requester = system.function_ref("requester", move |_: Option<&ActorRef>, message: Message| {
      if message.is::<NamedTimerMessage>() {
        counted.fetch_add(1, Ordering::SeqCst);
      } else if let Some(&value) = message.downcast_ref::<u8>() {
        recorded_replies.lock().unwrap().push(value);
      }
    });
    system.run_until_idle();
    Self {
      system,
      clock,
      cell,
      cancel_on_transition,
      parent,
      fsm,
      queued: false,
      senders,
      replies,
      requester,
      requester_received,
      events: Vec::new(),
    }
  }

  fn timer_message(&mut self, name: &'static str) -> Message {
    let event = Arc::new(());
    self.events.push((name, Arc::downgrade(&event)));
    Message::new(NamedTimerMessage { _event: event })
  }

  /// The names of the timers whose message the scheduler still holds.
  fn reserved_timers(&self) -> Vec<String> {
    let reserved = |name: &str| self.events.iter().any(|(of, event)| *of == name && event.strong_count() > 0);
    NAMES.iter().filter(|name| reserved(name)).map(|name| name.to_string()).collect()
  }

  fn instruct(&mut self, step: &Step) -> Result<(), String> {
    let picks = &step.picks;
    let kind = match picks.kind.as_str() {
      | "Goto" => Kind::Goto,
      | "Stay" => Kind::Stay,
      | "Unhandled" => Kind::Unhandled,
      | other => return Err(format!("unexpected kind {other:?}")),
    };
    let timeout = match picks.ov.as_str() {
      | "NoOverride" => None,
      | "OverrideAfter" => Some(FsmTimeout::After(Duration::from_millis(step.delay))),
      | "OverrideInfinite" => Some(FsmTimeout::Infinite),
      | other => return Err(format!("unexpected override {other:?}")),
    };
    let mut instructions = self.cell.lock().unwrap();
    if !mem::take(&mut self.queued) {
      instructions.clear();
    }
    instructions.push_back(Instruction { kind, target: picks.target, timeout });
    Ok(())
  }

  fn name(step: &Step) -> Result<&'static str, String> {
    let name = step.picks.name.as_str();
    NAMES.iter().copied().find(|known| *known == name).ok_or_else(|| format!("unexpected timer name {name}"))
  }

  fn apply(&mut self, step: &Step) -> Result<&'static str, String> {
    self.clock.move_to(step.time)?;
    self.senders.lock().unwrap().clear();
    self.replies.lock().unwrap().clear();
    self.requester_received.store(0, Ordering::SeqCst);
    match step.step.as_str() {
      | "init" | "initialize" | "namedDue" | "stateDue" => {},
      | last if last.starts_with("drop") => {},
      | "ordinary" => {
        self.instruct(step)?;
        self.fsm.tell(Ordinary, self.system.dead_letters());
        self.system.run_until_idle();
      },
      | "ordinaryReplying" => {
        self.instruct(step)?;
        self.fsm.tell(OrdinaryReplying, self.requester.clone());
        self.system.run_until_idle();
      },
      | "replaceWhenUnhandled" => {
        let handler = match step.picks.handler.as_str() {
          | "DefaultUnhandled" => UnhandledKind::Default,
          | "CustomUnhandledA" => UnhandledKind::CustomA,
          | "CustomUnhandledB" => UnhandledKind::CustomB,
          | other => return Err(format!("unexpected unhandled handler {other:?}")),
        };
        self.fsm.tell(ReplaceWhenUnhandled(handler), self.system.dead_letters());
        self.system.run_until_idle();
      },
      | "receiveUnhandled" => {
        match step.picks.unhandled_ev.as_str() {
          | "UnhandledEventA" => self.fsm.tell(UnhandledMsgA, self.system.dead_letters()),
          | "UnhandledEventB" => self.fsm.tell(UnhandledMsgB, self.system.dead_letters()),
          | other => return Err(format!("unexpected unhandled event {other:?}")),
        }
        self.system.run_until_idle();
      },
      | "acceptNamed" | "acceptState" | "receiveStateMark" => {
        self.instruct(step)?;
        self.system.run_until_idle();
      },
      | "crashQueued" => {
        // Suspend `fsm`'s CallingThread mailbox via its parent's failure (whose
        // grandparent resumes it) so `Crash`, `Ordinary`, and the due
        // `StateTimeout` mark queue in order before `Crash` runs.
        self.cell.lock().unwrap().clear();
        self.parent.tell(SuspendForQueue, self.system.dead_letters());
        assert!(self.system.run_one(), "parent fails to suspend fsm mailbox");
        self.fsm.tell(Crash, self.system.dead_letters());
        self.queued = true;
      },
      | "ordinaryQueued" => {
        self.instruct(step)?;
        self.fsm.tell(Ordinary, self.system.dead_letters());
        self.queued = true;
      },
      | "startFromRequest" => {
        let name = Self::name(step)?;
        let message = self.timer_message(name);
        let request = StartFromRequest { name, message, delay: Duration::from_millis(step.delay) };
        self.fsm.tell(request, self.requester.clone());
        self.system.run_until_idle();
      },
      | "start:new" | "start:replace" => {
        let name = Self::name(step)?;
        let delay = Duration::from_millis(step.delay);
        let message = self.timer_message(name);
        if step.picks.repeat {
          self.fsm.start_timer_with_fixed_delay(name, message, delay);
        } else {
          self.fsm.start_single_timer(name, message, delay);
        }
      },
      | "cancel:present" | "cancel:absent" => self.fsm.cancel_timer(Self::name(step)?),
      | "restart" => {
        self.fsm.tell(Crash, self.system.dead_letters());
        self.system.run_until_idle();
      },
      | "stop" => {
        self.system.stop(&self.fsm.actor_ref());
        self.system.run_until_idle();
      },
      | "stopFromState" => {
        self.fsm.tell(StopFromState, self.system.dead_letters());
        self.system.run_until_idle();
      },
      | "stopFromStateReplying" => {
        self.fsm.tell(StopFromStateReplying, self.requester.clone());
        self.system.run_until_idle();
      },
      | _ => return self.apply_timed(step),
    }
    Ok("")
  }

  fn apply_timed(&mut self, step: &Step) -> Result<&'static str, String> {
    let delay = Duration::from_millis(step.delay);
    let failure = match step.step.as_str() {
      | "advanceTimedClock" => {
        self.system.run_until_idle();
        ""
      },
      | "startTimedPoisonPill" => {
        let name = Self::name(step)?;
        let shows_reservations = step.compare.boundary.is_some();
        let message = if shows_reservations { self.timer_message(name) } else { Message::new(PoisonPill) };
        caller_failure(|| self.fsm.start_single_timer(name, message, delay))
      },
      | "startZeroFixedDelay" => {
        let name = Self::name(step)?;
        let message = self.timer_message(name);
        caller_failure(|| self.fsm.start_timer_with_fixed_delay(name, message, delay))
      },
      | "startZeroFixedRate" => {
        let name = Self::name(step)?;
        let message = self.timer_message(name);
        caller_failure(|| self.fsm.start_timer_at_fixed_rate(name, message, delay))
      },
      | "setStateTimed" => {
        let timeout = match step.picks.ov.as_str() {
          | "OverrideAfter" => delay,
          | "OverrideInfinite" => Duration::from_nanos(i64::MAX as u64),
          | other => return Err(format!("unexpected timed state override {other:?}")),
        };
        caller_failure(|| self.fsm.set_state(Some(step.picks.target), None, Some(timeout)))
      },
      | "cancelFromReceive" | "cancelFromTestTransition" => self.cancel_across_deadline(step)?,
      | other => return Err(format!("unexpected step `{other}`")),
    };
    Ok(failure)
  }

  fn cancel_across_deadline(&mut self, step: &Step) -> Result<&'static str, String> {
    let cancel = CancelAtDeadline { name: Self::name(step)?, deadline_ms: step.time + step.delay };
    let failure = if step.step == "cancelFromTestTransition" {
      *self.cancel_on_transition.lock().unwrap() = Some(cancel);
      caller_failure(|| self.fsm.set_state(Some(1), None, None))
    } else {
      let outcome = self.system.downgrade().receive_directly(
        &self.fsm.actor_ref(),
        Message::new(cancel),
        self.system.dead_letters(),
      );
      match outcome {
        | RunOutcome::Failed { message, .. } => timer_failure(message.as_deref().unwrap_or_default()),
        | _ => "",
      }
    };
    self.system.run_until_idle();
    Ok(failure)
  }

  /// Where the named timer messages of the step went: to the machine, from
  /// the sender it read, and on to the requester.
  fn dispatch(&self) -> Vec<Vec<String>> {
    let dead_letters = self.system.dead_letters();
    let mut deliveries: Vec<Vec<String>> = self
      .senders
      .lock()
      .unwrap()
      .iter()
      .map(|sender| {
        let from = if *sender == dead_letters {
          "DeadLetters"
        } else if *sender == self.requester {
          "Starter"
        } else {
          "Machine"
        };
        vec!["Machine".to_string(), from.to_string()]
      })
      .collect();
    for _ in 0..self.requester_received.load(Ordering::SeqCst) {
      deliveries.push(vec!["Starter".to_string(), "Machine".to_string()]);
    }
    deliveries
  }

  fn observe(&self, model: &Compare, failure: &str) -> Compare {
    let dispatch = model.dispatch.as_ref().map(|_| self.dispatch());
    let replies = self.replies.lock().unwrap().clone();
    if self.system.is_actor_terminated(&self.fsm.actor_ref()) {
      // A stopped machine cannot be read. The action's result remains observable.
      return Compare { alive: false, replies, failure: failure.to_string(), dispatch, ..model.clone() };
    }
    Compare {
      alive: true,
      state: self.fsm.state_name(),
      st_active: self.fsm.is_state_timer_active(),
      timers: NAMES.iter().filter(|name| self.fsm.is_timer_active(name)).map(|name| name.to_string()).collect(),
      replies,
      failure: failure.to_string(),
      dispatch,
      boundary: None,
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
struct Difference {
  index: usize,
  action: String,
  observed: Compare,
  expected: Compare,
}

fn replay(trace: Vec<Step>, tick_ms: u64, initial_state: u8, progress: &Progress) -> Result<(), Box<Difference>> {
  let mut world = World::new_with_initial_state(tick_ms, initial_state);
  let boundaries =
    trace.first().filter(|step| step.compare.boundary.is_some()).map(|_| BoundaryEvents::attach(&mut world));
  for (index, step) in trace.into_iter().enumerate() {
    *progress.lock().unwrap() = format!("step {index} ({}) at {} ms", step.step, step.time);
    let failure = world.apply(&step).unwrap_or_else(|error| panic!("step {index} ({}): {error}", step.step));
    if step.step.ends_with("Queued") {
      continue;
    }
    let mut observed = world.observe(&step.compare, failure);
    observed.boundary = boundaries.as_ref().map(|events| events.observe(&world));
    if observed != step.compare {
      return Err(Box::new(Difference { index, action: step.step, observed, expected: step.compare }));
    }
  }
  Ok(())
}

fn replay_within_limit(label: &str, trace: Vec<Step>) -> Result<(), Box<Difference>> {
  replay_with_tick(label, trace, DEFAULT_TICK_MS)
}

/// Replays `trace` on a thread of its own, and fails with the step it had
/// reached when it does not answer within REPLAY_LIMIT.
fn replay_with_tick(label: &str, trace: Vec<Step>, tick_ms: u64) -> Result<(), Box<Difference>> {
  let initial_state =
    if trace.first().is_some_and(|step| step.step == "initialize") { trace[0].compare.state } else { 0 };
  assert!(!trace.is_empty(), "{label}: the fixture holds steps");
  let progress: Progress = Arc::new(Mutex::new(String::from("before the first step")));
  let (answer, answered) = mpsc::channel();
  let reached = Arc::clone(&progress);
  thread::spawn(move || {
    let _ = answer.send(replay(trace, tick_ms, initial_state, &reached));
  });
  match answered.recv_timeout(TestTimeFactor::from_env().dilated(REPLAY_LIMIT)) {
    | Ok(result) => result,
    | Err(error) => panic!("{label}: {error}, last at {}", progress.lock().unwrap()),
  }
}

#[test]
fn fsm_timing_replays_timer_boundaries() {
  verify_boundary_replays(fixture().timer_boundaries);
}

fn verify_boundary_replays(cases: Vec<TimerBoundary>) {
  assert!(!cases.is_empty(), "the fixture holds timer boundary runs");
  let departures: Vec<_> = cases
    .into_iter()
    .filter_map(|case| {
      replay_with_tick(&case.run, case.steps, case.tick_ms).err().map(|departure| (case.run, departure))
    })
    .collect();
  assert!(departures.is_empty(), "timer boundary mismatches: {departures:#?}");
}

#[test]
fn fsm_timing_rejects_timer_boundary_mutants() {
  verify_boundary_mutants(fixture().timer_boundaries);
}

fn verify_boundary_mutants(cases: Vec<TimerBoundary>) {
  for case in cases {
    for mutant in case.mutants {
      let label = format!("{} {}", mutant.ident, case.run);
      let index = mutant.steps.len() - 1;
      let expected = mutant.steps[index].compare.clone();
      let correct = &case.steps[index];
      let Err(difference) = replay_with_tick(&label, mutant.steps, case.tick_ms) else {
        panic!("{label}: the machine follows the mutant");
      };
      assert_eq!((difference.index, &difference.action), (index, &correct.step), "{label}");
      assert_eq!(difference.observed, correct.compare, "{label}");
      assert_eq!(difference.expected, expected, "{label}");
    }
  }
}

#[test]
fn fsm_timing_replays_the_selected_traces() {
  let fixture = fixture();
  assert!(!fixture.traces.is_empty(), "the fixture holds traces");
  for (index, trace) in fixture.traces.into_iter().enumerate() {
    if let Err(departure) = replay_within_limit(&format!("trace {index}"), trace) {
      panic!("trace {index}: {departure:?}");
    }
  }
}

#[test]
fn fsm_timing_rejects_each_mutant() {
  let fixture = fixture();
  for (ident, traces) in [
    ("M01", fixture.m01),
    ("M02", fixture.m02),
    ("M03", fixture.m03),
    ("M09", fixture.m09),
    ("M14", fixture.m14),
    ("M22", fixture.m22),
  ] {
    assert!(!traces.is_empty(), "{ident}: the fixture holds traces of the mutant");
    for (index, trace) in traces.into_iter().enumerate() {
      let label = format!("{ident} trace {index}");
      assert!(replay_within_limit(&label, trace).is_err(), "{label}: the machine follows the mutant");
    }
  }
}

#[test]
fn fsm_timing_replays_stop_reason_keeps_timer() {
  replay_within_limit("recordedReasonKeepsTimerUntilItFiresTest", fixture().recorded_reason).unwrap();
}

#[test]
fn fsm_timing_replays_stop_reason_from_state() {
  replay_within_limit("fsmStateStopRecordsNormalTest", fixture().stop_from_state).unwrap();
}

#[test]
fn fsm_timing_rejects_stop_reason_mutants() {
  let fixture = fixture();
  let m33 = replay_within_limit("M33", fixture.m33).expect_err("M33: terminate cleared the timer again");
  assert_eq!((m33.index, m33.action.as_str()), (3, "ordinary"));
  assert_eq!(m33.observed.timers, ["a"]);
  assert!(m33.expected.timers.is_empty());

  let m34 = replay_within_limit("M34", fixture.m34).expect_err("M34: stop() silently stayed in the state");
  assert_eq!((m34.index, m34.action.as_str()), (3, "stopFromState"));
  assert!(!m34.observed.alive);
  assert!(m34.expected.alive);
}

/// Replays a run of `init`, `ordinary` and `stop` steps on the machine as a
/// plain actor with an `FsmHandle` of the test's own, which still reads the
/// state timer slot once the machine has stopped.
fn replay_on_handle(trace: Vec<Step>) -> Result<(), Box<Difference>> {
  let mut system =
    ActorSystem::with_failure_catcher("FsmTimingHandle", Arc::new(ChannelBoundary::new()), Arc::new(UnwindCatcher));
  let clock = ControlledClock(Arc::new(AtomicU64::new(0)));
  system.set_clock(Arc::new(clock.clone()));
  let cell = Cell::default();
  let handle: FsmHandle<u8, ()> = FsmHandle::new();
  let (for_machine, attached, machine_clock) = (Arc::clone(&cell), handle.clone(), clock.clone());
  let actor = system.actor_of(Props::new(move || {
    let mut fsm =
      machine(0, Arc::clone(&for_machine), machine_clock.clone(), TransitionCancel::default(), Senders::default());
    fsm.attach_handle(attached.clone());
    fsm
  }));
  system.run_until_idle();
  let mut result = Ok(());
  for (index, step) in trace.into_iter().enumerate() {
    clock.move_to(step.time).unwrap_or_else(|error| panic!("step {index}: {error}"));
    match step.step.as_str() {
      | "init" => {},
      | "ordinary" => {
        let picks = &step.picks;
        assert_eq!((picks.kind.as_str(), picks.ov.as_str()), ("Goto", "NoOverride"), "step {index}");
        *cell.lock().unwrap() = VecDeque::from([Instruction { kind: Kind::Goto, target: picks.target, timeout: None }]);
        actor.tell(Ordinary, system.dead_letters());
        system.run_until_idle();
      },
      | "stop" => {
        system.stop(&actor);
        system.run_until_idle();
      },
      | other => panic!("step {index}: the handle replay does not take `{other}`"),
    }
    let alive = !system.is_actor_terminated(&actor);
    let observed = Compare {
      alive,
      // The snapshot of a stopped machine is gone; its slot is not.
      state: if alive { handle.state_name().expect("a running machine has a state") } else { step.compare.state },
      st_active: handle.is_state_timer_active(),
      timers: NAMES.iter().filter(|name| handle.is_timer_active(name)).map(|name| name.to_string()).collect(),
      replies: Vec::new(),
      failure: String::new(),
      dispatch: None,
      boundary: None,
    };
    if observed != step.compare {
      result = Err(Box::new(Difference { index, action: step.step, observed, expected: step.compare }));
      break;
    }
  }
  drop(system.terminate());
  system.run_until_idle();
  result
}

/// The replay of `positive` passes, and the replay of each mutant departs at
/// its last step, where the machine shows the positive run's state.
fn rejects_at_the_last_step(
  label: &str,
  positive: &[Step],
  mutant: Vec<Step>,
  replay: impl Fn(Vec<Step>) -> Result<(), Box<Difference>>,
) {
  let index = mutant.len() - 1;
  let expected = mutant[index].compare.clone();
  let Err(difference) = replay(mutant) else {
    panic!("{label}: the machine follows the mutant");
  };
  assert_eq!((difference.index, difference.action.as_str()), (index, positive[index].step.as_str()), "{label}");
  assert_eq!(difference.observed, positive[index].compare, "{label}");
  assert_eq!(difference.expected, expected, "{label}");
}

#[test]
fn fsm_timing_replays_the_runs_of_the_fixes() {
  let fixture = fixture();
  replay_within_limit("restartAcceptsPriorStateMarkInUnarmedStateTest", fixture.prior_state_mark).unwrap();
  replay_on_handle(fixture.stop_slot).unwrap();
  replay_within_limit("namedPayloadOnlyAtMachineTest", fixture.named_dispatch).unwrap();
}

#[test]
fn fsm_timing_rejects_the_shapes_before_the_fixes() {
  let fixture = fixture();
  let in_world = |trace| replay_within_limit("a mutant of a fix", trace);
  // #356: the guard on the slot drops the prior instance's mark.
  rejects_at_the_last_step("G1", &fixture.prior_state_mark, fixture.g1, in_world);
  // #424: the instance check drops it.
  rejects_at_the_last_step("M06", &fixture.prior_state_mark, fixture.m06, in_world);
  // #361: the stop clears the slot.
  rejects_at_the_last_step("M13", &fixture.stop_slot, fixture.m13, replay_on_handle);
  // #369: the machine reads the requester as the sender, or the message goes
  // on to the requester.
  rejects_at_the_last_step("M31", &fixture.named_dispatch, fixture.m31, in_world);
  rejects_at_the_last_step("M32", &fixture.named_dispatch, fixture.m32, in_world);
}

#[test]
fn fsm_timing_replays_initialize_replying_and_when_unhandled() {
  let fixture = fixture();
  replay_within_limit("initializeArmsDefaultTimeoutTest", fixture.initialize_default_timeout).unwrap();
  replay_within_limit("replyingOnStopDeliversBeforeTerminateTest", fixture.replying_on_stop).unwrap();
  replay_within_limit("replyingOnMissingStateDeliversNothingTest", fixture.replying_on_missing_state).unwrap();
  replay_within_limit("whenUnhandledReplacementOverwritesPreviousTest", fixture.when_unhandled_replacement).unwrap();
}

fn pekko_boundaries() -> Vec<TimerBoundary> {
  let itf::Value::Record(runs) =
    itf::from_str(include_str!("fsm_timer_boundary_traces.json")).expect("decode the Pekko FSM timer boundaries")
  else {
    panic!("the Pekko FSM timer boundaries are a record keyed by run");
  };
  runs
    .iter()
    .map(|(run, case)| TimerBoundary::deserialize(case.clone()).unwrap_or_else(|error| panic!("decode {run}: {error}")))
    .collect()
}

#[test]
fn fsm_timer_boundaries_replay_pekko_runs() {
  verify_boundary_replays(pekko_boundaries());
}

#[test]
fn fsm_timer_boundaries_reject_pekko_mutants() {
  verify_boundary_mutants(pekko_boundaries());
}
