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

//! Replays `specs/system_end_waits.qnt` on a real [`ActorSystem`] whose pool,
//! boundary, signals, and actor belong to the replay (#2480).
//!
//! Each context of the model is a thread. It makes one call at a time and
//! stops at the places where the system calls out ([`Place`]). The replay then
//! lets it go on as the next step says, so every step of the trace runs the
//! code the system runs.
//!
//! | step | what the real system does |
//! |---|---|
//! | `Asks` | the caller calls `terminate_and_run` |
//! | `Takes` | a thread of the pool runs one of the tickets the pool holds |
//! | `GoesOn` | a thread goes on from where it stands |
//! | `Posts` | the termination hook answers from outside, or a transport of the caller posts its answer at the boundary |
//! | `Wakes` | the signal of the caller was raised, and its `wait` returns |
//!
//! Compared after every step: everything in [`Observed`].
//!
//! What a replay cannot show is what other threads do between two stops of one
//! call. These faults of the model need that, or a part the real system does
//! not have yet, so the model alone runs them:
//!
//! | fault | what checks the real code |
//! |---|---|
//! | `keptUncounted` | nothing yet, because no scheduler keeps a run |
//! | `gatherIsSilent` | `a_run_that_the_end_takes_out_of_its_mailbox_wakes_a_waiting_caller` |
//! | `tablesFirst` | `look_at_end` takes the count it was read with as an argument |
//! | `countFirst` | `a_waiting_caller_finds_the_envelope_that_another_context_polls` |
//! | `leavesNoMark` | `a_waiting_caller_finds_the_end_due_before_the_last_task_has_settled` |
//! | `forgetsTheDebt` | `termination_drive_handoff.qnt` and its replay |
//! | `passesAPoll` | `a_message_on_its_way_from_the_boundary_into_the_list_is_work` |
//! | `boundaryFirst` | `a_message_that_a_run_leaves_at_the_boundary_during_a_look_is_work` |
//! | `countsAfterTheBit` | `whoever_loses_the_bit_to_a_run_finds_it_in_the_count`, with loom |
//! | `losesInSilence` | `a_thread_of_the_pool_starts_the_end_that_was_left_to_a_sender` |

use alloc::{
  boxed::Box,
  collections::{BTreeMap, BTreeSet, VecDeque},
  format,
  rc::Rc,
  string::{String, ToString},
  vec::Vec,
};
use core::{
  cell::{Cell, RefCell},
  result,
  time::Duration,
};

use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable, WakeSignal, WakeSignalFactory,
};
use portable_atomic::{AtomicBool, Ordering};
use quint_connect::{
  runner::{run_test, Config as TestRunner, RunConfig, TestConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::Deserialize;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::configuration::LoggingSettings;
use crate::kernel::actor::actor_system::coordinated_shutdown::{
  CoordinatedShutdownConfig, CoordinatedShutdownSettings,
};
use crate::kernel::actor::actor_system::termination::TerminationFuture;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::dead_letter::{DeadLetterLogLimit, DeadLetterSettings};
use crate::kernel::actor::logging::{LogLevel, LoggerSpec, LoggersSetup};
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::system_guardian::TerminationHookDone;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use crate::kernel::executor::end_stage::EndStage;
use crate::kernel::executor::executor_value::Executor;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::{Arc, Weak};
use crate::kernel::tests::{
  assert_all_rejected, dilated, pick_i64, pick_value, rejected_as_named, resolve_seed, ChannelBoundary, StdLockFactory,
};

use std::io;
use std::panic::resume_unwind;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::Mutex;
use std::thread::{self, JoinHandle};
use std::thread_local;

const SPEC: &str = "../../crates/actor/kernel/specs/impl/system_end_waits_impl.qnt";
const MAIN: &str = "system_end_waits_replay";
const SEED: &str = "0x2480";
/// The caller that ends the system.
const CALLER: i64 = 0;
/// The threads of the pool.
const POOL: [i64; 2] = [1, 2];
/// How long a thread gets to its next stop.
const PATIENCE: Duration = Duration::from_secs(20);

/// Where a context stands between two steps.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Place {
  /// Outside the system.
  Idle,
  /// In `receive` or `post_stop` of the actor.
  InTheActor,
  /// In the termination callback.
  InCallback,
  /// In `poll` of the boundary, with the answer of the hook in hand.
  Polls,
  /// It drives the end, whose hook has not answered, and looks for what waits
  /// at the boundary, which it has to itself.
  AtTheHook,
  /// It makes the signal on which it will sleep.
  MakesItsSignal,
  /// In `wait` of its signal.
  Asleep,
}

/// What the tables of the system tell.
#[derive(Debug, PartialEq, Eq)]
struct Seen {
  /// The count of the live work.
  live: i64,
  /// The work that waits for a thread: runs of the actor and the answer.
  waiting: Vec<String>,
  /// The active run frames.
  frames: i64,
  asked: bool,
  /// How far the end has gone, as the model counts.
  stage: i64,
  /// Whether some context drives the end.
  driven: bool,
  /// Whether a caller is registered to be woken.
  sleeps: bool,
}

/// What is compared after every step.
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(from = "Model")]
struct Observed {
  system: Seen,
  /// The tickets the pool holds.
  tickets: i64,
  /// Whether `post_stop` of the actor has run.
  stopped: bool,
  /// Whether the signal of a sleeping caller is raised.
  raised: bool,
  complete: bool,
  places: BTreeMap<i64, Place>,
}

#[derive(Deserialize)]
struct Model {
  s: ModelState,
}

#[derive(Deserialize)]
struct ModelState {
  list: Vec<String>,
  live: i64,
  tickets: i64,
  nudges: i64,
  stopped: bool,
  asked: bool,
  stage: i64,
  driver: i64,
  complete: bool,
  frame: BTreeSet<i64>,
  registered: bool,
  raised: bool,
  pc: BTreeMap<i64, String>,
}

impl ModelState {
  fn place(&self, c: i64) -> Place {
    match self.pc[&c].as_str() {
      | "idle" | "left" => Place::Idle,
      | "code" => Place::InTheActor,
      | "callback" => Place::InCallback,
      | "lists" => Place::Polls,
      | "reads3" => Place::AtTheHook,
      | "registers" => Place::MakesItsSignal,
      | "asleep" => Place::Asleep,
      | other => panic!("a step of the replay ends at `{other}`"),
    }
  }
}

impl From<Model> for Observed {
  fn from(Model { s }: Model) -> Self {
    Self {
      system: Seen {
        live: s.live,
        waiting: s.list.clone(),
        frames: count(s.frame.len()),
        asked: s.asked,
        stage: s.stage,
        driven: s.driver >= 0,
        sleeps: s.registered,
      },
      tickets: s.tickets + s.nudges,
      stopped: s.stopped,
      raised: s.raised && s.pc[&CALLER] == "asleep",
      complete: s.complete,
      places: contexts().map(|c| (c, s.place(c))).collect(),
    }
  }
}

fn contexts() -> impl Iterator<Item = i64> {
  [CALLER].into_iter().chain(POOL)
}

fn count(n: usize) -> i64 {
  i64::try_from(n).expect("a small count")
}

/// What a context's thread needs to stop.
struct Seat {
  stops: Sender<Place>,
  /// Each one lets the thread return from where it stands.
  answers: Receiver<()>,
  /// Whether the call has stopped at the hook. It does that once.
  at_the_hook: Cell<bool>,
}

thread_local! {
  static SEAT: RefCell<Option<Seat>> = const { RefCell::new(None) };
}

/// Stops the thread of a context until the replay answers, and returns whether
/// it did. Any other thread goes on, and so does everybody once the replay is
/// over.
fn stop(at: Place) -> bool {
  SEAT.with_borrow(|seat| seat.as_ref().is_some_and(|seat| seat.stops.send(at).is_ok() && seat.answers.recv().is_ok()))
}

/// What the doubles share with the replay.
#[derive(Default)]
struct World {
  /// The tickets the pool holds, in the order in which it got them.
  tickets: Mutex<VecDeque<Runnable>>,
  raised: AtomicBool,
  stopped: AtomicBool,
  executor: Mutex<Weak<Executor>>,
}

impl World {
  fn take_ticket(&self, index: usize) -> Option<Runnable> {
    self.tickets.lock().unwrap().remove(index)
  }

  /// Whether the calling thread of the pool drives the end while the hook has
  /// not answered, and finds that for the first time in its call.
  fn comes_to_the_hook(&self) -> bool {
    let Some(executor) = self.executor.lock().unwrap().upgrade() else { return false };
    let context = executor.effective_context_id();
    let waits = executor.inner.with(|s| {
      s.lifecycle.end().is_some_and(|end| end.stage == EndStage::Hooks)
        && s.lifecycle.is_driven_by(context)
        && !s.termination_hooks.is_empty()
    });
    waits && SEAT.with_borrow(|seat| seat.as_ref().is_some_and(|seat| !seat.at_the_hook.replace(true)))
  }
}

/// The pool, which keeps every ticket until the replay takes it.
#[derive(Clone)]
struct Pool(Arc<World>);

impl DispatcherExecutor for Pool {
  fn execute(&self, task: Runnable) -> result::Result<(), RejectedExecution> {
    self.0.tickets.lock().unwrap().push_back(task);
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for Pool {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}

/// The signal of the caller. Its factory stops too.
#[derive(Clone)]
struct Signal(Arc<World>);

impl WakeSignalFactory for Signal {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    stop(Place::MakesItsSignal);
    Box::new(self.clone())
  }
}

impl WakeSignal for Signal {
  fn notify(&self) {
    self.0.raised.store(true, Ordering::SeqCst);
  }

  fn wait(&self, _max: Duration) -> bool {
    stop(Place::Asleep) && self.0.raised.swap(false, Ordering::SeqCst)
  }
}

/// The boundary, which stops where the system asks it for work.
struct Boundary {
  channel: Arc<ChannelBoundary>,
  world: Arc<World>,
}

impl ShardBoundary for Boundary {
  fn post(&self, envelope: Envelope) {
    self.channel.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    let envelope = self.channel.poll()?;
    stop(Place::Polls);
    Some(envelope)
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.channel.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    if self.world.comes_to_the_hook() {
      stop(Place::AtTheHook);
    }
    self.channel.has_pending()
  }

  fn close(&self) {
    self.channel.close();
  }
}

/// The actor of the model. Its thread stops where it runs the actor's code.
struct StoppingActor(Arc<World>);

impl Actor for StoppingActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    stop(Place::InTheActor);
    Ok(())
  }

  fn post_stop(&mut self) -> result::Result<(), ActorError> {
    stop(Place::InTheActor);
    self.0.stopped.store(true, Ordering::SeqCst);
    Ok(())
  }
}

/// A context of the model: a thread that makes the calls it is given.
struct Context {
  calls: Sender<Runnable>,
  answers: Sender<()>,
  stops: Receiver<Place>,
  place: Place,
}

impl Context {
  fn start(c: i64) -> (Self, JoinHandle<()>) {
    let (calls, inbox) = channel::<Runnable>();
    let (answers, answered) = channel();
    let (stopped, stops) = channel();
    // The caller does not stop at the hook: its wait begins there.
    let at_the_hook = c == CALLER;
    let thread = thread::spawn(move || {
      SEAT.set(Some(Seat { stops: stopped.clone(), answers: answered, at_the_hook: Cell::new(at_the_hook) }));
      for call in inbox {
        call.run();
        SEAT.with_borrow(|seat| seat.as_ref().expect("this thread has a seat").at_the_hook.set(at_the_hook));
        if stopped.send(Place::Idle).is_err() {
          return;
        }
      }
    });
    (Self { calls, answers, stops, place: Place::Idle }, thread)
  }

  /// Waits for the next stop.
  fn wait(&mut self) -> Result {
    self.place = self.stops.recv_timeout(dilated(PATIENCE))?;
    Ok(())
  }

  fn call(&mut self, call: Runnable) -> Result {
    self.calls.send(call).map_err(|_| missing("thread to call"))?;
    self.wait()
  }

  fn go_on(&mut self) -> Result {
    self.answers.send(()).map_err(|_| missing("thread to answer"))?;
    self.wait()
  }
}

/// The replayed system.
struct Replay {
  contexts: BTreeMap<i64, Context>,
  threads: Vec<JoinHandle<()>>,
  world: Arc<World>,
  /// The handle of the system, which `terminate_and_run` borrows.
  handle: Arc<Mutex<ActorSystem>>,
  actor: ActorRef,
  guardian: ActorRef,
  hook: ActorRef,
  /// The boundary of the system, when the hook answers over a transport.
  transport: Option<Arc<ChannelBoundary>>,
  end: TerminationFuture,
  /// Where the hook lives.
  outside: Rc<ActorSystem>,
  /// The steps seen so far, in all traces.
  steps: Rc<RefCell<BTreeSet<String>>>,
}

impl Default for Replay {
  fn default() -> Self {
    Self::recording(Rc::default())
  }
}

fn missing(what: &str) -> io::Error {
  io::Error::other(format!("the real system has no {what}"))
}

impl Replay {
  /// A replay that records its steps in `steps`.
  fn recording(steps: Rc<RefCell<BTreeSet<String>>>) -> Self {
    let outside = ActorSystem::new("Outside", Arc::new(ChannelBoundary::new()));
    Self::new(Rc::new(outside), steps, true, false)
  }

  /// A system whose actor has a message. With `needs_the_hook` its end needs
  /// the answer of a termination hook, which comes to the boundary when it is
  /// `over_a_transport`.
  fn new(
    outside: Rc<ActorSystem>,
    steps: Rc<RefCell<BTreeSet<String>>>,
    needs_the_hook: bool,
    over_a_transport: bool,
  ) -> Self {
    let world = Arc::new(World::default());
    let shutdown =
      CoordinatedShutdownConfig { run_by_actor_system_terminate: false, ..CoordinatedShutdownConfig::default() };
    let signals = DispatcherPrerequisites::new(Arc::new(Signal(Arc::clone(&world))));
    let pool = Arc::new(Pool(Arc::clone(&world)));
    let setup = ActorSystemSetup::empty()
      .with_setup(signals.with_lock_factory(Arc::new(StdLockFactory)))
      .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5)))
      .with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None))
      // The start waits for a logger that is an actor, and this pool runs none.
      .with_setup(LoggersSetup::defaults().with_loggers(Vec::from([LoggerSpec::standard_out_logger()])))
      // The end would subscribe that logger again, and each notice of that takes a ticket.
      .with_setup(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off))
      .with_setup(CoordinatedShutdownSettings::try_from(shutdown).expect("valid settings"));
    let channel = Arc::new(ChannelBoundary::new());
    let boundary = Boundary { channel: Arc::clone(&channel), world: Arc::clone(&world) };
    let mut system = ActorSystem::with_setup("SystemEndWaits", Arc::new(boundary), setup);
    // Stop `/system` children (e.g. `/system/eventStreamUnsubscriber-*`, #2446)
    // before the replay starts so `EndStage::SystemBranch` has no unmodeled actor
    // runs beyond the single user actor in `system_end_waits.qnt`.
    let guardian = system.system_guardian();
    let system_children = system.executor_for_test().system_children.installed_children();
    for child in system_children {
      system.stop(&child);
    }
    let actor = system.actor_of(Props::new({
      let world = Arc::clone(&world);
      move || StoppingActor(Arc::clone(&world))
    }));
    while let Some(ticket) = world.take_ticket(0) {
      ticket.run();
    }
    let hook = outside.dead_letters();
    let executor = system.executor_for_test().self_handle.clone();
    let hooks = needs_the_hook.then(|| hook.clone());
    executor.upgrade().expect("the system runs").inner.with(|s| s.termination_hooks.extend(hooks));
    *world.executor.lock().unwrap() = executor;
    let callback = system.register_on_termination(|| {
      stop(Place::InCallback);
    });
    assert!(callback.is_ok(), "the system takes the callback");
    actor.tell("message", actor.no_sender());
    let (seats, threads): (Vec<_>, Vec<_>) = contexts()
      .map(|c| {
        let (context, thread) = Context::start(c);
        ((c, context), thread)
      })
      .unzip();
    let end = system.when_terminated();
    let (contexts, handle) = (seats.into_iter().collect(), Arc::new(Mutex::new(system)));
    let transport = over_a_transport.then_some(channel);
    Self { contexts, threads, world, handle, actor, guardian, hook, transport, end, outside, steps }
  }

  fn context(&mut self, c: i64) -> Result<&mut Context> {
    Ok(self.contexts.get_mut(&c).ok_or_else(|| missing("such context"))?)
  }

  fn see(&self) -> Observed {
    let places: BTreeMap<i64, Place> = self.contexts.iter().map(|(c, context)| (*c, context.place)).collect();
    let executor = self.world.executor.lock().unwrap().upgrade().expect("the handle holds the system");
    Observed {
      system: self.see_system(&executor),
      tickets: count(self.world.tickets.lock().unwrap().len()),
      stopped: self.world.stopped.load(Ordering::SeqCst),
      raised: self.world.raised.load(Ordering::SeqCst) && places[&CALLER] == Place::Asleep,
      complete: self.end.is_completed(),
      places,
    }
  }

  fn see_system(&self, executor: &Executor) -> Seen {
    let name = |is_run: bool| if is_run { "run".to_string() } else { "answer".to_string() };
    let own = executor.mailbox_of(&self.actor).is_some_and(|mailbox| mailbox.last_run_for_replay().1);
    let listed = executor.manual.list_for_replay().unwrap_or_default();
    let (frames, end, driven) =
      executor.inner.with(|s| (s.active_runs, s.lifecycle.end().map(|end| end.stage), s.lifecycle.is_terminating()));
    let stage = match end {
      | _ if executor.routes_closed.load(Ordering::SeqCst) => 4,
      | None => 0,
      | Some(EndStage::UserBranch | EndStage::UserNotices) => 1,
      | Some(EndStage::Hooks) => 2,
      | Some(_) => 3,
    };
    Seen {
      live: count(executor.reservations.live()),
      waiting: own.then(|| name(true)).into_iter().chain(listed.iter().map(|run| name(run.is_some()))).collect(),
      frames: count(frames),
      asked: executor.settle_attention.is_end_raised(),
      stage,
      driven,
      sleeps: executor.settle_attention.has_sleepers(),
    }
  }

  fn act(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "Asks" => {
        let handle = Arc::clone(&self.handle);
        self.context(CALLER)?.call(Runnable::new(move || drop(handle.lock().unwrap().terminate_and_run())))
      },
      | "Takes" => {
        let index = usize::try_from(pick_i64(step, "n")?)?;
        let ticket = self.world.take_ticket(index).ok_or_else(|| missing("such ticket"))?;
        self.context(pick_i64(step, "c")?)?.call(ticket)
      },
      | "GoesOn" => self.context(pick_i64(step, "c")?)?.go_on(),
      | "Wakes" => self.context(CALLER)?.go_on(),
      | "Posts" => {
        let (guardian, hook) = (self.guardian.clone(), self.hook.clone());
        match &self.transport {
          | Some(boundary) => boundary.post(Envelope::new(guardian, Message::new(TerminationHookDone), hook)),
          | None => guardian.tell(TerminationHookDone, hook),
        }
        Ok(())
      },
      | "Rest" => Ok(()),
      | action => Err(io::Error::other(format!("unexpected action `{action}`")).into()),
    }
  }
}

impl Drop for Replay {
  /// Lets every thread go on without stops until its call has ended, before
  /// the system goes.
  fn drop(&mut self) {
    self.contexts.clear();
    for thread in self.threads.drain(..) {
      if let (Err(failure), false) = (thread.join(), thread::panicking()) {
        resume_unwind(failure);
      }
    }
    if let Some(executor) = self.world.executor.lock().unwrap().upgrade() {
      executor.inner.with(|s| s.termination_hooks.clear());
    }
    if let Ok(mut system) = self.handle.lock() {
      drop(system.terminate_and_run());
    }
    self.world.tickets.lock().unwrap().clear();
  }
}

impl Driver for Replay {
  type State = Observed;

  fn config() -> DriverConfig {
    DriverConfig { state: &[], nondet: &["lastStep"] }
  }

  fn step(&mut self, step: &Step) -> Result {
    self.steps.borrow_mut().insert(step.action_taken.clone());
    if step.action_taken == "Init" {
      let (outside, steps) = (Rc::clone(&self.outside), Rc::clone(&self.steps));
      *self = Self::new(outside, steps, pick_value(step, "hook")?, pick_value(step, "transport")?);
      return Ok(());
    }
    self.act(step)
  }
}

impl State<Replay> for Observed {
  fn from_driver(replay: &Replay) -> Result<Self> {
    Ok(replay.see())
  }
}

fn directed(run: &str) -> TestRunner<TestConfig> {
  TestRunner {
    test_name: run.into(),
    gen_config: TestConfig {
      spec: SPEC.into(),
      main: Some(MAIN.into()),
      test: run.into(),
      max_samples: Some(1),
      seed: SEED.into(),
    },
  }
}

fn random(max_samples: usize, max_steps: usize) -> TestRunner<RunConfig> {
  TestRunner {
    test_name: "replayStep".into(),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: Some(MAIN.into()),
      init: Some("replayInit".into()),
      step: Some("replayStep".into()),
      max_samples: Some(max_samples),
      max_steps: Some(max_steps),
      seed: resolve_seed(SEED),
    },
  }
}

const STEPS: [&str; 7] = ["Asks", "GoesOn", "Init", "Posts", "Rest", "Takes", "Wakes"];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn system_end_waits_matches_quint_spec() {
  for run in [
    "nextRunWakesTest",
    "lastRunWakesTest",
    "hookIsWaitedForTest",
    "answerWakesTest",
    "answerIsFoundTest",
    "endsBeforeTheSignalTest",
  ] {
    if let Err(error) = run_test(Replay::default(), directed(run)) {
      panic!("{run}: {error:#}");
    }
  }
  let steps = Rc::<RefCell<BTreeSet<String>>>::default();
  if let Err(error) = run_test(Replay::recording(Rc::clone(&steps)), random(400, 40)) {
    panic!("{error:#}");
  }
  assert_eq!(*steps.borrow(), STEPS.map(String::from).into(), "the random traces take every step of the model");
}

fn place(state: &Observed, c: i64) -> Place {
  state.places[&c]
}

type Differs = fn(&Observed, &Observed) -> bool;

/// The schedules on which a broken protocol and the real code part: the run of
/// the broken model, the step at which they do, and how the two states differ.
const CONTROLS: [(&str, &str, Differs); 7] = [
  ("lastIsSilentTest", "GoesOn", |model, real| !model.raised && real.raised),
  ("tailIsSilentTest", "GoesOn", |model, real| !model.raised && real.raised),
  ("listIsSilentTest", "Posts", |model, real| !model.raised && real.raised),
  ("looksAtTheCountTest", "Wakes", |model, real| {
    place(model, CALLER) == Place::Idle && place(real, CALLER) == Place::Asleep
  }),
  ("looksThenRegistersTest", "GoesOn", |model, real| {
    place(model, CALLER) == Place::Asleep && place(real, CALLER) == Place::Idle
  }),
  ("taskUncountedTest", "Posts", |model, real| model.system.live == 0 && real.system.live == 1),
  ("armsAtTheCloseTest", "GoesOn", |model, real| model.complete && !real.complete),
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn system_end_waits_rejects_each_broken_protocol() {
  assert_all_rejected(CONTROLS.map(|(run, step, differs)| {
    rejected_as_named(run, Replay::default(), Some(step), differs, |replay| run_test(replay, directed(run)))
  }));
}
