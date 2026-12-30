// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `recovery_permitter_contract.qnt` on four persistent actors of one actor system whose
//! limit is two recoveries (#2488).
//!
//! The journal keeps the replay of each actor open until the driver answers it. So an actor counts
//! as recovering from the moment its replay reaches the journal.

use std::{
  collections::{BTreeMap, BTreeSet},
  future::{ready, Future, Ready},
  mem,
  panic::panic_any,
  pin::Pin,
  sync::{
    atomic::{AtomicU32, Ordering},
    Arc, Mutex, MutexGuard, Weak,
  },
  task::{Context, Poll, Waker},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    error::IllegalStateError,
    setup::{ActorSystemSetup, ClockSetup},
    supervision::{ActorError, Directive, FailureCause, SupervisorStrategy},
    Actor, ActorContext, PoisonPill, Props,
  },
  executor::ShardBoundary,
  message::{Envelope, Message},
  sync::Arc as KernelArc,
};
use fraktor_actor_port::{supervision::FailureCatcher, Clock};
use fraktor_persistence_kernel::{
  classic::{CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext, RecoveryEvent},
  extension::{PersistenceSetup, PluginSettings},
  journal::{AsyncWriteJournal, JournalSettings, ReplayFilterSettings},
  replay::ReplayFilterMode,
};
use fraktor_persistence_port::journal::{
  JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, run_mbt, Mutant, Walks};

const SPEC: &str = "specs/interface/recovery_permitter_contract.qnt";
const JOURNAL: &str = "gated-journal";
const MAX_CONCURRENT_RECOVERIES: usize = 2;
const RECOVERY_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
struct Observation {
  phases: BTreeMap<i64, String>,
  handled: BTreeSet<i64>,
}

/// Moves only when a recovery times out.
#[derive(Clone, Default)]
struct HandClock(Arc<AtomicU32>);

impl Clock for HandClock {
  fn monotonic(&self) -> Duration {
    RECOVERY_TIMEOUT * self.0.load(Ordering::SeqCst)
  }
}

struct ManualBoundary(ChannelBoundary);

impl ShardBoundary for ManualBoundary {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.0.failure_catcher()
  }

  fn post(&self, envelope: Envelope) {
    self.0.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.0.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.0.has_pending()
  }

  fn close(&self) {
    self.0.close();
  }
}

/// A replay that the journal has not finished.
struct OpenReplay {
  callback: RecoveryCallback,
  answer: Arc<Mutex<Answer>>,
}

#[derive(Default)]
struct Answer {
  result: Option<Result<(), JournalError>>,
  waker: Option<Waker>,
}

struct GatedReplay(Arc<Mutex<Answer>>);

impl Future for GatedReplay {
  type Output = Result<(), JournalError>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let waker = context.waker().clone();
    let mut answer = self.0.lock().expect("answer");
    if let Some(result) = answer.result.take() {
      return Poll::Ready(result);
    }
    let earlier = answer.waker.replace(waker);
    drop(answer);
    drop(earlier);
    Poll::Pending
  }
}

/// What the persistent actors and the journal show to the driver.
#[derive(Default)]
struct Stage {
  observed: Observation,
  replays: BTreeMap<i64, OpenReplay>,
  actors: BTreeMap<i64, ActorRef>,
  /// The actors that fail when they handle `RecoveryCompleted`.
  failing: BTreeSet<i64>,
  /// The actors that panic in their next call of a callback.
  panicking: BTreeSet<(i64, Callback)>,
  /// The failures that the supervisor has decided on.
  failures: i64,
}

/// A callback of a [`Member`] that can panic.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Callback {
  Event,
  ReplaySuccess,
  RecoveryCompleted,
  RecoveryFailure,
  PersistFailure,
}

/// The payload with which a [`Callback`] panics.
struct CallbackPanic;

#[derive(Clone, Default)]
struct SharedStage(Arc<Mutex<Stage>>);

impl SharedStage {
  fn stage(&self) -> MutexGuard<'_, Stage> {
    self.0.lock().expect("stage")
  }

  fn enter(&self, actor: i64, phase: &str) {
    self.stage().observed.phases.insert(actor, phase.to_owned());
  }

  fn answer_replay(&self, actor: i64, result: Result<(), JournalError>) {
    let replay = self.stage().replays.remove(&actor).expect("an open replay");
    let waker = {
      let mut answer = replay.answer.lock().expect("answer");
      answer.result = Some(result);
      answer.waker.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }

  /// Nobody waits for the replay of a stopped actor any more. The waker owns the task that polls the
  /// answer, so it goes too.
  fn abandon_replay(&self, actor: i64) {
    let replay = self.stage().replays.remove(&actor);
    let waker = replay.and_then(|replay| replay.answer.lock().expect("answer").waker.take());
    drop(waker);
  }
}

/// The stage keeps the callbacks of the open replays, and each callback owns its journal. So the
/// journal does not own the stage.
#[derive(Clone)]
struct GatedJournal(Weak<Mutex<Stage>>);

impl JournalPort for GatedJournal {
  type WriteFuture<'a> = Ready<WriteResult>;
  type ReplayFuture<'a> = GatedReplay;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    drop(batches);
    ready(Err(JournalError::IoFailure("gone".into())))
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    _: u64,
    _: u64,
    _: u64,
    callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    let actor = persistence_id.parse().expect("the number of an actor");
    let answer = Arc::new(Mutex::new(Answer::default()));
    let stage = SharedStage(self.0.upgrade().expect("the world drops its system before its stage"));
    stage.enter(actor, "Recovering");
    let earlier = stage.stage().replays.insert(actor, OpenReplay { callback, answer: Arc::clone(&answer) });
    assert!(earlier.is_none(), "an actor has one open replay at a time");
    GatedReplay(answer)
  }

  /// One event is stored, because the journal replays nothing when there is none.
  fn read_highest_sequence_nr(&self, _: &str, _: u64) -> Self::HighestSeqNrFuture<'_> {
    ready(Ok(1))
  }

  fn delete_messages_to(&self, _: &str, _: u64) -> Self::DeleteFuture<'_> {
    ready(Ok(()))
  }
}

struct Work;
struct Save;
struct Crash;

struct Member {
  number: i64,
  persistence_id: String,
  stage: SharedStage,
}

impl Member {
  /// Panics if the driver has asked for it. The lock of the stage is free by then.
  fn called(&self, callback: Callback) {
    let panics = self.stage.stage().panicking.remove(&(self.number, callback));
    if panics {
      panic_any(CallbackPanic);
    }
  }
}

impl PersistentActorBehavior for Member {
  fn persistence_id(&self) -> &str {
    &self.persistence_id
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, event: RecoveryEvent) -> Result<(), ActorError> {
    if matches!(event, RecoveryEvent::RecoveryCompleted) {
      if self.stage.stage().failing.remove(&self.number) {
        return Err(IllegalStateError::new("refuses RecoveryCompleted".into()).into());
      }
      self.stage.enter(self.number, "Running");
      self.called(Callback::RecoveryCompleted);
    } else {
      self.called(Callback::Event);
    }
    Ok(())
  }

  fn on_replay_success(&mut self, _: &mut CommandContext<'_, '_, Self>) {
    if self.stage.stage().panicking.contains(&(self.number, Callback::ReplaySuccess)) {
      self.stage.enter(self.number, "Stranded");
    }
    self.called(Callback::ReplaySuccess);
  }

  fn on_recovery_failure(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: &ActorError, _: Option<&Message>) {
    self.called(Callback::RecoveryFailure);
  }

  fn on_persist_failure(&mut self, _: &mut CommandContext<'_, '_, Self>, _: &ActorError, _: &Message, _: u64) {
    self.called(Callback::PersistFailure);
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    if message.is::<Save>() {
      return ctx.persist(Message::new(self.number), |_, _, _| Ok(()));
    }
    if message.is::<Crash>() {
      return Err(IllegalStateError::new("crash".into()).into());
    }
    assert!(message.is::<Work>(), "an unexpected command");
    self.stage.stage().observed.handled.insert(self.number);
    Ok(())
  }

  fn pre_start(&mut self, _: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.stage.enter(self.number, "Waiting");
    Ok(())
  }

  fn post_stop(&mut self, _: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.stage.enter(self.number, "Stopped");
    self.stage.abandon_replay(self.number);
    Ok(())
  }
}

fn event_of(actor: i64) -> JournalRecord {
  JournalRecord {
    persistence_id: actor.to_string().into(),
    sequence_nr: 1,
    payload: Vec::new(),
    serializer_id: 0,
    manifest: Default::default(),
    adapter_manifest: Default::default(),
    writer_uuid: Default::default(),
    timestamp_millis: 0,
    tags: Vec::new(),
    deleted: false,
  }
}

struct StartMember(i64);

/// Decides `directive` whatever the failure of a member is.
struct Supervisor {
  stage: SharedStage,
  directive: Directive,
}

impl Actor for Supervisor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let number = message.downcast_ref::<StartMember>().expect("the number of a member").0;
    let stage = self.stage.clone();
    let member = context.actor_of_anonymous(EventsourcedActor::props(move || Member {
      number,
      persistence_id: number.to_string(),
      stage: stage.clone(),
    }));
    self.stage.stage().actors.insert(number, member);
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let (stage, directive) = (self.stage.clone(), self.directive);
    SupervisorStrategy::one_for_one(100).with_decider(move |_: &ActorRef, _: &FailureCause| {
      stage.stage().failures += 1;
      directive
    })
  }
}

pub(crate) struct World {
  system: ActorSystem,
  supervisor: ActorRef,
  stage: SharedStage,
  clock: HandClock,
}

impl World {
  fn new() -> Self {
    Self::with(MAX_CONCURRENT_RECOVERIES, Directive::Restart)
  }

  /// A world whose members recover `limit` at a time under a supervisor that decides `directive`.
  pub(crate) fn with(limit: usize, directive: Directive) -> Self {
    let stage = SharedStage::default();
    for actor in 1..=4 {
      stage.enter(actor, "Idle");
    }
    let port = GatedJournal(Arc::downgrade(&stage.0));
    let journal = JournalSettings::new()
      .with_recovery_event_timeout(RECOVERY_TIMEOUT)
      .with_replay_filter(ReplayFilterSettings::new().with_mode(ReplayFilterMode::Off));
    let persistence = PersistenceSetup::new()
      .with_max_concurrent_recoveries(limit)
      .with_plugin(
        JOURNAL,
        PluginSettings::new(move |_, _| {
          let port = port.clone();
          Ok(AsyncWriteJournal::props(move || port.clone()))
        })
        .with_journal(journal),
      )
      .with_default_journal(JOURNAL);
    let clock = HandClock::default();
    let setup =
      ActorSystemSetup::empty().with_setup(persistence).with_setup(ClockSetup::new(KernelArc::new(clock.clone())));
    let mut system = ActorSystem::with_setup("RecoveryLimit", Arc::new(ManualBoundary(ChannelBoundary::new())), setup);
    let members = stage.clone();
    let supervisor = system.actor_of(Props::new(move || Supervisor { stage: members.clone(), directive }));
    system.run_until_idle();
    Self { system, supervisor, stage, clock }
  }

  pub(crate) fn start(&mut self, actor: i64) {
    self.supervisor.tell(StartMember(actor), self.supervisor.no_sender());
    self.system.run_until_idle();
  }

  fn tell<M: Send + Sync + 'static>(&mut self, actor: i64, message: M) {
    let member = self.stage.stage().actors[&actor].clone();
    let no_sender = member.no_sender();
    member.tell(message, no_sender);
    self.system.run_until_idle();
  }

  /// Lets the next call of `callback` by `actor` panic.
  pub(crate) fn panic_in(&mut self, actor: i64, callback: Callback) {
    self.stage.stage().panicking.insert((actor, callback));
  }

  pub(crate) fn complete_recovery(&mut self, actor: i64) {
    self.answer_replay(actor, Ok(()));
  }

  pub(crate) fn fail_recovery(&mut self, actor: i64) {
    self.answer_replay(actor, Err(JournalError::IoFailure("unreadable".into())));
  }

  /// Replays the stored event of `actor` and completes the replay.
  pub(crate) fn replay_event(&mut self, actor: i64) {
    // The callback runs outside the lock of the stage.
    let mut replay = self.stage.stage().replays.remove(&actor).expect("an open replay");
    (replay.callback)(event_of(actor)).expect("the journal takes the event");
    self.stage.stage().replays.insert(actor, replay);
    self.complete_recovery(actor);
  }

  /// Sends a command that persists an event, which the journal fails to write.
  pub(crate) fn fail_write(&mut self, actor: i64) {
    self.tell(actor, Save);
  }

  /// The callbacks that were asked to panic and have not been called.
  pub(crate) fn uncalled(&self) -> Vec<(i64, Callback)> {
    self.stage.stage().panicking.iter().copied().collect()
  }

  /// The phase of each actor, and the number of failures that the supervisor has seen.
  pub(crate) fn phases_and_failures(&self) -> (BTreeMap<i64, String>, i64) {
    let stage = self.stage.stage();
    (stage.observed.phases.clone(), stage.failures)
  }

  fn answer_replay(&mut self, actor: i64, result: Result<(), JournalError>) {
    self.stage.answer_replay(actor, result);
    self.system.run_until_idle();
  }

  /// The other actors see an event, so the time runs out for `actor` alone.
  fn time_out(&mut self, actor: i64) {
    // The callbacks run outside the lock of the stage.
    let mut replays = mem::take(&mut self.stage.stage().replays);
    for (other, replay) in &mut replays {
      if *other != actor {
        let event = event_of(*other);
        (replay.callback)(event).expect("the journal takes the event");
      }
    }
    self.stage.stage().replays.append(&mut replays);
    self.system.run_until_idle();
    self.clock.0.fetch_add(1, Ordering::SeqCst);
    self.system.run_until_idle();
  }

  fn observed(&self) -> Observation {
    self.stage.stage().observed.clone()
  }
}

#[derive(Default)]
struct LimitDriver {
  world: Option<World>,
}

impl LimitDriver {
  fn world(&mut self) -> &mut World {
    self.world.as_mut().expect("initialized")
  }
}

impl ReplayDriver for LimitDriver {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "observed"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Init" {
      self.world = Some(World::new());
      return Ok(());
    }
    let actor = pick(step, "actor");
    let world = self.world();
    match step.action_taken() {
      | "Start" => world.start(actor),
      | "SendCommand" => world.tell(actor, Work),
      | "CompleteRecovery" => world.complete_recovery(actor),
      | "FailRecovery" => world.fail_recovery(actor),
      | "TimeOutRecovery" => world.time_out(actor),
      | "RestartFromRecoveryCompleted" => {
        world.stage.stage().failing.insert(actor);
        world.answer_replay(actor, Ok(()));
      },
      | "RestartRunning" => world.tell(actor, Crash),
      | "Stop" => world.tell(actor, PoisonPill),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.world.as_ref().map_or_else(Observation::default, World::observed))
  }
}

impl Driver for LimitDriver {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<LimitDriver> for Observation {
  fn from_driver(driver: &LimitDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

/// `Eventsourced.scala:309-313`, `RecoveryPermitter.scala:70-80`: the stop of a holder brings one
/// permit back, although two waiters could take one each.
#[test]
fn a_stopped_holder_lets_one_waiter_recover() {
  let mut world = World::new();
  for actor in 1..=4 {
    world.start(actor);
  }
  world.tell(1, PoisonPill);
  let phases: Vec<_> = world.observed().phases.into_values().collect();
  assert_eq!(phases, ["Stopped", "Recovering", "Recovering", "Waiting"]);
}

/// Starts all actors, of which 1 and 2 recover first, lets `leave` end some recoveries, and asserts
/// that the drop of the world releases the stage and the answers of all replays.
fn assert_released_after(leave: impl FnOnce(&mut World)) {
  let mut world = World::new();
  for actor in 1..=4 {
    world.start(actor);
  }
  let answers = |world: &World| -> Vec<_> {
    world.stage.stage().replays.values().map(|replay| Arc::downgrade(&replay.answer)).collect()
  };
  let first = answers(&world);
  leave(&mut world);
  let last = answers(&world);
  assert!(!last.is_empty(), "a replay is still open");
  let stage = Arc::downgrade(&world.stage.0);
  drop(world);
  assert!(stage.upgrade().is_none(), "the stage is released");
  assert!(first.iter().chain(&last).all(|answer| answer.upgrade().is_none()), "the answers are released");
}

#[test]
fn the_stage_is_released_while_replays_are_open() {
  assert_released_after(|_| ());
}

#[test]
fn the_stage_is_released_after_the_stop_of_a_recovering_actor() {
  assert_released_after(|world| world.tell(1, PoisonPill));
}

#[test]
fn the_stage_is_released_after_a_recovery_timed_out() {
  assert_released_after(|world| world.time_out(1));
}

#[test]
fn the_stage_is_released_after_a_recovery_failed() {
  let failure = Err(JournalError::IoFailure("unreadable".into()));
  assert_released_after(|world| world.answer_replay(1, failure));
}

#[test]
fn a_replay_callback_runs_outside_the_stage_lock() {
  let mut world = World::new();
  for actor in 1..=2 {
    world.start(actor);
  }
  let calls = Arc::new(AtomicU32::new(0));
  let (counted, stage) = (Arc::clone(&calls), Arc::downgrade(&world.stage.0));
  let mut replay = world.stage.stage().replays.remove(&2).expect("an open replay");
  let mut callback = replay.callback;
  replay.callback = Box::new(move |event| {
    let stage = stage.upgrade().expect("the world is alive");
    assert!(stage.try_lock().is_ok(), "the stage is locked");
    counted.fetch_add(1, Ordering::SeqCst);
    callback(event)
  });
  world.stage.stage().replays.insert(2, replay);
  world.time_out(1);
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  let phases = world.observed().phases;
  assert_eq!((phases[&1].as_str(), phases[&2].as_str()), ("Stopped", "Recovering"));
}

#[test]
fn an_actor_that_stops_while_it_recovers_leaves_no_open_replay() {
  let mut world = World::new();
  for actor in 1..=4 {
    world.start(actor);
  }
  world.tell(1, PoisonPill);
  world.time_out(2);
  let open: Vec<_> = world.stage.stage().replays.keys().copied().collect();
  assert_eq!(open, [3, 4]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistent_actors_follow_the_recovery_limit() {
  let runs = [
    ("waitersFollowInOrderTest", 9),
    ("commandWaitsForTheRecoveryTest", 9),
    ("stoppedWaiterTakesNoPermitTest", 7),
    ("stoppedHolderReturnsItsPermitTest", 6),
    ("restartFromRecoveryCompletedGoesBehindTheWaitersTest", 8),
    ("permitReturnsOnlyOnceTest", 9),
  ];
  replay_mbt(SPEC, &runs, LimitDriver::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistent_actors_follow_random_walks_of_the_recovery_limit() {
  let walks = Walks { edits: &[], step: "step", count: 20, steps: 15 };
  assert_eq!(run_mbt(SPEC, &walks, LimitDriver::default()), Ok(247));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistent_actors_reject_each_broken_recovery_limit() {
  let mutants = [
    Mutant {
      name: "BugOneRecoveryTooMany",
      run: "waitersFollowInOrderTest",
      edits: &[(
        "if (inPhase(s, \"Recovering\").size() < MAX_CONCURRENT_RECOVERIES)",
        "if (inPhase(s, \"Recovering\").size() <= MAX_CONCURRENT_RECOVERIES)",
      )],
      violates: ("withinTheLimit", "start"),
      diverges: "waitersFollowInOrderTest step 3 Start.phases: expected {\"1\":\"Recovering\",\"2\":\"Recovering\",\"3\":\"Recovering\",\"4\":\"Idle\"}, got {\"1\":\"Recovering\",\"2\":\"Recovering\",\"3\":\"Waiting\",\"4\":\"Idle\"}",
    },
    Mutant {
      name: "BugGrantsTheLastWaiter",
      run: "waitersFollowInOrderTest",
      edits: &[("s.requests.get(a) <= s.requests.get(b)", "s.requests.get(a) >= s.requests.get(b)")],
      violates: ("inTheOrderOfTheRequests", "failRecovery"),
      diverges: "waitersFollowInOrderTest step 5 CompleteRecovery.phases: expected {\"1\":\"Recovering\",\"2\":\"Running\",\"3\":\"Waiting\",\"4\":\"Recovering\"}, got {\"1\":\"Recovering\",\"2\":\"Running\",\"3\":\"Recovering\",\"4\":\"Waiting\"}",
    },
    Mutant {
      name: "BugReturnsThePermitTwice",
      run: "permitReturnsOnlyOnceTest",
      edits: &[("grantFirst(after)\n    else after", "grantFirst(after)\n    else grantFirst(after)")],
      violates: ("withinTheLimit", "stop"),
      diverges: "permitReturnsOnlyOnceTest step 6 Stop.phases: expected {\"1\":\"Stopped\",\"2\":\"Recovering\",\"3\":\"Recovering\",\"4\":\"Recovering\"}, got {\"1\":\"Stopped\",\"2\":\"Recovering\",\"3\":\"Recovering\",\"4\":\"Waiting\"}",
    },
    Mutant {
      name: "BugKeepsTheStoppedWaiter",
      run: "stoppedWaiterTakesNoPermitTest",
      edits: &[("== \"Waiting\") leaveQueue(after, actor)", "== \"Waiting\") after")],
      violates: ("queueIsTheWaiters", "stop"),
      diverges: "stoppedWaiterTakesNoPermitTest step 6 CompleteRecovery.phases: expected {\"1\":\"Running\",\"2\":\"Recovering\",\"3\":\"Recovering\",\"4\":\"Waiting\"}, got {\"1\":\"Running\",\"2\":\"Recovering\",\"3\":\"Stopped\",\"4\":\"Recovering\"}",
    },
    Mutant {
      name: "BugStoppedHolderKeepsThePermit",
      run: "stoppedHolderReturnsItsPermitTest",
      edits: &[("== \"Recovering\") grantFirst(after)", "== \"Recovering\") after")],
      violates: ("noPermitIsLost", "stop"),
      diverges: "stoppedHolderReturnsItsPermitTest step 5 Stop.phases: expected {\"1\":\"Stopped\",\"2\":\"Recovering\",\"3\":\"Waiting\",\"4\":\"Waiting\"}, got {\"1\":\"Stopped\",\"2\":\"Recovering\",\"3\":\"Recovering\",\"4\":\"Waiting\"}",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, LimitDriver::default);
}
