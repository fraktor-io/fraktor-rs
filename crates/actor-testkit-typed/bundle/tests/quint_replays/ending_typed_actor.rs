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

//! A typed actor on worker threads whose incarnation ends while its timers, its receive timeout and
//! the stash of its supervisor hold values whose `Drop` panics (#3906).
//!
//! The system does not end the process on a fatal error, so that a panic that escapes shows as an
//! actor that nobody hears of again.

use std::{
  any::Any,
  panic::{catch_unwind, panic_any, AssertUnwindSafe},
  result,
  sync::{Arc, Mutex, PoisonError},
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::ActorRef as ClassicActorRef,
    actor_system::{configuration::FatalErrorSettings, ActorSystem},
    dead_letter::{DeadLetterLogLimit, DeadLetterSettings},
    logging::{Error, LogEvent},
    scheduler::Scheduler,
    setup::{ActorSystemSetup, SchedulerSetup},
    supervision::{ActorError, RestartWindow, SupervisorStrategy as ClassicStrategy},
    Actor, ActorContext as ClassicActorContext, Props as ClassicProps, Terminated,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  event::EventClass,
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::{classic::ClassicActorRefOps, typed::TypedActorRefOps, PropsAdapter},
  behavior::{Behavior, Behaviors, Signal},
  context::ActorContext,
  props::Props,
  timer::TimerScheduler,
};
use fraktor_testkit_typed::{TestError, TestKitSettings};
use serde::Deserialize;

use crate::{
  held_scheduler::{HeldScheduler, CANCEL_PANIC, SCHEDULE_PANIC},
  typed_timers_drop_mbt_test::supervised,
  worker_pool::WorkerPool,
};

/// The delay of the timers of the target. They fire only in [`EndingActor::fire_timers`].
const TIMER: Duration = Duration::from_secs(3600);
/// The receive timeout of the target, which never comes.
const RECEIVE_TIMEOUT: Duration = Duration::from_secs(7200);
pub(crate) const BACKOFF: Duration = Duration::from_secs(10);
/// A second value that panics while the first one unwinds would abort the process.
const VALUES: usize = 2;

/// Where an incarnation keeps values until it ends.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Holder {
  /// Timers that run when the incarnation ends.
  Timers,
  /// Timers that the last signal of the incarnation starts.
  LateTimers,
  /// The message of the receive timeout. It is one value.
  ReceiveTimeout,
  /// The messages that wait in the supervisor for the end of the backoff.
  Stash,
  /// The first timer, which the behavior has started again.
  Replacement,
  /// The first timer, which the drop of a message has started again.
  Nested,
  /// The first timer, which the cancel of a task or the scheduler has started again. The call that is
  /// under way takes it out of its key, and nobody cancels its task (`TimerSchedulerImpl.scala:136-160`).
  Forgotten,
}

pub(crate) const HOLDERS: [Holder; 7] = [
  Holder::Timers,
  Holder::LateTimers,
  Holder::ReceiveTimeout,
  Holder::Stash,
  Holder::Replacement,
  Holder::Nested,
  Holder::Forgotten,
];

/// How the last call of the behavior to its timers failed. The behavior catches the panic.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
pub(crate) enum Heard {
  Nothing,
  /// A message of a timer panicked as it was dropped.
  DropFailure,
  /// The scheduler panicked as it cancelled a timer.
  CancelFailure,
  /// The scheduler panicked as it took a timer.
  ScheduleFailure,
}

impl Heard {
  fn of(payload: &(dyn Any + Send)) -> Self {
    let text = payload.downcast_ref::<String>().map(String::as_str).or_else(|| payload.downcast_ref::<&str>().copied());
    match text.expect("a panic with a text") {
      | CANCEL_PANIC => Self::CancelFailure,
      | SCHEDULE_PANIC => Self::ScheduleFailure,
      | _ => Self::DropFailure,
    }
  }
}

/// How the incarnation ends.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Ending {
  /// The behavior returns `stopped`.
  Stop,
  /// A classic parent restarts the actor, because a sibling failed.
  Restart,
  /// The supervisor of the behavior restarts it at once.
  SupervisedRestart,
  /// The behavior fails, and the parent stops the actor before the backoff ends.
  StopInBackoff,
  /// The behavior fails, and so does its next start. The supervisor gives up.
  GiveUp,
  /// The behavior fails, and the first input that waited in the backoff stops its next incarnation.
  StopInReplay,
  /// The first start fails behind its timers and its receive timeout. The supervisor around every
  /// behavior then stops the actor.
  FailedStart,
  /// The first start answers with `same` behind them. That is no behavior to run, so the actor is
  /// dropped while the panic of that check unwinds.
  RejectedStart,
}

impl Ending {
  /// Returns whether the supervisor waits for the end of a backoff.
  pub(crate) fn has_backoff(self) -> bool {
    matches!(self, Self::StopInBackoff | Self::GiveUp | Self::StopInReplay)
  }
}

/// What `Clone` of a message does, which a timer calls as it delivers.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum OnClone {
  /// The clone keeps the value of the original.
  #[default]
  Share,
  /// The clone has a value of its own, so the original goes with the delivery.
  Copy,
  /// `Clone` panics, and the original goes while that panic unwinds.
  Fail,
}

#[derive(Default)]
struct Journal {
  entries: Mutex<Vec<String>>,
  on_clone: Mutex<OnClone>,
  /// The timers of the target, for the next drop of a value to start the first one again.
  armed: Mutex<Option<TimerScheduler<Command>>>,
}

impl Journal {
  fn note(&self, entry: impl Into<String>) {
    self.entries.lock().unwrap_or_else(PoisonError::into_inner).push(entry.into());
  }

  fn count(&self, entry: &str) -> usize {
    self.entries.lock().unwrap_or_else(PoisonError::into_inner).iter().filter(|noted| *noted == entry).count()
  }

  /// Returns what follows `prefix` in the last entry that has it.
  fn last(&self, prefix: &str) -> Option<String> {
    let entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
    entries.iter().rev().find_map(|noted| noted.strip_prefix(prefix).map(str::to_owned))
  }

  fn arm(&self, timers: TimerScheduler<Command>) {
    *self.armed.lock().unwrap_or_else(PoisonError::into_inner) = Some(timers);
  }

  fn on_clone(&self) -> OnClone {
    *self.on_clone.lock().unwrap_or_else(PoisonError::into_inner)
  }

  fn set_on_clone(&self, on_clone: OnClone) {
    *self.on_clone.lock().unwrap_or_else(PoisonError::into_inner) = on_clone;
  }

  fn disarm(&self) -> Option<TimerScheduler<Command>> {
    self.armed.lock().unwrap_or_else(PoisonError::into_inner).take()
  }
}

/// Notes each `Error` on the event stream that tells of the drop of a value, or of a task that cannot
/// be cancelled.
struct Listener(Arc<Journal>);

impl Actor for Listener {
  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    let Some(error) = message.downcast_ref::<Error>() else { return Ok(()) };
    let tells_of = |cause: &str| error.message().is_some_and(|text| text.contains(cause));
    if HOLDERS.into_iter().any(|holder| tells_of(&drop_panic(holder))) {
      self.0.note("error of a drop");
    }
    if tells_of(CANCEL_PANIC) {
      self.0.note("error of a cancel");
    }
    Ok(())
  }
}

/// A value of the user. Its drop panics, whoever drops it.
struct Frail {
  holder: Holder,
  journal: Arc<Journal>,
  is_relentless: bool,
}

/// The payload of a panic, whose own drop panics.
struct Relentless;

impl Drop for Relentless {
  fn drop(&mut self) {
    panic!("the drop of a payload panics (expected)");
  }
}

impl Drop for Frail {
  fn drop(&mut self) {
    self.journal.note(format!("dropped {:?}", self.holder));
    if let Some(timers) = self.journal.disarm() {
      start_from_outside(&timers, &self.journal, Holder::Nested);
    }
    if self.is_relentless {
      panic_any(Relentless);
    }
    panic!("{}", drop_panic(self.holder));
  }
}

/// The value of a message that is kept for later.
enum Kept {
  Original(Arc<Frail>),
  /// A copy for the behavior, whose drop is no matter of the timers.
  Copy(Holder),
}

impl Kept {
  fn new(value: Frail) -> Self {
    Self::Original(Arc::new(value))
  }
}

impl Clone for Kept {
  fn clone(&self) -> Self {
    match self {
      | Self::Copy(holder) => Self::Copy(*holder),
      | Self::Original(value) => match value.journal.on_clone() {
        | OnClone::Share => Self::Original(Arc::clone(value)),
        | OnClone::Copy => Self::Copy(value.holder),
        | OnClone::Fail => panic!("the clone of a message panics (expected)"),
      },
    }
  }
}

/// Starts the first timer again from the code of another value, or of the scheduler.
fn start_from_outside(timers: &TimerScheduler<Command>, journal: &Arc<Journal>, holder: Holder) {
  let value = Frail { holder, journal: Arc::clone(journal), is_relentless: false };
  let started = timers.start_single_timer(Target::first_key(), Command::Keep(Kept::new(value)), TIMER);
  started.expect("the scheduler takes the timer");
}

fn drop_panic(holder: Holder) -> String {
  format!("the drop of a value of [{holder:?}] panics (expected)")
}

#[derive(Clone)]
enum Command {
  Hold(Holder),
  /// Kept by a timer, the receive timeout or the stash.
  Keep(Kept),
  Fail,
  Quit,
  /// Starts the first timer again, with a value of [`Holder::Replacement`].
  StartAgain,
  /// Lets the next drop of a value start the first timer again, with a value of [`Holder::Nested`].
  ArmDrop,
  /// Lets the next cancel of a task start it again, with a value of [`Holder::Forgotten`].
  ArmCancel,
  /// Lets the scheduler do so before it takes the next task.
  ArmSchedule,
  CancelFirst,
  CancelAll,
  Ping,
}

/// What the incarnations of the target share.
#[derive(Clone)]
struct Target {
  ending: Ending,
  journal: Arc<Journal>,
  scheduler: HeldScheduler,
  /// Whether the message of the first timer panics with a payload whose own drop panics.
  is_relentless: bool,
}

impl Target {
  fn value(&self, holder: Holder) -> Command {
    self.frail(holder, false)
  }

  fn frail(&self, holder: Holder, is_relentless: bool) -> Command {
    Command::Keep(Kept::new(Frail { holder, journal: Arc::clone(&self.journal), is_relentless }))
  }

  fn first_key() -> String {
    format!("{:?}-0", Holder::Timers)
  }

  /// Runs `call`, which the behavior makes to its timers, and notes how it fails.
  fn call(&self, call: impl FnOnce()) {
    let heard =
      catch_unwind(AssertUnwindSafe(call)).map_or_else(|payload| Heard::of(payload.as_ref()), |()| Heard::Nothing);
    self.journal.note(format!("heard {heard:?}"));
  }

  /// Notes how many of the first timers the behavior finds active.
  fn note_active(&self, timers: &TimerScheduler<Command>) {
    let is_active = |number: &usize| timers.is_timer_active(format!("{:?}-{number}", Holder::Timers));
    self.journal.note(format!("active {}", (0..VALUES).filter(is_active).count()));
  }

  fn start_timers(&self, timers: &TimerScheduler<Command>, holder: Holder) {
    for number in 0..VALUES {
      let key = format!("{holder:?}-{number}");
      let value = self.frail(holder, self.is_relentless && number == 0);
      timers.start_single_timer(key, value, TIMER).expect("the scheduler takes the timer");
    }
  }

  fn supervised(self) -> Behavior<Command> {
    let ending = self.ending;
    supervised(ending, Behaviors::try_setup(move |ctx: &mut dyn ActorContext<Command>| self.start(ctx)))
  }

  fn start(&self, ctx: &mut dyn ActorContext<Command>) -> result::Result<Behavior<Command>, ActorError> {
    self.journal.note("started");
    if self.ending == Ending::GiveUp && self.journal.count("started") > 1 {
      return Err(ActorError::from(TestError::new("the next start fails (expected)")));
    }
    let (on_message, on_signal) = (self.clone(), self.clone());
    let (timers, late_timers) = (ctx.timer_scheduler(), ctx.timer_scheduler());
    if matches!(self.ending, Ending::FailedStart | Ending::RejectedStart) {
      self.start_timers(&timers, Holder::Timers);
      ctx.set_receive_timeout(RECEIVE_TIMEOUT, self.value(Holder::ReceiveTimeout));
      return if self.ending == Ending::RejectedStart {
        Ok(Behaviors::same())
      } else {
        Err(ActorError::from(TestError::new("the first start fails (expected)")))
      };
    }
    Ok(Behaviors::try_receive_with_signal(
      move |ctx: &mut dyn ActorContext<Command>, command| on_message.receive(ctx, &timers, command),
      move |_ctx, signal: &Signal| {
        if matches!(signal, Signal::PreRestart | Signal::PostStop) {
          if on_signal.journal.count("holds LateTimers") > on_signal.journal.count("last signal") {
            on_signal.start_timers(&late_timers, Holder::LateTimers);
          }
          on_signal.journal.note("last signal");
        }
        Ok(Behaviors::same())
      },
    ))
  }

  fn receive(
    &self,
    ctx: &mut dyn ActorContext<Command>,
    timers: &TimerScheduler<Command>,
    command: Command,
  ) -> result::Result<Behavior<Command>, ActorError> {
    match command {
      | Command::Hold(holder) => {
        match holder {
          | Holder::Timers => self.start_timers(timers, holder),
          | Holder::ReceiveTimeout => ctx.set_receive_timeout(RECEIVE_TIMEOUT, self.value(holder)),
          | _ => {},
        }
        self.journal.note(format!("holds {holder:?}"));
        self.note_active(timers);
      },
      | Command::Fail => return Err(ActorError::from(TestError::new("the target fails (expected)"))),
      | Command::StartAgain => {
        self.call(|| {
          let value = self.value(Holder::Replacement);
          timers.start_single_timer(Self::first_key(), value, TIMER).expect("the scheduler takes the timer");
        });
        self.note_active(timers);
      },
      | Command::ArmDrop => self.journal.arm(timers.clone()),
      | Command::ArmCancel => {
        let (timers, journal) = (timers.clone(), Arc::clone(&self.journal));
        self.scheduler.arm_cancel(TIMER, move || start_from_outside(&timers, &journal, Holder::Forgotten));
      },
      | Command::ArmSchedule => {
        let (timers, journal) = (timers.clone(), Arc::clone(&self.journal));
        self.scheduler.arm_schedule(TIMER, move || start_from_outside(&timers, &journal, Holder::Forgotten));
      },
      | Command::CancelFirst => {
        self.call(|| timers.cancel(Self::first_key()));
        self.note_active(timers);
      },
      | Command::CancelAll => {
        self.call(|| timers.cancel_all());
        self.note_active(timers);
      },
      | Command::Quit => return Ok(Behaviors::stopped()),
      | Command::Ping => self.journal.note(format!("ping after {} starts", self.journal.count("started"))),
      | Command::Keep(Kept::Copy(holder)) => {
        self.journal.note(format!("got {holder:?}"));
        self.note_active(timers);
      },
      | Command::Keep(Kept::Original(value)) => {
        self.journal.note(format!("got {:?}", value.holder));
        self.call(|| drop(value));
      },
    }
    Ok(Behaviors::same())
  }
}

/// Fails, so that the parent restarts all its children.
struct Fuse;

impl Actor for Fuse {
  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    Err(ActorError::message("the sibling fails (expected)"))
  }
}

struct StopTarget;
struct BlowFuse;

/// The classic parent of the target, which watches it.
struct Parent {
  target: Target,
  children: Option<(ClassicActorRef, ClassicActorRef)>,
}

impl Actor for Parent {
  fn supervisor_strategy(&self) -> ClassicStrategy {
    let restarts = if self.target.ending == Ending::RejectedStart { 0 } else { 3 };
    ClassicStrategy::all_for_one(restarts, RestartWindow::Unbounded).with_logging_enabled(false)
  }

  fn pre_start(&mut self, context: &mut ClassicActorContext<'_>) -> result::Result<(), ActorError> {
    let recipe = PropsAdapter::props(self.target.clone().supervised(), &Props::empty());
    let target = context.actor_of(recipe, "target")?;
    context.watch(&target)?;
    self.children = Some((target, context.actor_of(ClassicProps::new(|| Fuse), "fuse")?));
    Ok(())
  }

  fn receive(&mut self, context: &mut ClassicActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    let Some((target, fuse)) = &self.children else { return Ok(()) };
    if message.is::<Terminated>() {
      self.target.journal.note("parent told");
    } else if message.is::<StopTarget>() {
      context.stop(target);
    } else if message.is::<BlowFuse>() {
      fuse.tell((), fuse.no_sender());
    }
    Ok(())
  }
}

struct Ask;

/// Another actor, which watches the target and answers.
struct Watcher(Arc<Journal>, ClassicActorRef);

impl Actor for Watcher {
  fn pre_start(&mut self, context: &mut ClassicActorContext<'_>) -> result::Result<(), ActorError> {
    context.watch(&self.1)?;
    Ok(())
  }

  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    self.0.note(if message.is::<Terminated>() { "watcher told" } else { "watcher answered" });
    Ok(())
  }
}

/// A system with the target, whose first incarnation ends as [`Ending`] says.
pub(crate) struct EndingActor {
  system: ActorSystem,
  pool: WorkerPool,
  scheduler: HeldScheduler,
  parent: ClassicActorRef,
  watcher: ClassicActorRef,
  target: ActorRef<Command>,
  journal: Arc<Journal>,
  ending: Ending,
  stashes: bool,
  /// Whether the inputs that wait are classic messages of another type.
  has_other_inputs: bool,
}

impl EndingActor {
  pub(crate) fn start(ending: Ending) -> Self {
    Self::start_with(ending, HeldScheduler::default(), false)
  }

  /// Starts the target on a system that cannot cancel its timers: each task panics.
  pub(crate) fn start_with_stuck_tasks(ending: Ending) -> Self {
    Self::start_with(ending, HeldScheduler::stuck_at(TIMER), false)
  }

  /// Starts the target on a system that takes no timer behind the first ones. The message of the
  /// first timer panics with a payload whose own drop panics.
  pub(crate) fn start_with_full_scheduler(ending: Ending) -> Self {
    Self::start_with(ending, HeldScheduler::full_behind(TIMER, VALUES), true)
  }

  fn start_with(ending: Ending, scheduler: HeldScheduler, is_relentless: bool) -> Self {
    let pool = WorkerPool::new_open(WorkerPool::thread_pool_factory());
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5))
      .with_executor(INTERNAL_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5));
    let of_system = scheduler.clone();
    let setup = ActorSystemSetup::empty()
      .with_setup(std_dispatcher_prerequisites())
      .with_setup(dispatchers)
      .with_setup(FatalErrorSettings::new(false))
      // The listener would be the last owner of a dead letter, whose drop then belongs to that actor.
      .with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None))
      .with_setup(SchedulerSetup::new(move |_, _, _| Arc::new(of_system.clone()) as Arc<dyn Scheduler>));
    let mut system = ActorSystem::with_setup("EndingTypedActor", Arc::new(ChannelBoundary::new()), setup);
    let journal = Arc::new(Journal::default());
    let of_listener = Arc::clone(&journal);
    let listener = system.actor_of(ClassicProps::new(move || Listener(Arc::clone(&of_listener))));
    system.event_stream().subscribe(Some(listener), EventClass::of::<Error>());
    let recipe = Target { ending, journal: Arc::clone(&journal), scheduler: scheduler.clone(), is_relentless };
    let props = ClassicProps::new(move || Parent { target: recipe.clone(), children: None });
    let parent = system.actor_of_named(props, "parent").expect("a free name");
    Self::rest(&pool);
    let target_path = format!("{}/target", parent.path());
    let target = system.resolve_actor_ref(&ActorPath::from_string(&target_path).expect("a valid path"));
    let (of_watcher, watched) = (Arc::clone(&journal), target.clone());
    let watcher = system.actor_of(ClassicProps::new(move || Watcher(Arc::clone(&of_watcher), watched.clone())));
    Self::rest(&pool);
    let target = target.to_typed();
    Self { system, pool, scheduler, parent, watcher, target, journal, ending, stashes: false, has_other_inputs: false }
  }

  /// Waits until the workers have nothing left to run.
  fn rest(pool: &WorkerPool) {
    let limit = TestKitSettings::new().dilated(Duration::from_secs(10));
    assert!(pool.wait_rest(limit), "the workers did not come to rest");
  }

  /// Gives the target values to keep in `holder`, or lets [`end`](Self::end) do so.
  pub(crate) fn hold(&mut self, holder: Holder) {
    self.stashes |= holder == Holder::Stash;
    self.target.tell(Command::Hold(holder));
    Self::rest(&self.pool);
  }

  /// Lets [`end`](Self::end) give the target classic messages of another type to stash.
  pub(crate) fn hold_inputs_of_another_type(&mut self) {
    self.has_other_inputs = true;
    self.hold(Holder::Stash);
  }

  /// Lets the behavior start its first timer again.
  pub(crate) fn start_timer_again(&self) {
    self.target.tell(Command::StartAgain);
    Self::rest(&self.pool);
  }

  /// Lets the next drop of a value start the first timer again, on the thread that drops it.
  pub(crate) fn arm_drop(&self) {
    self.target.tell(Command::ArmDrop);
    Self::rest(&self.pool);
  }

  /// Lets the next cancel of a task start the first timer again, before that cancel returns.
  pub(crate) fn arm_cancel(&self) {
    self.target.tell(Command::ArmCancel);
    Self::rest(&self.pool);
  }

  /// Lets the scheduler start the first timer again before it takes the next task.
  pub(crate) fn arm_schedule(&self) {
    self.target.tell(Command::ArmSchedule);
    Self::rest(&self.pool);
  }

  /// Lets the behavior cancel its first timer.
  pub(crate) fn cancel_first(&self) {
    self.target.tell(Command::CancelFirst);
    Self::rest(&self.pool);
  }

  /// Lets every timer that is not cancelled send its message.
  pub(crate) fn fire_timers(&self) {
    self.scheduler.elapse(TIMER);
    Self::rest(&self.pool);
  }

  /// Lets every timer deliver a clone with a value of its own, beside the drop of its original.
  pub(crate) fn deliver_copies(&self) {
    self.fire_with(OnClone::Copy);
  }

  /// Lets the clone of the first message panic while the delivery has the last handle of the original.
  /// This ends the incarnation.
  pub(crate) fn deliver_failing_clone(&self) {
    self.fire_with(OnClone::Fail);
    self.target.tell(Command::Ping);
    Self::rest(&self.pool);
  }

  fn fire_with(&self, on_clone: OnClone) {
    self.journal.set_on_clone(on_clone);
    self.fire_timers();
    self.journal.set_on_clone(OnClone::Share);
  }

  /// Lets the behavior cancel all its timers.
  pub(crate) fn cancel_all(&self) {
    self.target.tell(Command::CancelAll);
    Self::rest(&self.pool);
  }

  /// Ends the incarnation, and lets the workers finish.
  pub(crate) fn end(&self) {
    match self.ending {
      | Ending::Stop => self.target.tell(Command::Quit),
      | Ending::Restart => self.parent.tell(BlowFuse, self.parent.no_sender()),
      | _ => self.target.tell(Command::Fail),
    }
    Self::rest(&self.pool);
    if self.ending == Ending::StopInReplay {
      self.target.tell(Command::Quit);
    }
    if self.stashes {
      (0..VALUES).for_each(|_| {
        let value = Frail { holder: Holder::Stash, journal: Arc::clone(&self.journal), is_relentless: false };
        if self.has_other_inputs {
          let target = self.target.to_classic().expect("the target runs on the kernel");
          target.tell(value, target.no_sender());
        } else {
          self.target.tell(Command::Keep(Kept::new(value)));
        }
      });
    }
    Self::rest(&self.pool);
    match self.ending {
      | Ending::StopInBackoff => self.parent.tell(StopTarget, self.parent.no_sender()),
      | Ending::GiveUp | Ending::StopInReplay => self.scheduler.elapse(BACKOFF),
      | _ => self.target.tell(Command::Ping),
    }
    Self::rest(&self.pool);
  }

  /// Returns how many timers of the target have been cancelled.
  pub(crate) fn cancelled(&self) -> usize {
    self.scheduler.cancelled(TIMER)
  }

  /// Returns how many of its first timers the behavior found active behind its last command.
  pub(crate) fn active(&self) -> usize {
    self.journal.last("active ").map_or(0, |count| count.parse().expect("a number"))
  }

  /// Returns how the last call of the behavior to its timers failed.
  pub(crate) fn heard(&self) -> Heard {
    let of = [Heard::DropFailure, Heard::CancelFailure, Heard::ScheduleFailure];
    let last = self.journal.last("heard ");
    of.into_iter().find(|heard| last == Some(format!("{heard:?}"))).unwrap_or(Heard::Nothing)
  }

  /// Returns how many values of `holder` are gone.
  pub(crate) fn dropped(&self, holder: Holder) -> usize {
    self.journal.count(&format!("dropped {holder:?}"))
  }

  /// Returns how many values of `holder` a timer has handed to the behavior.
  pub(crate) fn delivered(&self, holder: Holder) -> usize {
    self.journal.count(&format!("got {holder:?}"))
  }

  /// Returns how many `Error`s tell of the drop of a value.
  pub(crate) fn drop_errors(&self) -> usize {
    self.journal.count("error of a drop")
  }

  /// Returns how many `Error`s tell of a task that could not be cancelled.
  pub(crate) fn cancel_errors(&self) -> usize {
    self.journal.count("error of a cancel")
  }

  /// Returns how many incarnations got a last signal.
  pub(crate) fn last_signals(&self) -> usize {
    self.journal.count("last signal")
  }

  pub(crate) fn parent_is_told(&self) -> bool {
    self.journal.count("parent told") > 0
  }

  pub(crate) fn watcher_is_told(&self) -> bool {
    self.journal.count("watcher told") > 0
  }

  /// Returns whether the target has a second incarnation that handles messages.
  pub(crate) fn runs_again(&self) -> bool {
    self.journal.count("ping after 2 starts") > 0
  }

  /// Returns whether the other actors of the system still run.
  pub(crate) fn others_run(&self) -> bool {
    let answers = self.journal.count("watcher answered");
    self.watcher.tell(Ask, self.watcher.no_sender());
    Self::rest(&self.pool);
    self.journal.count("watcher answered") > answers && !self.system.is_terminated()
  }
}
