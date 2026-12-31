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

//! An actor on a thread pool that ends an incarnation while its timers, its stash and the
//! failures it recorded for its children hold values whose `Drop` panics (#3871).
//!
//! The system does not end the process on a fatal error, so that a panic that escapes shows as
//! an actor that nobody hears of again instead of ending the test binary.
//!
//! Two kinds of systems run where the test drives them instead. One has no failure catcher, so
//! that the test gets the first panic. The other one is dropped while a child of the actor blocks
//! a thread, so that it ends by force.

use std::any::Any;
use std::cell::RefCell;
use std::fmt;
use std::num::NonZeroUsize;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::settings::CoordinatedShutdownSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::{configuration::FatalErrorSettings, ActorSystem};
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, SchedulerSetup};
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, Directive, FailureCause, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, PoisonPill, Props, Terminated};
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use serde::Deserialize;

use super::stuck_scheduler::{CANCEL_PANIC, NEVER};

/// How long the test waits for the system.
const LIMIT: Duration = Duration::from_secs(10);
/// The name of the child that the target restarts. It stops the others.
const RESTARTED: &str = "restarted";
/// A second value that panics while the first one unwinds would abort the process.
const VALUES: usize = 2;
/// The text of the panic of the last hook of an incarnation that unwinds.
const HOOK_PANIC: &str = "the last hook panics (expected)";
/// The dispatcher of the child that blocks a thread.
const BLOCKING: &str = "blocking";

/// Where an incarnation keeps a value until it ends.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Holder {
  /// Timers that run when the incarnation ends.
  Timers,
  /// Timers that the last hook of the incarnation starts.
  LateTimers,
  Stash,
  ChildFailures,
  /// The message that fails the incarnation. It is one value.
  FailedMessage,
}

/// How the incarnation ends.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Ending {
  Stop,
  Restart,
  /// `pre_start` fails, and the supervisor starts the actor again.
  FailedStart,
  /// Nobody catches the panics, and the last hook of a stop panics.
  UnwoundStop,
  /// Nobody catches the panics, and the last hook before a restart panics.
  UnwoundRestart,
  /// The owner drops the system, whose end does not wait for the actor.
  ForcedEnd,
}

impl Ending {
  /// Whether nobody catches what panics.
  fn is_unwound(self) -> bool {
    matches!(self, Self::UnwoundStop | Self::UnwoundRestart)
  }

  /// Whether the actors run where the test drives them.
  fn is_driven(self) -> bool {
    self.is_unwound() || self == Self::ForcedEnd
  }

  /// Whether the actor goes for good.
  fn stops(self) -> bool {
    matches!(self, Self::Stop | Self::UnwoundStop | Self::ForcedEnd)
  }
}

/// The first panic that the test gets.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
pub(crate) enum Raised {
  NoPanic,
  ByHook,
  ByCancel,
  ByValue,
}

impl Raised {
  fn of(text: &str) -> Self {
    match text {
      | HOOK_PANIC => Self::ByHook,
      | CANCEL_PANIC => Self::ByCancel,
      | _ if text.starts_with("the drop of a value of") => Self::ByValue,
      | _ => panic!("the system panics by itself: {text}"),
    }
  }
}

#[derive(Default)]
struct Journal {
  entries: Mutex<Vec<String>>,
  changed: Condvar,
}

impl Journal {
  fn note(&self, entry: String) {
    self.entries.lock().expect("no panic holds the journal").push(entry);
    self.changed.notify_all();
  }

  fn count(&self, entry: &str) -> usize {
    self.entries.lock().expect("no panic holds the journal").iter().filter(|noted| *noted == entry).count()
  }

  fn wait_for(&self, entry: &str, times: usize) {
    let entries = self.entries.lock().expect("no panic holds the journal");
    let limit = TestTimeFactor::from_env().dilated(LIMIT);
    let is_missing = |entries: &mut Vec<String>| entries.iter().filter(|noted| *noted == entry).count() < times;
    let (entries, waited) = self.changed.wait_timeout_while(entries, limit, is_missing).expect("wait for the system");
    assert!(!waited.timed_out(), "`{entry}` did not happen {times} times; the system did {entries:?}");
  }
}

/// Notes each `Error` that tells of a panic of the user, with the path of its source.
impl EventSink for Journal {
  fn publish(&self, event: &dyn LogEvent) {
    let text = event.message().unwrap_or_default();
    if event.level() == LogLevel::Error && text.contains("panics (expected)") {
      self.note(format!("{}: {text}", event.log_source()));
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// A value of the user. Its drop panics, whoever drops it.
struct Frail {
  holder: Holder,
  journal: Arc<Journal>,
}

impl Drop for Frail {
  fn drop(&mut self) {
    self.journal.note(format!("dropped {:?}", self.holder));
    panic!("{}", drop_panic(self.holder));
  }
}

impl fmt::Debug for Frail {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "a value of {:?}", self.holder)
  }
}

impl fmt::Display for Frail {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Debug::fmt(self, f)
  }
}

fn drop_panic(holder: Holder) -> String {
  format!("the drop of a value of {holder:?} panics (expected)")
}

struct Hold(Holder);
/// Fails the target, which keeps the message for its last hook.
struct Fail(Option<Frail>);
struct Ping;
/// Makes a child fail twice, which goes on both times.
struct ReplaceChildFailure;
/// Makes a child fail with the value.
struct FailWith(Mutex<Option<Frail>>);

/// Makes the target start a child that blocks its thread until the other end is gone.
struct StartBlocked(Mutex<Option<Receiver<()>>>);
struct Block(Mutex<Receiver<()>>);

struct Child(Arc<Journal>);

impl Actor for Child {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(Block(held)) = message.downcast_ref::<Block>() {
      self.0.note(String::from("blocked"));
      assert!(held.lock().unwrap().recv().is_err(), "nobody sends anything");
    }
    let failure = message.downcast_ref::<FailWith>().and_then(|FailWith(value)| value.lock().unwrap().take());
    failure.map_or(Ok(()), |value| Err(ActorError::custom(value)))
  }
}

/// The actor whose incarnation ends. Its hooks leave the stash alone, which the default ones
/// would put back into the mailbox (`Stash.scala:88-101`).
struct Target {
  ending: Ending,
  journal: Arc<Journal>,
  starts_late_timers: bool,
}

impl Target {
  fn value(&self, holder: Holder) -> Frail {
    Frail { holder, journal: Arc::clone(&self.journal) }
  }

  fn child(&self) -> Props {
    let journal = Arc::clone(&self.journal);
    Props::new(move || Child(Arc::clone(&journal)))
  }

  fn fail_child(&self, child: &ActorRef) {
    child.tell(FailWith(Mutex::new(Some(self.value(Holder::ChildFailures)))), child.no_sender());
  }

  fn start_timers(&self, context: &mut ActorContext<'_>, holder: Holder) -> Result<(), ActorError> {
    for number in 0..VALUES {
      let message = Message::new(self.value(holder));
      context.timers().start_single_timer(&format!("{holder:?}-{number}"), message, NEVER)?;
    }
    Ok(())
  }

  fn run_last_hook(&self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if self.starts_late_timers {
      self.start_timers(context, Holder::LateTimers)?;
    }
    self.journal.note(String::from("last hook"));
    assert!(!self.ending.is_unwound(), "{HOOK_PANIC}");
    Ok(())
  }
}

impl Actor for Target {
  /// Keeps the failure of a child, as the typed adapter does (`ActorAdapter.scala:236-277`).
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::stopping_strategy_with_fn(
      |_, child, cause| {
        let directive = if child.path().name() == RESTARTED { Directive::Restart } else { Directive::Stop };
        (directive, Some(cause.clone()))
      },
      |_| false,
    )
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let is_first = self.journal.count("started") == 0;
    self.journal.note(String::from("started"));
    if is_first && self.ending == Ending::FailedStart {
      self.start_timers(context, Holder::Timers)?;
      return Err(ActorError::message("the start fails (expected)"));
    }
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Frail>() {
      context.stash()?;
      self.journal.note(String::from("stashed"));
    } else if message.is::<Terminated>() {
      self.journal.note(String::from("child ended"));
    } else if message.is::<Ping>() {
      self.journal.note(format!("ping after {} starts", self.journal.count("started")));
    } else if let Some(Fail(value)) = message.downcast_ref::<Fail>() {
      return Err(ActorError::message(format!("the target fails with {value:?} (expected)")));
    } else if let Some(StartBlocked(held)) = message.downcast_ref::<StartBlocked>() {
      let child = context.actor_of_anonymous(self.child().with_dispatcher(BLOCKING));
      let held = held.lock().unwrap().take().expect("one message starts one child");
      child.tell(Block(Mutex::new(held)), child.no_sender());
    } else if message.is::<ReplaceChildFailure>() {
      let child = context.actor_of(self.child(), RESTARTED).expect("a free name");
      self.fail_child(&child);
      self.fail_child(&child);
    } else if let Some(Hold(holder)) = message.downcast_ref::<Hold>() {
      match holder {
        | Holder::Timers => self.start_timers(context, Holder::Timers)?,
        | Holder::LateTimers => self.starts_late_timers = true,
        | Holder::Stash => {
          let own = context.self_ref();
          (0..VALUES).for_each(|_| own.tell(self.value(Holder::Stash), own.no_sender()));
        },
        | Holder::ChildFailures => {
          for _ in 0..VALUES {
            let child = context.actor_of_anonymous(self.child());
            context.watch(&child)?;
            self.fail_child(&child);
          }
        },
        | Holder::FailedMessage => {},
      }
    }
    Ok(())
  }

  /// A restart that unwinds ends the system too. This stop behind it is not what the test looks at.
  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if self.ending == Ending::UnwoundRestart {
      return Ok(());
    }
    self.run_last_hook(context)
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.run_last_hook(context)
  }
}

/// Stops or restarts the target that fails, also when its start failed, and hears of its end.
struct Parent(Arc<Journal>, Ending);

impl Actor for Parent {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let strategy = if self.1.stops() {
      SupervisorStrategy::stopping_strategy()
    } else {
      SupervisorStrategy::one_for_one_restarting_initialization_failures(3)
    };
    strategy.with_logging_enabled(false)
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let Self(journal, ending) = self;
    let (journal, ending) = (Arc::clone(journal), *ending);
    let target = context
      .actor_of(
        Props::new(move || Target { ending, journal: Arc::clone(&journal), starts_late_timers: false }),
        "target",
      )
      .expect("a free name");
    context.watch(&target)?;
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Terminated>() {
      self.0.note(String::from("parent told"));
    }
    Ok(())
  }
}

/// Another actor, which watches the target and answers a ping.
struct Watcher(Arc<Journal>, ActorRef);

impl Actor for Watcher {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.watch(&self.1)?;
    self.0.note(String::from("watching"));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.note(String::from(if message.is::<Terminated>() { "watcher told" } else { "watcher answered" }));
    Ok(())
  }
}

/// A system with the target, whose first incarnation ends as [`Ending`] says.
pub(crate) struct Incarnation {
  /// The end by force takes it.
  system: RefCell<Option<ActorSystem>>,
  target: ActorRef,
  watcher: ActorRef,
  journal: Arc<Journal>,
  ending: Ending,
  fails_with_a_value: bool,
  raised: RefCell<Vec<Raised>>,
  /// Its drop lets the blocked child go on.
  _blocks: Option<Sender<()>>,
}

/// The boundary of a system whose actors run where the test drives them. It offers no executor.
struct DrivenBoundary {
  platform: ChannelBoundary,
  catches: bool,
}

impl ShardBoundary for DrivenBoundary {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.platform.failure_catcher().filter(|_| self.catches)
  }

  fn monotonic_time(&self) -> Option<Duration> {
    self.platform.monotonic_time()
  }

  fn close(&self) {
    self.platform.close();
  }
}

/// Returns the system for `ending`, on `scheduler` or else on the default one.
fn system_for(ending: Ending, scheduler: Option<SchedulerSetup>) -> ActorSystem {
  let threads = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let pooled = if ending.is_driven() { BLOCKING } else { DEFAULT_DISPATCHER_ID };
  let mut setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(Dispatchers::with_defaults().with_executor(pooled, threads, Throughput::new(5)))
    .with_setup(CoordinatedShutdownSettings::defaults().with_close_actor_system_timeout(Duration::ZERO))
    .with_setup(FatalErrorSettings::new(false));
  if let Some(scheduler) = scheduler {
    setup = setup.with_setup(scheduler);
  }
  let platform = ChannelBoundary::new();
  let boundary: Arc<dyn ShardBoundary> = if ending.is_driven() {
    Arc::new(DrivenBoundary { platform, catches: !ending.is_unwound() })
  } else {
    Arc::new(platform)
  };
  ActorSystem::with_setup("EndedIncarnation", boundary, setup)
}

impl Incarnation {
  /// Starts the target, on `scheduler` or else on the default one. A failed start ends its first incarnation in this call.
  pub(crate) fn start(ending: Ending, scheduler: Option<SchedulerSetup>) -> Self {
    let mut system = system_for(ending, scheduler);
    let journal = Arc::new(Journal::default());
    system.set_event_sink(Arc::clone(&journal) as Arc<dyn EventSink>);
    let parent = {
      let journal = Arc::clone(&journal);
      let props = Props::new(move || Parent(Arc::clone(&journal), ending));
      system.actor_of_named(props, "parent").expect("a free name")
    };
    if ending.is_driven() {
      system.run_until_idle();
    }
    journal.wait_for("started", 1);
    let path = ActorPath::from_string(&format!("{}/target", parent.path())).expect("a valid path");
    let target = system.resolve_actor_ref(&path);
    let watcher = {
      let (journal, target) = (Arc::clone(&journal), target.clone());
      system.actor_of(Props::new(move || Watcher(Arc::clone(&journal), target.clone())))
    };
    let (blocks, held) = channel();
    let mut incarnation = Self {
      system: RefCell::new(Some(system)),
      target,
      watcher,
      journal,
      ending,
      fails_with_a_value: false,
      raised: RefCell::default(),
      _blocks: None,
    };
    incarnation.wait_for("watching", 1);
    if ending == Ending::FailedStart {
      incarnation.await_next_incarnation();
    }
    if ending == Ending::ForcedEnd {
      incarnation._blocks = Some(blocks);
      incarnation.target.tell(StartBlocked(Mutex::new(Some(held))), incarnation.target.no_sender());
      incarnation.wait_for("blocked", 1);
    }
    incarnation
  }

  /// Runs `work`, and notes the panic that leaves it. Returns whether there was none.
  fn note_panic_of(&self, work: impl FnOnce()) -> bool {
    let Err(payload) = catch_unwind(AssertUnwindSafe(work)) else {
      return true;
    };
    let text = payload.downcast_ref::<String>().cloned();
    let text = text.or_else(|| payload.downcast_ref::<&str>().map(ToString::to_string));
    self.raised.borrow_mut().push(Raised::of(&text.expect("the panic has a text")));
    false
  }

  /// Runs the actors that have no thread of their own, also behind a panic that leaves them.
  fn drive(&self) {
    if let Some(system) = self.system.borrow_mut().as_mut().filter(|_| self.ending.is_driven()) {
      while !self.note_panic_of(|| system.run_until_idle()) {}
    }
  }

  fn wait_for(&self, entry: &str, times: usize) {
    self.drive();
    self.journal.wait_for(entry, times);
  }

  /// Gives the target two values to keep in `holder`, or lets [`end`](Self::end) fail it with one.
  pub(crate) fn hold(&mut self, holder: Holder) {
    if holder == Holder::FailedMessage {
      self.fails_with_a_value = true;
      return;
    }
    self.target.tell(Hold(holder), self.target.no_sender());
    // The next message arrives behind `Hold`, and behind what it sent.
    let kept = match holder {
      | Holder::Stash => "stashed",
      | Holder::ChildFailures => "child ended",
      | _ => return,
    };
    self.wait_for(kept, VALUES);
  }

  /// Records the failure of a child, and then another one of the same child in its place.
  pub(crate) fn replace_child_failure(&self) {
    self.target.tell(ReplaceChildFailure, self.target.no_sender());
    self.wait_for(&self.error_of(&drop_panic(Holder::ChildFailures)), 1);
    self.target.tell(Ping, self.target.no_sender());
    self.wait_for("ping after 1 starts", 1);
  }

  /// Ends the incarnation, and waits until everybody who has to hear of it did.
  pub(crate) fn end(&self) {
    if self.fails_with_a_value || !self.ending.stops() {
      let value =
        self.fails_with_a_value.then(|| Frail { holder: Holder::FailedMessage, journal: Arc::clone(&self.journal) });
      self.target.tell(Fail(value), self.target.no_sender());
    } else if self.ending != Ending::ForcedEnd {
      self.target.tell(PoisonPill, self.target.no_sender());
    }
    match self.ending {
      | Ending::Stop | Ending::UnwoundStop => {
        self.wait_for("parent told", 1);
        self.wait_for("watcher told", 1);
      },
      | Ending::Restart | Ending::FailedStart => self.await_next_incarnation(),
      | Ending::UnwoundRestart => self.drive(),
      | Ending::ForcedEnd => {
        self.drive();
        let system = self.system.borrow_mut().take();
        self.note_panic_of(|| drop(system));
      },
    }
  }

  fn await_next_incarnation(&self) {
    self.target.tell(Ping, self.target.no_sender());
    self.wait_for("ping after 2 starts", 1);
  }

  /// Returns how many values of `holder` are gone.
  pub(crate) fn dropped(&self, holder: Holder) -> usize {
    self.journal.count(&format!("dropped {holder:?}"))
  }

  /// Returns how many `Error`s of the target tell of the drop of a value of `holder`.
  pub(crate) fn errors(&self, holder: Holder) -> usize {
    self.journal.count(&self.error_of(&drop_panic(holder)))
  }

  /// Returns how many `Error`s of the target tell of a task that could not be cancelled.
  pub(crate) fn cancel_errors(&self) -> usize {
    self.journal.count(&self.error_of(CANCEL_PANIC))
  }

  fn error_of(&self, panic: &str) -> String {
    format!("{}: {panic}", self.target.path())
  }

  /// Returns the first panic that the test got from the system. A second one comes only from the
  /// stop behind a restart that unwinds, which drops the message that failed the target.
  pub(crate) fn raised(&self) -> Raised {
    let raised = self.raised.borrow();
    assert!(raised.len() < 2 || self.ending == Ending::UnwoundRestart, "one end raises several panics: {raised:?}");
    raised.first().copied().unwrap_or(Raised::NoPanic)
  }

  /// Returns how often the last hook of the incarnation ran to its end, or to its own panic.
  pub(crate) fn last_hooks(&self) -> usize {
    self.journal.count("last hook")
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
    if self.system.borrow().as_ref().is_none_or(ActorSystem::is_terminated) {
      return false;
    }
    let answers = self.journal.count("watcher answered");
    self.watcher.tell(Ping, self.watcher.no_sender());
    self.wait_for("watcher answered", answers + 1);
    self.system.borrow().as_ref().is_some_and(|system| !system.is_terminated())
  }
}
