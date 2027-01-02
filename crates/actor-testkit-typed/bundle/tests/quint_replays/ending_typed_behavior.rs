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

//! A typed actor on worker threads whose behavior owns several values with a `Drop` that panics
//! (#3915).
//!
//! The system does not end the process on a fatal error, so that a panic that escapes shows as an
//! actor that nobody hears of again.

use std::{
  num::NonZeroU32,
  result,
  sync::{Arc, Mutex, PoisonError},
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::ActorRef as ClassicActorRef,
    actor_system::{
      configuration::{FatalErrorSettings, LoggingSettings},
      ActorSystem,
    },
    logging::{Error, LogEvent, LogLevel},
    setup::ActorSystemSetup,
    supervision::{ActorError, RestartWindow, SupervisorStrategy as ClassicStrategy},
    Actor, ActorContext as ClassicActorContext, Props as ClassicProps, Terminated,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  event::EventClass,
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::{classic::ClassicActorRefOps, PropsAdapter},
  behavior::{Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget, Signal},
  context::ActorContext,
  props::Props,
  receptionist::{Receptionist, ReceptionistSetup, ServiceKey},
  routing::Routers,
};
use fraktor_testkit_typed::{test_probe::TestProbe, TestError, TestKitSettings};
use serde::{Deserialize, Serialize};

use crate::{
  frail::{Frail, Journal},
  kept_deliveries::KeptDeliveries,
  typed_behavior_drop_mbt_test::supervised,
  unrun_behavior::making,
  waiting_adaptation::adapting,
  waiting_unstash::{self, deferring},
  worker_pool::WorkerPool,
};

/// Where a behavior keeps its values.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Surface {
  /// The function for messages and the function for signals.
  Handlers,
  /// The state of a mutable behavior, and both functions around it.
  MutableState,
  /// An interceptor, and the two functions of the behavior inside it.
  Interceptor,
  /// The last behavior, and the callback of the `stopped` that it returns.
  StopCallback,
  /// Two messages that wait in a group router for its first `Listing`, and the function that gives
  /// their hash keys.
  WaitingMessages,
  /// The function that gives hash keys and the broadcast predicate of a pool router.
  PoolFunctions,
  /// Two messages that a producer controller has loaded from its durable queue.
  LoadedMessages,
  /// Three messages that a producer controller has sent, or is to send.
  UnconfirmedMessages,
  /// The message that a consumer controller has delivered, and two in its stash.
  StashedDeliveries,
  /// Two messages that a work pulling controller has given to a worker. The producer controller of
  /// that worker is a child, and keeps both as well.
  WorkerMessages,
  /// Two messages that wait in a work pulling controller for a worker.
  WaitingWork,
  /// Two messages that a work pulling controller has asked its queue to store.
  StoringWork,
  /// Two messages that a work pulling controller without a producer has loaded from its queue.
  LoadedWork,
  /// Two messages that wait for the start of the system, and the three functions of the guardian.
  /// `StartingGuardian` runs it.
  StartingGuardian,
  /// The functions of two unstashes that an effector has put off, and two messages in the stash.
  WaitingUnstash,
  /// The answer of an ask that comes behind the stop, the function that maps it, and the one around.
  LateAnswer,
  /// Both functions of an ask whose request cannot be made.
  RefusedRequest,
  /// A piped result behind the stop, the function that maps it, and the one around. With
  /// [`Ending::Fail`], the two functions around one that panics.
  PipedResult,
  /// A message for a spawned adapter that comes behind the stop, and the function of the adapter.
  AdaptedMessage,
  /// The functions of two spawned adapters.
  SpawnedAdapters,
  /// The functions of two registered adapters. [`Ending::Replace`] registers others in their place.
  RegisteredAdapters,
  /// The factory of a deferred behavior that a handler returns. The factory panics.
  ReturnedFactory,
  /// The factories of two children. The name of the first one is taken, and that of the second one is
  /// illegal. With [`Ending::Replace`] the actor catches both refusals.
  RefusedChildren,
}

impl Surface {
  /// Every place that a controller of reliable delivery keeps messages in.
  pub(crate) const fn is_delivery(self) -> bool {
    matches!(
      self,
      Self::LoadedMessages
        | Self::UnconfirmedMessages
        | Self::StashedDeliveries
        | Self::WorkerMessages
        | Self::WaitingWork
        | Self::StoringWork
        | Self::LoadedWork
    )
  }

  /// Every place of a function that is to adapt a message for the actor.
  const fn is_adaptation(self) -> bool {
    matches!(
      self,
      Self::LateAnswer
        | Self::RefusedRequest
        | Self::PipedResult
        | Self::AdaptedMessage
        | Self::SpawnedAdapters
        | Self::RegisteredAdapters
    )
  }

  /// Every behavior that never runs. Its values go while another panic unwinds.
  pub(crate) const fn never_runs(self) -> bool {
    matches!(self, Self::ReturnedFactory | Self::RefusedChildren)
  }

  /// Every place that keeps the panics inside, because it has nobody to tell.
  pub(crate) const fn is_silent(self) -> bool {
    self.is_delivery()
      || self.is_adaptation()
      || self.never_runs()
      || matches!(self, Self::StartingGuardian | Self::WaitingUnstash)
  }

  /// The command protocol of these actors has no message that ends them.
  const fn ends_from_outside(self) -> bool {
    self.is_delivery() || matches!(self, Self::WaitingMessages | Self::PoolFunctions)
  }
}

/// How the behavior goes.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Ending {
  Stop,
  /// A classic parent restarts the actor, because a sibling failed.
  Restart,
  /// The supervisor of the behavior restarts it at once.
  SupervisedRestart,
  /// The behavior returns another one.
  Replace,
  /// The code of the user panics while the values wait, which stops the actor.
  Fail,
}

impl Ending {
  /// Returns whether the actor is gone afterwards.
  pub(crate) const fn is_stop(self) -> bool {
    matches!(self, Self::Stop | Self::Fail)
  }
}

/// What the end of a behavior shows outside.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Shown {
  /// How many values are gone.
  pub(crate) dropped: usize,
  /// How many `Error`s of the target tell of the drop of a value.
  pub(crate) errors: usize,
  /// Whether the callback of `stopped` has run once.
  pub(crate) callback_ran: bool,
  pub(crate) parent_told: bool,
  pub(crate) watcher_told: bool,
  /// Whether the behavior behind the first one handles messages.
  pub(crate) next_runs: bool,
  /// Whether the other actors of the system still run.
  pub(crate) others_run: bool,
}

const TARGET_ERROR: &str = "error of the target";
const OTHER_ERROR: &str = "error of another actor";

/// Notes each `Error` on the event stream that tells of the drop of a value.
struct Listener(Arc<Journal>);

impl Actor for Listener {
  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(error) = message.downcast_ref::<Error>() {
      if error.message().is_some_and(|text| text.contains(Frail::PANIC)) {
        let is_of_target = error.log_source().to_string().contains("/parent/target");
        self.0.note(if is_of_target { TARGET_ERROR } else { OTHER_ERROR });
      }
    }
    Ok(())
  }
}

#[derive(Clone)]
pub(crate) enum Command {
  Quit,
  Fail,
  Replace,
  Ping,
  /// Goes into the stash of an effector, and panics when it has its turn.
  Burst,
  /// Asks an effector for its stash.
  Unstash,
  /// Waits in the group router, or in the stash of an effector. No behavior gets one.
  Keep(#[expect(dead_code, reason = "only its drop matters")] Arc<Frail>),
}

/// Lets every message through, and owns a value.
struct Passing(#[expect(dead_code, reason = "only its drop matters")] Frail);

impl BehaviorInterceptor<Command> for Passing {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Command>,
    message: Command,
    target: &ReceiveTarget<'_, Command>,
  ) -> result::Result<PartialReceive<Command>, ActorError> {
    target.apply(ctx, message)
  }
}

type Handled = result::Result<Behavior<Command>, ActorError>;

/// What the incarnations of the target share.
#[derive(Clone)]
struct Target {
  surface: Surface,
  ending: Ending,
  journal: Arc<Journal>,
}

impl Target {
  fn props(self) -> ClassicProps {
    let controller = KeptDeliveries::props(self.surface, &self.journal);
    controller.unwrap_or_else(|| PropsAdapter::props(self.behavior(), &Props::empty()))
  }

  /// The recipe of the actor owns no value, because it outlives the incarnation.
  fn behavior(self) -> Behavior<Command> {
    let ending = self.ending;
    supervised(
      ending,
      Behaviors::setup(move |ctx: &mut dyn ActorContext<Command>| {
        self.journal.note("started");
        if self.journal.count("started") > 1 {
          self.next()
        } else {
          self.first(ctx)
        }
      }),
    )
  }

  /// The behavior that owns the values.
  fn first(&self, ctx: &mut dyn ActorContext<Command>) -> Behavior<Command> {
    match self.surface {
      | Surface::Handlers => self.handlers(),
      | Surface::MutableState => {
        let (on_message, on_signal, target) = (self.value(), self.value(), self.clone());
        Behaviors::try_receive_mut_with_signal(
          self.value(),
          move |state: &mut Frail, _ctx, command| {
            state.touch();
            on_message.touch();
            target.answer(&command)
          },
          move |_state, _ctx, _signal: &Signal| {
            on_signal.touch();
            Ok(Behaviors::unhandled())
          },
        )
      },
      | Surface::Interceptor => {
        let journal = Arc::clone(&self.journal);
        Behaviors::intercept(move || Passing(Frail::new(&journal)), self.handlers())
      },
      | Surface::StopCallback => {
        let (value, target) = (self.value(), self.clone());
        Behaviors::try_receive_message(move |command| {
          value.touch();
          target.answer(&command)
        })
      },
      | Surface::WaitingMessages => {
        let mapping = self.value();
        let router = Routers::group(ServiceKey::new("nobody"));
        router.with_consistent_hashing_routing(NonZeroU32::MIN, move |_| mapping.text()).into()
      },
      | Surface::PoolFunctions => {
        let (mapping, predicate) = (self.value(), self.value());
        let router = Routers::pool(1, Behaviors::ignore());
        let router = router.with_consistent_hashing_routing(NonZeroU32::MIN, move |_| mapping.text());
        router.with_broadcast_predicate(move |_| predicate.text().is_empty()).into()
      },
      | Surface::WaitingUnstash => deferring(ctx, &self.journal),
      | surface if surface.is_adaptation() => adapting(ctx, &self.journal, (surface, self.ending), self.next()),
      | surface if surface.never_runs() => making(ctx, &self.journal, (surface, self.ending), self.next()),
      // The other targets are controllers of reliable delivery.
      | _ => Behaviors::empty(),
    }
  }

  fn value(&self) -> Frail {
    Frail::new(&self.journal)
  }

  fn handlers(&self) -> Behavior<Command> {
    let (on_message, on_signal, target) = (self.value(), self.value(), self.clone());
    Behaviors::try_receive_with_signal(
      move |_ctx: &mut dyn ActorContext<Command>, command| {
        on_message.touch();
        target.answer(&command)
      },
      move |_ctx, _signal: &Signal| {
        on_signal.touch();
        Ok(Behaviors::unhandled())
      },
    )
  }

  fn answer(&self, command: &Command) -> Handled {
    match command {
      | Command::Quit if self.surface == Surface::StopCallback => {
        let (value, journal) = (self.value(), Arc::clone(&self.journal));
        Ok(Behaviors::stopped_with_post_stop(move || {
          value.touch();
          journal.note("callback ran");
        }))
      },
      | Command::Quit => Ok(Behaviors::stopped()),
      | Command::Fail => Err(ActorError::from(TestError::new("the target fails (expected)"))),
      | Command::Replace => Ok(self.next()),
      | Command::Ping | Command::Burst | Command::Unstash | Command::Keep(_) => Ok(Behaviors::same()),
    }
  }

  /// The behavior behind the first one. It owns no value.
  fn next(&self) -> Behavior<Command> {
    let journal = Arc::clone(&self.journal);
    Behaviors::receive_message(move |command| {
      if matches!(command, Command::Ping) {
        journal.note("next answered");
      }
      Behaviors::same()
    })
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
    ClassicStrategy::all_for_one(3, RestartWindow::Unbounded).with_logging_enabled(false)
  }

  fn pre_start(&mut self, context: &mut ClassicActorContext<'_>) -> result::Result<(), ActorError> {
    let target = context.actor_of(self.target.clone().props(), "target")?;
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

/// A receptionist that answers nobody, so that a group router waits for its first `Listing`.
fn silent_receptionist() -> ReceptionistSetup {
  let kept = Mutex::new(Vec::new());
  ReceptionistSetup::new(move |system| {
    let probe = TestProbe::new(system);
    let receptionist = Receptionist::new(probe.actor_ref().clone());
    kept.lock().unwrap_or_else(PoisonError::into_inner).push(probe);
    Ok(receptionist)
  })
}

/// The setup of a system that runs all its actors on `pool`.
pub(crate) fn setup_on(pool: &WorkerPool) -> ActorSystemSetup {
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5))
    .with_executor(INTERNAL_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5));
  let logging = LoggingSettings::defaults().with_log_level(LogLevel::Error).with_stdout_log_level(LogLevel::Off);
  ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(dispatchers)
    .with_setup(logging)
    .with_setup(FatalErrorSettings::new(false))
}

/// A system with the target, whose first behavior goes as [`Ending`] says.
pub(crate) struct EndingBehavior {
  system: ActorSystem,
  pool: WorkerPool,
  parent: ClassicActorRef,
  watcher: ClassicActorRef,
  target: ActorRef<Command>,
  journal: Arc<Journal>,
  surface: Surface,
  ending: Ending,
}

impl EndingBehavior {
  pub(crate) fn start(surface: Surface, ending: Ending) -> Self {
    let pool = WorkerPool::new_open(WorkerPool::thread_pool_factory());
    let mut setup = setup_on(&pool);
    if surface == Surface::WaitingMessages {
      setup = setup.with_setup(silent_receptionist());
    }
    let mut system = ActorSystem::with_setup("EndingTypedBehavior", Arc::new(ChannelBoundary::new()), setup);
    let journal = Arc::new(Journal::default());
    let of_listener = Arc::clone(&journal);
    let listener = system.actor_of(ClassicProps::new(move || Listener(Arc::clone(&of_listener))));
    system.event_stream().subscribe(Some(listener), EventClass::of::<Error>());
    let recipe = Target { surface, ending, journal: Arc::clone(&journal) };
    let props = ClassicProps::new(move || Parent { target: recipe.clone(), children: None });
    let parent = system.actor_of_named(props, "parent").expect("a free name");
    Self::rest(&pool);
    let target_path = format!("{}/target", parent.path());
    let target = system.resolve_actor_ref(&ActorPath::from_string(&target_path).expect("a valid path"));
    let (of_watcher, watched) = (Arc::clone(&journal), target.clone());
    let watcher = system.actor_of(ClassicProps::new(move || Watcher(Arc::clone(&of_watcher), watched.clone())));
    Self::rest(&pool);
    KeptDeliveries::new(&mut system, &pool, &journal).fill(surface, &target);
    let started = Self { system, pool, parent, watcher, target: target.to_typed(), journal, surface, ending };
    let commands = match surface {
      | Surface::WaitingMessages => vec![started.keep(), started.keep()],
      | Surface::WaitingUnstash => waiting_unstash::commands(&started.journal).into(),
      | _ => Vec::new(),
    };
    commands.into_iter().for_each(|command| started.target.tell(command));
    Self::rest(&started.pool);
    started
  }

  fn keep(&self) -> Command {
    Command::Keep(Arc::new(Frail::new(&self.journal)))
  }

  /// Waits until the workers have nothing left to run.
  pub(crate) fn rest(pool: &WorkerPool) {
    let limit = TestKitSettings::new().dilated(Duration::from_secs(10));
    assert!(pool.wait_rest(limit), "the workers did not come to rest");
  }

  /// Ends the behavior, and lets the workers finish.
  pub(crate) fn end(&self) {
    self.journal.arm();
    match self.ending {
      | Ending::Stop if self.surface.ends_from_outside() => self.parent.tell(StopTarget, self.parent.no_sender()),
      | Ending::Stop => self.target.tell(Command::Quit),
      | Ending::Restart => self.parent.tell(BlowFuse, self.parent.no_sender()),
      | Ending::SupervisedRestart | Ending::Fail => self.target.tell(Command::Fail),
      | Ending::Replace => self.target.tell(Command::Replace),
    }
    Self::rest(&self.pool);
    if !self.ending.is_stop() {
      self.target.tell(Command::Ping);
      Self::rest(&self.pool);
    }
  }

  /// What the end has shown so far.
  pub(crate) fn shown(&self) -> Shown {
    assert_eq!(self.journal.count(OTHER_ERROR), 0, "no other actor tells of the drop of a value");
    Shown {
      dropped: self.journal.dropped(),
      errors: self.journal.count(TARGET_ERROR),
      callback_ran: self.journal.count("callback ran") == 1,
      parent_told: self.journal.count("parent told") > 0,
      watcher_told: self.journal.count("watcher told") > 0,
      next_runs: self.journal.count("next answered") > 0,
      others_run: self.others_run(),
    }
  }

  /// Returns whether the other actors of the system still run.
  fn others_run(&self) -> bool {
    let answers = self.journal.count("watcher answered");
    self.watcher.tell(Ask, self.watcher.no_sender());
    Self::rest(&self.pool);
    self.journal.count("watcher answered") > answers && !self.system.is_terminated()
  }
}

impl Drop for EndingBehavior {
  /// The end of the test is not the end that it tests.
  fn drop(&mut self) {
    self.journal.disarm();
  }
}
