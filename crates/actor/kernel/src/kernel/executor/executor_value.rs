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
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The executor that owns one shard of actors and runs their messages.

use alloc::{
  boxed::Box,
  collections::{BTreeMap, BTreeSet, VecDeque},
  string::{String, ToString},
  vec::Vec,
};
use core::task::Waker;
use core::time::Duration;

use fraktor_actor_domain::{
  actor::{Address, SelectionAnchor, SystemTerminateDecision},
  dispatch::{
    mailbox::{ClosedSystemMessageRoute, SystemStashLevel},
    ActorExecutorPlacement, DefaultDispatcherPolicy,
  },
  executor::{CallingThreadLockDecision, PoolDrainDecision, PoolDrainInput},
  supervision::{
    RestartHistory, RetryLimit, StrategySelection, StrategySelectionInput, SupervisionDirective, SupervisionFailureKind,
  },
};
use fraktor_actor_port::{
  supervision::{FailureCatcher, RunOutcome},
  sync::LockFactory,
  Clock, DeadLetterTrampoline, DispatcherExecutorFactory, PanicPayload,
};
use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

use super::{
  boundary_gate::BoundaryGate,
  cell::{AllForOneChildren, CellActivity, CellFrame, CreationFailure, Registration, SupervisionSends, Watching},
  children::{ActorNode, ChildRecord, ChildrenHub, DeferredDrops, ReservedName, WaitReason},
  dispatcher_execution_context::{DispatcherExecutionContext, DISPATCHER_LOG_SOURCE},
  dispatcher_mailbox::{
    resolve_throughput_deadline, BuiltMailbox, ConfiguredDispatcher, DefaultExecutorFallback, DispatcherInstance,
    DispatcherLookup, MailboxPlan, PoolPlace,
  },
  dispatcher_task_executor::DispatcherTaskExecutor,
  executor_id::ExecutorId,
  function_ref::FunctionWatchOutcome,
  internal_task_executor::{DeferredCompletionGuard, InternalTaskExecutor},
  settle_attention::SettleAttention,
  timer_floor::TimerFloor,
  timing::{
    NotInfluenceRegistry, ReceiveTimeoutBooking, ReceiveTimeoutIndex, ReceiveTimeoutIndexed, ScatterGatherTimeout,
  },
};
use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::next_actor_id;
use crate::kernel::actor::actor_ref::next_actor_ref;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_ref::ActorRefKind;
use crate::kernel::actor::actor_ref::SystemRoute;
use crate::kernel::actor::actor_ref::UidSelector;
use crate::kernel::actor::actor_ref::WeakActorRef;
use crate::kernel::actor::actor_ref_provider::{
  ActorRefProvider, BubbleWalker, Guardian as GuardianActor, StopChild, SystemGuardian as SystemGuardianActor,
  SystemProvider,
};
use crate::kernel::actor::actor_selection::ActorSelection;
use crate::kernel::actor::actor_selection::ActorSelectionMessage;
#[cfg(feature = "blocking-api")]
use crate::kernel::actor::actor_system::blocking::WaitDrivers;
use crate::kernel::actor::actor_system::configuration::DebugSettings;
use crate::kernel::actor::actor_system::configuration::FatalErrorSettings;
use crate::kernel::actor::actor_system::configuration::ShutdownHooksSettings;
use crate::kernel::actor::actor_system::configuration::UnstartedPushTimeout;
use crate::kernel::actor::actor_system::configuration::SYSTEM_LOG_CLASS;
use crate::kernel::actor::actor_system::coordinated_shutdown::settings::CoordinatedShutdownSettings;
use crate::kernel::actor::actor_system::termination::{TerminationFailure, TerminationFuture};
use crate::kernel::actor::actor_system::RejectedExecutionError;
use crate::kernel::actor::actor_system::SystemParts;
use crate::kernel::actor::actor_system::SystemPlatform;
use crate::kernel::actor::address::ActorPathExtractor;
use crate::kernel::actor::address::RelativeActorPath;
use crate::kernel::actor::dead_letter::DeadLettersShared;
use crate::kernel::actor::death_watch::WatchNotice;
use crate::kernel::actor::deploy::Deployer;
use crate::kernel::actor::dispatch_settings::CapacityLimit;
use crate::kernel::actor::dispatch_settings::DispatchSettings;
use crate::kernel::actor::error::ActorInitializationError;
use crate::kernel::actor::error::ActorKilledError;
use crate::kernel::actor::error::ActorSpawnError;
use crate::kernel::actor::error::WatchMessageMismatchError;
use crate::kernel::actor::logging::empty_mdc;
use crate::kernel::actor::logging::filter::LoggingFilter;
use crate::kernel::actor::logging::Error;
use crate::kernel::actor::logging::EventSink;
use crate::kernel::actor::logging::LogClass;
use crate::kernel::actor::logging::LogLevel;
use crate::kernel::actor::logging::Warning;
use crate::kernel::actor::receive_timeout::ReceiveTimeoutState;
use crate::kernel::actor::scheduler::Cancellable;
use crate::kernel::actor::scheduler::Scheduler;
use crate::kernel::actor::scheduler::SchedulerLogEvent;
use crate::kernel::actor::scheduler::SystemScheduler;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::actor::scheduler::WeakScheduler;
use crate::kernel::actor::supervision::run_actor_hook;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::supervision::ActorHookFailure;
use crate::kernel::actor::supervision::ActorKind;
use crate::kernel::actor::supervision::CauseLink;
use crate::kernel::actor::supervision::DeathPactError;
use crate::kernel::actor::supervision::Directive;
use crate::kernel::actor::supervision::ErrorCause;
use crate::kernel::actor::supervision::FailureCause;
use crate::kernel::actor::supervision::FailureDescriptions;
use crate::kernel::actor::supervision::FailureKind;
use crate::kernel::actor::supervision::HookOutcome;
use crate::kernel::actor::supervision::SupervisionContext;
use crate::kernel::actor::supervision::SupervisorStrategy;
use crate::kernel::actor::system_driver::DriverAttachError;
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::fsm::SyncSetStateReply;
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::ActorControl;
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::ActorHandle;
use crate::kernel::actor::timer::{TimerInterceptOutcome, TimerSchedulerImpl};
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::ActorIdentity;
use crate::kernel::actor::BehaviorStack;
use crate::kernel::actor::Identify;
use crate::kernel::actor::Props;
use crate::kernel::actor::SharedTrampoline;
use crate::kernel::actor::Terminated;
use crate::kernel::dispatch::calling_thread::CallingThreadRunner;
use crate::kernel::dispatch::calling_thread::CountedTask;
use crate::kernel::dispatch::calling_thread::ManualExecutor;
use crate::kernel::dispatch::calling_thread::ManualTask;
use crate::kernel::dispatch::calling_thread::WorkShare;
#[cfg(feature = "test-support")]
use crate::kernel::dispatch::mailbox::own_queue::Seat;
#[cfg(feature = "test-support")]
use crate::kernel::dispatch::mailbox::AcquireCell;
use crate::kernel::dispatch::mailbox::CloseDrain;
use crate::kernel::dispatch::mailbox::HandledRun;
use crate::kernel::dispatch::mailbox::Mailbox;
use crate::kernel::dispatch::mailbox::MailboxCell;
use crate::kernel::dispatch::mailbox::MailboxRun;
use crate::kernel::dispatch::mailbox::Next;
use crate::kernel::dispatch::mailbox::ReservationTracker;
use crate::kernel::dispatch::mailbox::RunOutcome as MailboxOutcome;
use crate::kernel::dispatch::mailbox::{Refusal, Refused, RefusedRoute};
use crate::kernel::dispatch::message_queue::LoggerQueue;
use crate::kernel::dispatch::pool::{ExecutorLink, LazyDispatcherExecutor, SecondRefusal};
use crate::kernel::dispatch::CauseOrigin;
#[cfg(feature = "test-support")]
use crate::kernel::dispatch::DispatcherKind;
use crate::kernel::dispatch::Dispatchers;
use crate::kernel::dispatch::Failure;
use crate::kernel::dispatch::InitializationWrapper;
use crate::kernel::dispatch::RestartCause;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::dispatch::Throughput;
use crate::kernel::dispatch::ThroughputDeadline;
use crate::kernel::dispatch::DEFAULT_DISPATCHER_ID;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::event::AddressTerminatedTopic;
use crate::kernel::event::EventStream;
use crate::kernel::executor::ActorTree;
use crate::kernel::executor::ArrivalNotice;
use crate::kernel::executor::DeferredReply;
use crate::kernel::executor::FailedMessage;
use crate::kernel::executor::Leftover;
use crate::kernel::executor::ScatterGatherTimeoutKey;
use crate::kernel::executor::TerminatedNotice;
use crate::kernel::executor::WatchKey;
use crate::kernel::executor::{ActorCell, CellLocalState};
use crate::kernel::executor::{FunctionBoundary, ShardBoundary};
use crate::kernel::message::AutoReceivedKind;
use crate::kernel::message::Envelope;
use crate::kernel::message::Message;
use crate::kernel::message::MessageKind;
use crate::kernel::runtime_setup::ManualRuntimeRequired;
use crate::kernel::serialization::{verification::SerializationCheck, SerializationSettings};
use crate::kernel::sync::Arc;
use crate::kernel::sync::LockCell;
use crate::kernel::sync::SpinLockFactory;
use crate::kernel::sync::Weak;
use crate::kernel::user_value::UserValue;

#[cfg(test)]
#[path = "executor_value_test.rs"]
mod tests;

use crate::kernel::actor::actor_system::WeakActorSystem;
use crate::kernel::actor::actor_system::{ExtensionRegistry, SystemUid};
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::GuardianSupervisorStrategy;
use crate::kernel::dispatch::DispatcherPrerequisites;
use crate::kernel::execution_host;
use crate::kernel::execution_host::catch_unwind;
use crate::kernel::execution_host::DropBoth;
use alloc::format;
use alloc::vec;
use core::any;
use core::any::Any;
use core::any::TypeId;
use core::cell::Cell;
use core::mem;
use core::mem::ManuallyDrop;
use core::ops::{ControlFlow, Deref};
use core::slice;

/// The cause name Pekko reports when `Kill` ends an actor.
const ACTOR_KILLED_CAUSE: &str = "ActorKilledException";

/// The cause name Pekko reports when an actor leaves `Terminated` unhandled.
const DEATH_PACT_CAUSE: &str = "DeathPactException";

/// The cause name Pekko reports when an actor fails during `preStart`.
const ACTOR_INITIALIZATION_CAUSE: &str = InitializationWrapper::CAUSE_NAME;

/// The cause a pool routee's refused configuration raises.
pub(super) const CONFIGURATION_CAUSE: &str = "ConfigurationException";

/// The cause name Pekko reports when `pre_restart` throws.
const PRE_RESTART_CAUSE: &str = "PreRestartException";

/// The cause name Pekko reports when a restart itself fails.
const POST_RESTART_CAUSE: &str = "PostRestartException";

/// The cause name Pekko reports when one of its own `assert`s fails in an
/// actor's run.
const ASSERTION_ERROR_CAUSE: &str = "AssertionError";

/// The message a `Kill` carries into the failure of the instance it ends.
const ACTOR_KILLED_MESSAGE: &str = "Kill";

/// The log class the ported tests pass for an event an actor raises.
pub(crate) const ACTOR_LOG_CLASS: i32 = LogClass::ACTOR.value();

/// The cause Pekko throws when a defunct guardian is asked for a child.
///
/// Mirrors the `IllegalStateException` of `Children.attachChild`.
pub(crate) const TERMINATED_MESSAGE: &str = "cannot create children while terminating or terminated";

/// The message Pekko attaches to the logged failure of the child-terminated
/// hook. The cause of that log is what the hook threw
/// (`dungeon/FaultHandling.scala:335-339`).
const HANDLE_CHILD_TERMINATED_FAILED_MESSAGE: &str = "handleChildTerminated failed";

/// The throughput of the dispatcher a test drives by hand, as Pekko's default
/// (`reference.conf:622`).
pub(super) const MANUAL_THROUGHPUT: u32 = 5;
/// The throughput of the default dispatcher when a `BootstrapSetup` gives
/// its execution context, as `pekko.actor.default-dispatcher.throughput`
/// (`reference.conf`).
pub(super) const DEFAULT_THROUGHPUT: u32 = 5;
/// The longest one sleep for an arrival lasts in a system whose callers wait
/// for the permit (#256).
const SHARED_ARRIVAL_SLICE: Duration = Duration::from_millis(10);

/// The key the executor finds an actor's entry by: the identifier and the
/// generation of its handle.
pub(crate) type ActorKey = (u64, u32);

/// What a decision for one failure is made from: the strategies that may
/// decide for it and the two facts that say which strategy's decider may
/// speak for it.
struct DecisionInputs {
  /// The strategy the deciding parent applies to its children, when it
  /// keeps a table.
  governing: Option<SupervisorStrategy>,
  /// The strategy the failed child was started under, or `None` when it
  /// inherits the deciding parent's.
  spawn_strategy: Option<SupervisorStrategy>,
  /// Whether the failed child's recorded failure answers for one of its
  /// own children (its decider panicked on a child's `Failed`).
  escalation: bool,
  /// Whether the deciding parent itself stands under a parent.
  parent_not_top: bool,
}

/// Says where an all-for-one reach that a decision carries came from:
/// nowhere, the strategy the deciding parent applies to its children,
/// or the strategy the failed child was started under.
#[derive(Clone, Copy, PartialEq, Eq)]
enum AllForOne {
  /// The chosen strategy is not all-for-one.
  None,
  /// The all-for-one strategy is the deciding parent's own strategy.
  Governing,
  /// The all-for-one strategy is the one the child was started under.
  Spawned,
}

/// The outcome of choosing a directive for one failure.
enum Decision {
  /// Apply this directive, which the strategy it names chose; the optional
  /// failure cause is recorded on the supervising cell when a stateless
  /// decider captured a watched child's failure, and the last field says where
  /// the strategy's all-for-one reach came from, when it has one.
  Apply(Directive, Option<FailureCause>, SupervisorStrategy, AllForOne),
  /// The chosen decider panicked, with the panic's message, the name of the
  /// type of the value it threw, and the value itself: the deciding actor
  /// fails with it.
  DeciderPanicked { message: Option<String>, cause_type: &'static str, payload: FailurePayload },
}

/// The value a failure raised, as [`RunOutcome`] reports it.
pub(super) type FailurePayload = Option<Box<dyn Any + Send>>;

/// The failure a child-terminated hook raised: the name of its cause, the
/// name of the type of the value it threw, its message, and the value itself.
type HookFailure = (&'static str, &'static str, Option<String>, FailurePayload);

/// The panic a decider raised: its message, the name of the type of the value
/// it threw, and the value itself.
type DeciderFailure = (Option<String>, &'static str, FailurePayload);

/// The directives [`SharedTables::apply_directive`] applies.
///
/// [`Directive::Escalate`] never reaches the function: its caller escalates the
/// failure instead of applying a local action. Keeping the three local
/// directives in their own enum makes that split a type, so the match inside
/// `apply_directive` stays exhaustive without an unreachable arm.
#[derive(Clone, Copy, PartialEq, Eq)]
enum LocalDirective {
  /// Resume message processing for the failed child without recreating it.
  Resume,
  /// Re-create the child from its recipe and run its `post_restart`.
  Restart,
  /// Stop the child and tell its watchers.
  Stop,
}

impl LocalDirective {
  /// Converts this local directive into its pure domain representation.
  const fn to_domain(self) -> SupervisionDirective {
    match self {
      | Self::Resume => SupervisionDirective::Resume,
      | Self::Restart => SupervisionDirective::Restart,
      | Self::Stop => SupervisionDirective::Stop,
    }
  }
}

/// The function of one callback that the executor runs with the handle of a
/// stopped actor.
type TerminationFunction = Box<dyn Fn(&ActorRef) + Send>;

/// One callback that the executor runs with the handle of a stopped actor.
///
/// The slot is empty while the callback runs: the driver lends the function
/// out and calls it outside every lock, so a callback that stops another
/// reference on the same call stack queues that notice instead of waiting
/// for its own slot.
type TerminationCallback = Arc<LockCell<Option<TerminationFunction>>>;

/// One callback that the executor runs once when the system terminates.
type SystemTerminationCallback = Box<dyn FnOnce() + Send + 'static>;

/// The system termination callbacks that still accept registrations.
///
/// `Some(list)` accepts registrations; `None` is closed, either because the
/// system has terminated or because the callbacks have started. The only
/// transition is `Some -> None`, so a callback is taken out at most once.
struct SystemTerminationCallbacks {
  pending: Option<DropOneByOne<Vec<SystemTerminationCallback>>>,
}

impl SystemTerminationCallbacks {
  fn new() -> Self {
    Self { pending: Some(DropOneByOne::default()) }
  }

  /// Takes `callback` while the list accepts registrations. A closed list
  /// hands the callback back with the refusal, so the caller drops it
  /// outside the lock that guards this list.
  fn register(
    &mut self,
    callback: SystemTerminationCallback,
  ) -> Result<(), (RejectedExecutionError, SystemTerminationCallback)> {
    match &mut self.pending {
      | Some(callbacks) => {
        callbacks.push(callback);
        Ok(())
      },
      | None => Err((RejectedExecutionError::actor_system_already_terminated(), callback)),
    }
  }

  fn close_and_take(&mut self) -> Option<DropOneByOne<Vec<SystemTerminationCallback>>> {
    self.pending.take()
  }
}

/// Releases a mailbox's per-actor `CallingThreadDispatcher` lock (`ctdLock`)
/// when the calling-thread run returns or unwinds (#1224, #2224).
struct CtdLockGuard<'a> {
  mailbox: &'a Mailbox<ActorCell>,
  /// The context to release for, or `None` when there is nothing to release:
  /// the actor has no `ctdLock`, or an outer frame of this thread holds it.
  context: Option<usize>,
}

impl Drop for CtdLockGuard<'_> {
  fn drop(&mut self) {
    if let Some(context) = self.context {
      self.mailbox.ctd_lock.release(context);
    }
  }
}

/// The cell of an actor in a direct call. It goes back to its mailbox at the end,
/// also when the call unwinds, as a run of the mailbox gives it back. A cell that
/// is lost would leave an actor that a forced end cuts off without its end (#3870).
#[cfg(feature = "test-support")]
struct TakenCell<'a> {
  mailbox: &'a Mailbox<ActorCell>,
  cell: ManuallyDrop<Box<Seat<ActorCell>>>,
}

#[cfg(feature = "test-support")]
impl<'a> TakenCell<'a> {
  fn take(mailbox: &'a Mailbox<ActorCell>) -> Option<Self> {
    match mailbox.acquire_cell_for_run() {
      | AcquireCell::Acquired(cell) => Some(Self { mailbox, cell: ManuallyDrop::new(cell) }),
      | AcquireCell::Closed | AcquireCell::Occupied => None,
    }
  }
}

#[cfg(feature = "test-support")]
impl Drop for TakenCell<'_> {
  fn drop(&mut self) {
    // SAFETY: `drop` runs once and `self.cell` is never accessed after this take.
    let cell = unsafe { ManuallyDrop::take(&mut self.cell) };
    self.mailbox.put_back_cell(cell);
  }
}

/// The expiry of a router deadline that has a task on the scheduler, and that
/// task once it is booked.
pub(super) type ScheduledRouterDeadline = (Option<ScatterGatherTimeout>, Option<Arc<dyn Cancellable>>);

/// Mutable system-wide tables guarded by [`SharedTables`]'s rank-2 lock.
///
/// Methods on `ExecutorState` never touch [`ActorTree`], [`Mailbox`],
/// [`ActorRef`] sending, event publication, or user callbacks, so holding the
/// lock across those operations is prevented by construction.
#[cfg(feature = "test-support")]
struct SyncFrameEntry {
  id: u64,
  target: ActorKey,
  stopped: bool,
}

pub(super) struct ExecutorState {
  pub(super) event_stream: Option<EventStream>,
  /// Started children of an aborted unstarted router head (or leftover
  /// children cleared on parent termination) that were asked to stop after
  /// leaving their parent; pruned as each finishes and drained on `force_release`.
  orphaned_stopping: BTreeMap<ActorKey, WeakActorRef>,
  termination_callbacks: DropOneByOne<Vec<TerminationCallback>>,
  termination_callback_queue: VecDeque<(ActorRef, DropOneByOne<Vec<TerminationCallback>>)>,
  driving_termination_callbacks: bool,
  callbacks_context: Option<usize>,
  /// Nesting depth of active deferred system termination completion frames per
  /// execution context, so callbacks calling `terminate_and_run` never wait
  /// for their own completion.
  deferred_completion_contexts: BTreeMap<usize, usize>,
  system_termination_callbacks: SystemTerminationCallbacks,
  /// Keeps the runtime and `CoordinatedShutdown` alive when `ActorSystem::drop`
  /// hands termination over to background threads or an attached `SystemDriver`.
  self_keep_alive: Option<(Arc<Executor>, Arc<dyn ExtensionRegistry>)>,
  /// Set once termination completion or forced release drops `self_keep_alive`
  /// so a concurrent `keep_alive_until_terminated` cannot store a new handle.
  keep_alive_closed: bool,
  /// Whether a `SystemDriver` is currently attached.
  driver_attached: bool,
  /// Whether `self_keep_alive` is currently owned by the attached `SystemDriver`.
  driver_owns_keep_alive: bool,
  /// Waker registered by `SystemDriver::poll_end` for forced-release notifications
  /// when `when_terminated` intentionally stays open (such as after a `/` failure).
  driver_end_waker: Option<Waker>,
  /// Active turns that a caller takes (`enter_caller_turn`), excluding concurrent
  /// driver attachment.
  manual_drive_depth: usize,
  boundary_close_attempted: bool,
  scheduler_stopped: bool,
  abandoned: bool,
  /// The listener that dead letters are logged by. `/system` owns the actor, so
  /// nothing here keeps it once `/system` has let it go.
  pub(super) dead_letter_listener: Option<WeakActorRef>,
  /// How many dead letter listeners this system has started.
  pub(super) dead_letter_listeners: usize,
  /// Whether the end of the system stops the listener before `/user`, which it
  /// does unless dead letters are logged during shutdown (`ActorSystem.scala:1146`).
  pub(super) dead_letter_listener_stops_first: bool,
  pub(super) dispatch_settings: DispatchSettings,
  pub(super) scheduler_tick_duration: Duration,
  /// The warning Pekko's scheduler logs when it raised the tick, held until
  /// the event stream is installed.
  pub(super) tick_duration_warning: Option<String>,
  pub(super) dispatchers: Dispatchers,
  /// What has been made of each configured dispatcher.
  pub(super) dispatcher_instances: BTreeMap<String, DispatcherInstance>,
  /// How to make the executor of each actor of a pinned dispatcher (#256).
  pub(super) pinned_factories: DropOneByOne<BTreeMap<String, Arc<dyn DispatcherExecutorFactory>>>,
  /// How to make a fallback executor for a configured dispatcher that has no
  /// explicit executor registration, matching `defaultDispatcherConfig` (#1753).
  pub(super) default_executor_factory: Option<DefaultExecutorFallback>,
  /// The factories that the platform has for the built-in dispatchers other than
  /// the default one, by their ids. The system asks for them as it starts.
  pub(super) builtin_factories: DropOneByOne<BTreeMap<String, Arc<dyn DispatcherExecutorFactory>>>,
  pub(super) self_shared: Weak<SharedTables>,
  pub(super) receive_timeouts: BTreeMap<ActorKey, (ReceiveTimeoutState, WeakActorRef, bool)>,
  pub(super) receive_timeout_index: ReceiveTimeoutIndex,
  pub(super) receive_timeout_indexed: ReceiveTimeoutIndexed,
  pub(super) receive_timeout_booking: ReceiveTimeoutBooking,
  pub(super) receive_timeout_tasks: BTreeMap<ActorKey, (u64, Option<Arc<dyn Cancellable>>)>,
  /// The router deadlines, each of which has a task of its own on the scheduler.
  /// Whoever takes one out of here ends it.
  pub(super) scheduled_router_deadlines: BTreeMap<ScatterGatherTimeoutKey, ScheduledRouterDeadline>,
  /// Lowered by every timer put in `receive_timeout_index`.
  pub(super) timer_floor: Arc<TimerFloor>,
  /// The keys of the router deadlines the system's termination discarded,
  /// which never run. Cancelling one still
  /// succeeds, so that a reply or a stop can end its reply address, as Pekko's
  /// scheduler drops an ask's timeout at close and leaves its
  /// `PromiseActorRef` pending (`LightArrayRevolverScheduler.scala` L188-210).
  pub(super) discarded_scatter_gather_timeouts: BTreeSet<ScatterGatherTimeoutKey>,
  pub(super) timer_seq: u64,
  #[cfg(feature = "test-support")]
  sync_frame_seq: u64,
  #[cfg(feature = "test-support")]
  sync_frames: Vec<SyncFrameEntry>,
  /// Identifiers drawn ahead for the next actor created at a path, as a
  /// creation on another thread draws its identifier before it reserves
  /// the path (#1952).
  #[cfg(feature = "test-support")]
  pub(super) ids_drawn_ahead: Vec<(ActorPath, u64)>,
}

impl ExecutorState {
  /// Returns the slot of the executor of the dispatcher `id` among the pools,
  /// when it has one, and the throughput of its runs.
  pub(super) fn place_of(&self, id: &str) -> Option<(usize, Throughput)> {
    self.dispatcher_instances.get(id).and_then(|instance| instance.place)
  }

  /// Returns the calling-thread dispatcher `id`, when it has no executor.
  pub(super) fn calling_thread_dispatcher(&self, id: &str) -> Option<Arc<LazyDispatcherExecutor>> {
    self.dispatcher_instances.get(id).and_then(|instance| instance.calling_thread.clone())
  }

  fn is_in_deferred_or_callbacks(&self, context: Option<usize>) -> bool {
    self.deferred_completion_contexts.contains_key(&context.unwrap_or(0))
      || (self.driving_termination_callbacks && self.callbacks_context == context)
  }

  /// Returns the earliest deadline among the receive timeouts.
  fn next_timer(&self) -> Option<Duration> {
    self.receive_timeout_index.keys().next().map(|&(deadline, _)| deadline)
  }

  /// Returns the next timer, setting the floor of the deadlines to its
  /// deadline in the same section.
  fn next_timer_to_floor(&mut self) -> Option<Duration> {
    let next = self.next_timer();
    self.timer_floor.set(next);
    next
  }
}

/// Thread-safe shared tables of one actor system, lent by shared reference to
/// [`ActorContext`] and [`MailboxCell`] so an actor run does not hold `&mut Executor`.
pub(crate) struct SharedTables {
  pub(super) id: ExecutorId,
  /// Creates the actors and resolves the paths. It runs code of the user, so it
  /// is called with no lock held.
  pub(super) provider: Arc<dyn ActorRefProvider>,
  /// The system's uid, drawn at startup (Pekko's `provider.systemUid`).
  system_uid: SystemUid,
  pub(super) boundary: Arc<dyn ShardBoundary>,
  pub(super) manual: Arc<ManualExecutor<ActorCell>>,
  pub(super) tree: Arc<ActorTree>,
  pub(super) arrivals: Option<Arc<ArrivalNotice>>,
  pub(super) root: ActorPath,
  pub(super) event_sink: Arc<LockCell<Option<Arc<dyn EventSink>>>>,
  /// The filter that the logs of the system ask (`ActorSystem.scala:987-994`), also
  /// after its loggers have stopped. It runs code of the user, so it is called with no
  /// lock held.
  pub(super) logging_filter: Arc<dyn LoggingFilter>,
  pub(super) control_messages: Arc<LockCell<BTreeSet<TypeId>>>,
  pub(super) dead_letters: Arc<ActorRef>,
  pub(super) dead_letters_shared: Arc<DeadLettersShared>,
  /// Where every mailbox of the system sends an envelope it turns away.
  pub(super) refused_route: Arc<RefusedRoute>,
  /// Where every mailbox of the system sends a system message it turns away.
  pub(super) refused_system_route: SystemRoute,
  pub(super) scheduler: Arc<SystemScheduler>,
  pub(super) default_task_executor: Arc<dyn TaskExecutor>,
  pub(super) dispatcher_task_executor: Arc<DispatcherTaskExecutor>,
  pub(super) dispatcher_execution_context: Arc<DispatcherExecutionContext>,
  pub(super) internal_task_executor: Arc<InternalTaskExecutor>,
  pub(super) not_influence_receive_timeout: Arc<NotInfluenceRegistry>,
  timer_floor: Arc<TimerFloor>,
  /// The installed monotonic clock and its generation, under a lock of its
  /// own so that reading the time takes no executor lock. It is replaced
  /// only inside the executor's lock, together with
  /// The fixed monotonic clock supplied via `ClockSetup`, or `None` to read
  /// the shard boundary's monotonic clock.
  clock: Option<Arc<dyn Clock>>,
  /// The failure catcher the system started with (wrapped in `DescribingCatcher`
  /// when created through `ActorSystem`). Shared with mailboxes, scheduler, and
  /// non-hook failure sites without locking (#2299).
  pub(super) catcher: Option<Arc<dyn FailureCatcher>>,
  /// The unwrapped inner failure catcher for actor hooks so the hot receive path
  /// skips the `DescribingCatcher` dynamic-dispatch wrapper on normal returns and
  /// describes payloads lazily on the cold panic path (#3420).
  raw_catcher: Option<Arc<dyn FailureCatcher>>,
  pub(super) routes_closed: Arc<AtomicBool>,
  /// Whether a caller sleeps until the end of the system has moved on, and
  /// whether somebody told the system to end, both readable without a lock.
  settle_attention: Arc<SettleAttention>,
  /// Whether the system ends without its coordinated shutdown. It is never reset.
  aborting: AtomicBool,
  /// Immutable deployments configured at system startup; read without locking.
  pub(super) deployer: Deployer,
  /// Cached mailbox plan for plain actors with default props, avoiding `inner`
  /// locks on the common spawn path.
  default_plan: Option<MailboxPlan>,
  /// Raised if a test overrides `DispatchSettings` after system startup.
  dispatch_settings_overridden: AtomicBool,
  /// Whether any per-actor termination callback has been registered.
  has_termination_callbacks: AtomicBool,
  /// Whether `inner.orphaned_stopping` currently holds any entries to prune.
  has_orphaned_stopping: AtomicBool,
  /// Whether `/user` was provided by the caller as `Props`.
  user_guardian_provided: bool,
  /// Strategy read by the built-in `/user` guardian actor (`set_guardian_strategy` updates both this and `user_children`).
  user_guardian_strategy: Arc<LockCell<SupervisorStrategy>>,
  /// Per-guardian children hubs and branch active-actor counters.
  pub(super) root_children: Arc<ChildrenHub>,
  pub(super) user_children: Arc<ChildrenHub>,
  pub(super) system_children: Arc<ChildrenHub>,
  #[cfg(feature = "test-support")]
  active_sync_frames: AtomicUsize,
  #[cfg(feature = "test-support")]
  pub(super) has_ids_drawn_ahead: AtomicBool,
  /// Set if the default dispatcher executor rejected the termination callbacks
  /// task twice (`Dispatcher.scala:103-118`, design §4.4).
  callbacks_rejected: AtomicBool,
  /// Set once forced release or completion closes the system without completing
  /// `when_terminated`, so an attached `SystemDriver` observes `DriveEnd::Released`.
  released_without_completion: AtomicBool,
  fatal_error_settings: FatalErrorSettings,
  platform: SystemPlatform,
  coordinated_shutdown_settings: Option<CoordinatedShutdownSettings>,
  jvm_shutdown_hooks: bool,
  /// The `pekko.actor.debug` settings.
  pub(super) debug: DebugSettings,
  /// `pekko.actor.unstarted-push-timeout`.
  pub(super) unstarted_push_timeout: Duration,
  /// The check of `pekko.actor.serialize-messages`, when that is on.
  pub(super) serialization_check: Option<SerializationCheck>,
  pub(super) failure_descriptions: FailureDescriptions,
  /// The `Terminated` notices already queued for a local watcher, counted so
  /// the system termination can deliver them before the next branch stops.
  queued_notices: AtomicUsize,
  /// The parent of `/`, which decides whether the termination completes.
  pub(super) bubble_walker: Arc<BubbleWalker>,
  /// The reference of the bubble walker, to which `/` reports its failure and
  /// its end.
  pub(super) root_guardian_parent: ActorRef,
  pub(super) root_guardian: ActorRef,
  /// The `/user` handle: the built-in guardian's handle, or the cell of a
  /// provided guardian installed while the executor is built.
  user_guardian: ActorRef,
  pub(super) system_guardian: ActorRef,
  /// The weak handle of the system's executor, wired when the system builds its
  /// `Executor`.
  pub(super) self_handle: Weak<Executor>,
  extensions: Option<Weak<dyn ExtensionRegistry>>,
  termination: TerminationFuture,
  pub(super) reservations: Arc<ReservationTracker>,
  /// Makes the locks of the system's mailboxes and queues, as the setup's
  /// `DispatcherPrerequisites` names them.
  pub(crate) locks: Arc<dyn LockFactory>,
  /// Who hears that a remote node is gone.
  pub(super) address_terminated_topic: AddressTerminatedTopic,
  initialized: AtomicBool,
  /// Claims the first failure of `/system` handled by `/` so reentrant
  /// `Failed(/system)` notices during provider logging do not re-publish
  /// (`ActorRefProvider.scala:525-529`).
  system_guardian_failure_claimed: AtomicBool,
  pub(super) inner: LockCell<ExecutorState>,
}

/// The driver handle of one actor system's executor, owning the shared tables.
pub(crate) struct Executor {
  shared: Arc<SharedTables>,
}

impl Deref for Executor {
  type Target = SharedTables;

  fn deref(&self) -> &Self::Target {
    &self.shared
  }
}

/// Answers a `Watch` addressed to a target whose owning `SharedTables` has
/// already been dropped.
fn fallback_closed_system_message(message: SystemMessage) {
  if let SystemMessage::Watch { watchee, watcher } = message {
    if !watchee.is_dead_letters() && !watcher.is_dead_letters() {
      let existence_confirmed = watchee.is_function_ref();
      drop(watcher.send_system_message(SystemMessage::DeathWatchNotification {
        actor: watchee,
        existence_confirmed,
        address_terminated: false,
      }));
    }
  }
}

impl Executor {
  /// Returns the live executor handle of this reference's owning system.
  pub(crate) fn actor_owner(reference: &ActorRef) -> Option<Arc<Self>> {
    reference.system_tables()?.self_handle.upgrade()
  }

  #[allow(clippy::too_many_arguments)]
  pub(crate) fn new_for_system(
    provider: SystemProvider,
    boundary: Arc<dyn ShardBoundary>,
    parts: SystemParts,
    failure_catcher: Option<Arc<dyn FailureCatcher>>,
    fatal_error_settings: FatalErrorSettings,
    setup: &ActorSystemSetup,
    guardian: Option<Props>,
    self_handle: Weak<Executor>,
    extensions: Option<Weak<dyn ExtensionRegistry>>,
  ) -> Self {
    let root = provider.root_path().clone();
    let user_guardian_provided = guardian.is_some();
    let SystemParts { platform, locks, logging_filter, scheduler, failure_catcher: described_catcher, .. } = parts;
    let described_catcher = described_catcher.or_else(|| failure_catcher.clone());
    let raw_catcher = failure_catcher;
    let owner: Arc<spin::Once<Weak<SharedTables>>> = Arc::new(spin::Once::new());
    let dead_letters_shared = Arc::new(DeadLettersShared::new(owner.clone()));
    dead_letters_shared
      .set_dead_letter_trampoline(Arc::from(Box::new(SharedTrampoline::new()) as Box<dyn DeadLetterTrampoline>));
    let dead_letters = Arc::new(SharedTables::create_dead_letters(&root, dead_letters_shared.clone(), owner.clone()));
    let routes_closed = Arc::new(AtomicBool::new(false));
    let settle_attention = Arc::new(SettleAttention::new());
    let termination = TerminationFuture::new();
    let root_children = Arc::new(ChildrenHub::new(&*locks));
    let user_children = Arc::new(ChildrenHub::with_strategy(&*locks, SupervisorStrategy::default_strategy()));
    let system_children = Arc::new(ChildrenHub::with_strategy(&*locks, SupervisorStrategy::default_strategy()));
    let placeholder = |path: ActorPath| next_actor_ref(path, Arc::new(FunctionBoundary::ignoring()));
    let placeholder_root = placeholder(root.clone()).with_kind(ActorRefKind::RootGuardian);
    let placeholder_user = placeholder(root.with_child("user")).with_kind(ActorRefKind::Child);
    let placeholder_system = placeholder(root.with_child("system")).with_kind(ActorRefKind::Child);
    let signal = boundary.wake_signal();
    let manual = ManualExecutor::new(Arc::as_ptr(&owner) as usize, signal.clone(), &*locks);
    let manual = manual.with_owner(Arc::clone(&owner));
    let manual = manual.with_dead_letters(Arc::downgrade(&dead_letters));
    let reservations = Arc::new(ReservationTracker::new(&*locks, Arc::clone(&settle_attention)));
    let manual = manual.with_reservations(Arc::clone(&reservations));
    #[cfg(feature = "blocking-api")]
    let manual = manual.with_wait_drivers(Arc::clone(termination.wait_drivers()));
    let manual = Arc::new(manual);
    let arrivals = signal.map(|signal| Arc::new(ArrivalNotice::new(signal)));
    let event_sink = Arc::new(LockCell::new(locks.new_lock(), "SharedTables::event_sink", None));
    let default_pool_name = format!("{}-{DEFAULT_DISPATCHER_ID}", root.root().address().system());
    let dispatcher_execution_context = Arc::new(DispatcherExecutionContext::new(
      default_pool_name,
      Arc::clone(&event_sink),
      boundary.default_dispatcher_executor_factory(),
      scheduler.downgrade(),
      Arc::clone(&locks),
    ));
    let dispatcher_task_executor =
      Arc::new(DispatcherTaskExecutor::new(Arc::clone(&dispatcher_execution_context), Arc::clone(&event_sink)));
    let default_task_executor: Arc<dyn TaskExecutor> =
      Arc::from(Box::new(Arc::clone(&dispatcher_task_executor)) as Box<dyn TaskExecutor>);
    let internal_task_executor = InternalTaskExecutor::new(
      Arc::clone(&boundary),
      Arc::downgrade(&manual),
      Arc::downgrade(&dispatcher_task_executor),
      Arc::clone(&reservations),
      &*locks,
    );
    let timer_floor = Arc::new(TimerFloor::new());
    let initial_user_strategy =
      setup.get::<GuardianSupervisorStrategy>().map_or_else(SupervisorStrategy::default_strategy, |s| s.create());
    let user_guardian_strategy =
      Arc::new(LockCell::new(locks.new_lock(), "SharedTables::user_guardian_strategy", initial_user_strategy));
    let state = ExecutorState {
      event_stream: None,
      orphaned_stopping: BTreeMap::new(),
      termination_callbacks: DropOneByOne::default(),
      termination_callback_queue: VecDeque::new(),
      driving_termination_callbacks: false,
      callbacks_context: None,
      deferred_completion_contexts: BTreeMap::new(),
      system_termination_callbacks: SystemTerminationCallbacks::new(),
      self_keep_alive: None,
      keep_alive_closed: false,
      driver_attached: false,
      driver_owns_keep_alive: false,
      driver_end_waker: None,
      manual_drive_depth: 0,
      boundary_close_attempted: false,
      scheduler_stopped: false,
      abandoned: false,
      dead_letter_listener: None,
      dead_letter_listeners: 0,
      dead_letter_listener_stops_first: true,
      dispatch_settings: DispatchSettings::default(),
      scheduler_tick_duration: scheduler.tick_duration(),
      tick_duration_warning: scheduler.tick_duration_warning().map(String::from),
      dispatchers: Dispatchers::with_defaults(),
      dispatcher_instances: BTreeMap::new(),
      pinned_factories: DropOneByOne::default(),
      default_executor_factory: None,
      builtin_factories: DropOneByOne::default(),
      self_shared: Weak::new(),
      receive_timeouts: BTreeMap::new(),
      receive_timeout_index: BTreeMap::new(),
      receive_timeout_indexed: BTreeMap::new(),
      receive_timeout_booking: ReceiveTimeoutBooking::default(),
      receive_timeout_tasks: BTreeMap::new(),
      scheduled_router_deadlines: BTreeMap::new(),
      timer_floor: Arc::clone(&timer_floor),
      discarded_scatter_gather_timeouts: BTreeSet::new(),
      timer_seq: 0,
      #[cfg(feature = "test-support")]
      sync_frame_seq: 0,
      #[cfg(feature = "test-support")]
      sync_frames: Vec::new(),
      #[cfg(feature = "test-support")]
      ids_drawn_ahead: Vec::new(),
    };
    let tree = Arc::new(ActorTree::new(&*locks));
    let runner = self_handle.clone();
    manual
      .install_calling_thread(CallingThreadRunner::new(move |run| SharedTables::run_on_calling_thread(&runner, run)));
    let waits = setup.get::<DispatcherPrerequisites>().is_some();
    let coordinated_shutdown_settings = setup.get::<CoordinatedShutdownSettings>().cloned();
    let jvm_shutdown_hooks = setup.get::<ShutdownHooksSettings>().copied().unwrap_or_default().jvm_shutdown_hooks();
    let deployer = setup.get::<Deployer>().cloned().unwrap_or_default();
    let shared = Arc::new_cyclic(|weak_shared| {
      owner.call_once(|| weak_shared.clone());
      let provider = provider.init(weak_shared.clone());
      if let Some(unwrapper) = provider.dead_letter_unwrapper() {
        dead_letters_shared.set_unwrapper(unwrapper);
      }
      let log_owner = weak_shared.clone();
      if let Some(wheel) = scheduler.wheel() {
        wheel.set_timer_task_log(Arc::from(Box::new(move |event| match log_owner.upgrade() {
          | Some(shared) => shared.publish_scheduler_event(event),
          | None => drop(DropOneByOne(Some(event))),
        }) as Box<dyn Fn(SchedulerLogEvent) + Send + Sync>));
      }
      let mut state = state;
      state.self_shared = weak_shared.clone();
      let bubble_walker = Arc::new(BubbleWalker::new(&root, weak_shared.clone(), &*locks));
      let mut shared = SharedTables {
        id: ExecutorId::next(),
        provider,
        system_uid: SystemUid::draw(),
        boundary,
        manual,
        tree,
        arrivals,
        root,
        event_sink,
        logging_filter,
        control_messages: Arc::new(LockCell::new(locks.new_lock(), "SharedTables::control_messages", BTreeSet::new())),
        refused_route: SharedTables::dead_letter_route(Arc::clone(&dead_letters_shared), dead_letters.as_ref().clone()),
        refused_system_route: SharedTables::closed_mailbox_route(weak_shared.clone()),
        dead_letters,
        dead_letters_shared,
        clock: scheduler.installed_clock().cloned(),
        scheduler,
        default_task_executor,
        dispatcher_task_executor,
        dispatcher_execution_context,
        internal_task_executor,
        not_influence_receive_timeout: Arc::new(NotInfluenceRegistry::new()),
        timer_floor,
        catcher: described_catcher,
        raw_catcher,
        routes_closed,
        settle_attention,
        aborting: AtomicBool::new(false),
        deployer,
        default_plan: None,
        dispatch_settings_overridden: AtomicBool::new(false),
        has_termination_callbacks: AtomicBool::new(false),
        has_orphaned_stopping: AtomicBool::new(false),
        user_guardian_provided,
        user_guardian_strategy,
        root_children,
        user_children,
        system_children,
        #[cfg(feature = "test-support")]
        active_sync_frames: AtomicUsize::new(0),
        #[cfg(feature = "test-support")]
        has_ids_drawn_ahead: AtomicBool::new(false),
        callbacks_rejected: AtomicBool::new(false),
        released_without_completion: AtomicBool::new(false),
        fatal_error_settings,
        platform,
        coordinated_shutdown_settings,
        jvm_shutdown_hooks,
        debug: setup.get::<DebugSettings>().copied().unwrap_or_else(DebugSettings::defaults),
        unstarted_push_timeout: setup.get::<UnstartedPushTimeout>().copied().unwrap_or_default().duration(),
        serialization_check: SerializationCheck::from_settings(setup.get::<SerializationSettings>()),
        failure_descriptions: setup.get::<FailureDescriptions>().cloned().unwrap_or_default(),
        queued_notices: AtomicUsize::new(0),
        root_guardian_parent: BubbleWalker::reference(&bubble_walker),
        bubble_walker,
        root_guardian: placeholder_root,
        user_guardian: placeholder_user,
        system_guardian: placeholder_system,
        self_handle,
        extensions,
        termination,
        reservations,
        inner: LockCell::new(locks.new_lock(), "SharedTables::inner", state),
        initialized: AtomicBool::new(false),
        system_guardian_failure_claimed: AtomicBool::new(false),
        address_terminated_topic: AddressTerminatedTopic::new(&*locks),
        locks,
      };
      if let Some(settings) = setup.get::<DispatchSettings>() {
        shared.set_dispatch_settings(settings.clone());
      }
      shared.apply_dispatch_setup(setup, waits);
      shared.default_plan = shared.inner.with(|s| {
        shared
          .verify_configuration_in(s, &Props::empty(), &shared.root)
          .ok()
          .and_then(|plan| plan.try_clone_without_team())
      });
      shared.dispatch_settings_overridden.store(false, Ordering::Release);
      shared.install_guardians(guardian);
      shared
    });
    Self { shared }
  }

  /// Marks this actor system executor as initialized after startup and library
  /// extension loading complete.
  pub(crate) fn mark_initialized(&self) {
    self.shared.initialized.store(true, Ordering::Release);
  }

  /// Returns whether actor system initialization has completed.
  pub(crate) fn is_initialized(&self) -> bool {
    self.shared.initialized.load(Ordering::Acquire)
  }

  /// Notes that the system has been told to end, as `terminate()` does first
  /// (`ActorSystem.scala:1121`).
  pub(crate) fn mark_told_to_end(&self) {
    self.shared.settle_attention.raise_end();
  }

  /// Notes that the system aborts, so that no later `terminate()` runs the coordinated shutdown
  /// (`ActorSystem.scala:1154`, `:1163`).
  ///
  /// Pekko reads the flag in two more places. A stopping actor does not wait for its children on other
  /// nodes (`dungeon/FaultHandling.scala:190-196`), but here no parent has such a child yet: see
  /// `ActorRefProvider::actor_of`. `isTerminating` (`ActorSystem.scala:1151`) also covers `terminating`,
  /// which an abort sets as well.
  pub(crate) fn mark_aborting(&self) {
    self.shared.aborting.store(true, Ordering::Release);
  }

  /// Returns whether the system has been told to end.
  pub(crate) fn is_told_to_end(&self) -> bool {
    self.shared.settle_attention.is_end_raised()
  }
}

impl SharedTables {
  pub(crate) fn extension_registry(&self) -> Option<Arc<dyn ExtensionRegistry>> {
    self.extensions.as_ref().and_then(Weak::upgrade)
  }

  pub(crate) fn platform(&self) -> &SystemPlatform {
    &self.platform
  }

  pub(crate) fn coordinated_shutdown_settings(&self) -> Option<&CoordinatedShutdownSettings> {
    self.coordinated_shutdown_settings.as_ref()
  }

  /// Returns whether `terminate()` runs the coordinated shutdown (`ActorSystem.scala:1122`).
  pub(crate) fn runs_coordinated_shutdown(&self) -> bool {
    let run_by_terminate = self
      .coordinated_shutdown_settings
      .as_ref()
      .is_none_or(CoordinatedShutdownSettings::run_by_actor_system_terminate);
    SystemTerminateDecision::runs_shutdown(run_by_terminate, self.aborting.load(Ordering::Acquire))
  }

  pub(crate) fn jvm_shutdown_hooks(&self) -> bool {
    self.jvm_shutdown_hooks
  }

  /// Returns the root guardian's handle.
  pub(crate) fn root_guardian(&self) -> &ActorRef {
    &self.root_guardian
  }

  /// Returns the `/user` handle.
  pub(crate) fn user_guardian(&self) -> &ActorRef {
    &self.user_guardian
  }

  /// Returns the `/user` handle while it is the built-in guardian, whose
  /// behavior the executor itself carries out.
  pub(super) fn builtin_user_guardian(&self) -> Option<&ActorRef> {
    (!self.has_provided_user_guardian()).then(|| self.user_guardian())
  }

  /// Returns the `/system` handle.
  pub(crate) fn system_guardian_handle(&self) -> ActorRef {
    self.system_guardian.clone()
  }

  /// Returns whether `/user` is a guardian the system was given rather than
  /// the built-in guardian.
  pub(crate) fn has_provided_user_guardian(&self) -> bool {
    self.user_guardian_provided
  }

  /// Returns a cloned weak handle to `SharedTables` from its weak self slot.
  pub(super) fn self_shared(&self) -> Weak<SharedTables> {
    self.inner.with(|s| s.self_shared.clone())
  }

  /// Returns the user guardian's supervisor strategy from its own hub.
  pub(super) fn guardian_strategy(&self) -> SupervisorStrategy {
    self.user_children.strategy().unwrap_or_else(SupervisorStrategy::default_strategy)
  }

  /// Returns whether `/user` is down or stopping.
  pub(super) fn is_user_guardian_down(&self) -> bool {
    self.is_terminated() || self.user_guardian.mailbox_is_closed() || self.is_terminating(&self.user_guardian)
  }

  /// Returns whether `/system` is down or stopping.
  pub(super) fn is_system_guardian_down(&self) -> bool {
    self.is_terminated() || self.system_guardian.mailbox_is_closed() || self.is_terminating(&self.system_guardian)
  }

  /// Returns the cached default mailbox plan when `props` uses default
  /// configuration and `DispatchSettings` has not been overridden post-startup.
  pub(super) fn cached_default_plan(&self, props: &Props) -> Option<MailboxPlan> {
    if self.dispatch_settings_overridden.load(Ordering::Acquire)
      || props.has_router()
      || props.dispatcher().is_some()
      || props.mailbox().is_some()
      || props.mailbox_requirement().is_some()
    {
      return None;
    }
    self.default_plan.as_ref()?.try_clone_without_team()
  }

  /// Returns whether `target` currently has an active per-actor node in this system.
  pub(super) fn has_entry(&self, target: &ActorRef) -> bool {
    self.is_local(target) && target.actor_node().is_some_and(|node| node.is_active())
  }

  /// Returns the mailbox of `target`, while the actor is active in this system.
  ///
  /// When `target` is a boundary-only local alias (without an inline mailbox
  /// endpoint), resolves the live actor by walking the per-parent `ChildrenHub`
  /// tree along `target.path()` and matching `target.key()`.
  pub(super) fn mailbox_of(&self, target: &ActorRef) -> Option<Arc<Mailbox<ActorCell>>> {
    if !self.is_local(target) {
      return None;
    }
    if let Some(mailbox) = target.mailbox_endpoint() {
      return target.actor_node().filter(|node| node.is_active()).map(|_| Arc::clone(mailbox));
    }
    self.resolve_local_mailbox_by_path(target)
  }

  /// Resolves an active local actor's mailbox by walking `target.path()` from
  /// the guardians and verifying `found.key() == target.key()`.
  fn resolve_local_mailbox_by_path(&self, target: &ActorRef) -> Option<Arc<Mailbox<ActorCell>>> {
    let elements = target.path().elements();
    let (first, rest) = elements.split_first()?;
    let mut current = match first.as_str() {
      | "user" => self.user_guardian().clone(),
      | "system" => self.system_guardian.clone(),
      | other => self.root_guardian.children_hub()?.installed_child(other)?,
    };
    for segment in rest {
      current = current.children_hub()?.installed_child(segment)?;
    }
    if current.key() != target.key() {
      return None;
    }
    current.actor_node().filter(|node| node.is_active()).and_then(|_| current.mailbox_endpoint().cloned())
  }

  /// Returns every visible child in the container of `parent`, by name, from
  /// its `init_child` until `parent` has handled its `ChildTerminated`
  /// (Pekko's `children`, which walks a `TreeMap` keyed by name).
  pub(crate) fn children_of(&self, parent: &ActorRef) -> Vec<ActorRef> {
    if !self.owns(parent) {
      return Vec::new();
    }
    parent.children()
  }

  /// Returns whether `child` is in the container of `parent`, by the identifier
  /// and the generation of its handle (Pekko's `getChildByRef`).
  fn is_child_in_table(&self, parent: &ActorRef, child: &ActorRef) -> bool {
    self.owns(parent) && parent.children_hub().is_some_and(|hub| hub.holds(child))
  }

  /// Returns whether `parent` is stopping: it has handled its `Terminate`
  /// (Pekko's `isTerminating`). It refuses every new child.
  pub(super) fn is_terminating(&self, parent: &ActorRef) -> bool {
    self.owns(parent) && parent.children_hub().is_some_and(|hub| hub.is_terminating())
  }

  /// Returns whether `target` waits for its children, for any reason.
  fn is_waiting(&self, target: &ActorRef) -> bool {
    self.owns(target) && target.children_hub().is_some_and(|hub| hub.is_waiting())
  }

  /// Sends `message` to the mailbox of `target`. A closed mailbox hands
  /// the message back, and it goes to dead letters through
  /// [`route_closed_system_message`](Self::route_closed_system_message);
  /// a target without a mailbox has nowhere to route it from and the
  /// message is dropped.
  pub(super) fn send_system(&self, target: &ActorRef, message: SystemMessage) {
    self.send_system_message(target, message);
  }

  /// Sends each of `sends` in order.
  fn send_all(&self, sends: SupervisionSends) {
    for (target, message) in sends.into_sends() {
      self.send_system(&target, message);
    }
  }

  /// Sends one system message to the actor or reference `target`.
  ///
  /// Any handle with a mailbox or boundary system route delivers directly to
  /// its own target (whether local or belonging to another system). Only an
  /// unrouted boundary that declines a non-DeathWatch system message falls
  /// back to this executor's non-cell table.
  pub(crate) fn send_system_message(&self, target: &ActorRef, message: SystemMessage) {
    if let Err(message) = target.send_system_message(message) {
      self.route_non_cell_system_message(target, message);
    }
  }

  /// Returns a system-message route targeting this executor's non-cell table.
  pub(super) fn non_cell_system_route(&self) -> SystemRoute {
    let weak_shared = self.self_shared();
    Arc::from(Box::new(move |message, recipient| {
      if let Some(shared) = weak_shared.upgrade() {
        shared.route_non_cell_system_message(&recipient, message);
      } else {
        fallback_closed_system_message(message);
      }
    }) as Box<dyn Fn(SystemMessage, ActorRef) + Send + Sync>)
  }

  /// Builds the route of a system message that a closed mailbox of `owner`
  /// turns away ([`route_closed_system_message`](Self::route_closed_system_message)).
  fn closed_mailbox_route(owner: Weak<SharedTables>) -> SystemRoute {
    Arc::from(Box::new(move |message, recipient| {
      if let Some(shared) = owner.upgrade() {
        shared.route_closed_system_message(message, recipient);
      } else {
        fallback_closed_system_message(message);
      }
    }) as Box<dyn Fn(SystemMessage, ActorRef) + Send + Sync>)
  }

  /// Routes a system message whose delivery met a closed mailbox.
  ///
  /// Mirrors the dead letter mailbox's `systemEnqueue`: a `Watch` answers
  /// the watcher with a `DeathWatchNotification` that reports the target as
  /// not existing, an `Unwatch` is silent, and every other kind follows the
  /// dead letter rules.
  pub(super) fn route_closed_system_message(&self, message: SystemMessage, recipient: ActorRef) {
    if let SystemMessage::Supervise { child, .. } = &message {
      self.abort_unstarted_child(child);
    }
    let watch_involves_dead_letters = match &message {
      | SystemMessage::Watch { watchee, watcher } => *watchee == *self.dead_letters || *watcher == *self.dead_letters,
      | _ => false,
    };
    let route = ClosedSystemMessageRoute::decide(message.closed_kind(), watch_involves_dead_letters);
    match (route, message) {
      | (
        ClosedSystemMessageRoute::ReplyDeathWatchNotification { existence_confirmed, address_terminated },
        SystemMessage::Watch { watchee, watcher },
      ) => {
        self.send_system_message(
          &watcher,
          SystemMessage::DeathWatchNotification { actor: watchee, existence_confirmed, address_terminated },
        );
      },
      | (ClosedSystemMessageRoute::Ignore, _) => {},
      // An actor whose start was refused keeps its `UnstartedCell` in Pekko, which only
      // queues what comes for it (`RepointableActorRef.scala:129-131, 292-303`). So the end of
      // a routee that a refused head has watched reaches nobody, whenever it comes (#3052).
      | (_, SystemMessage::DeathWatchNotification { .. }) if Self::is_start_refused(&recipient) => {},
      | (_, SystemMessage::DeathWatchNotification { actor, existence_confirmed, address_terminated }) => {
        // A notice for a watcher that has already stopped is published as
        // the `Terminated` itself, which the dead letter rules suppress: the
        // internal system message never surfaces as a dead letter's payload.
        let notice = Terminated::new(actor, existence_confirmed, address_terminated);
        self.route_undeliverable(Message::new(notice), recipient.clone(), recipient, Refusal::Closed);
      },
      | (_, other) => {
        let dead_letters = self.dead_letters.as_ref().clone();
        self.dead_letters_shared.route_system_undeliverable(other, recipient, &dead_letters);
      },
    }
  }

  /// Routes a system message that had been enqueued in a local mailbox before
  /// the mailbox closed.
  fn route_drained_system_message(&self, message: SystemMessage, recipient: ActorRef) {
    self.route_closed_system_message(message, recipient);
  }

  /// Routes a system message addressed to a target without a local mailbox.
  ///
  /// A `Watch` or `Unwatch` from outside asks `target` to watch someone else, or to
  /// stop it. One that names `target` on both sides changes no table
  /// (`ActorRef.scala:973-988`, `:1007-1022`).
  fn route_non_cell_system_message(&self, target: &ActorRef, message: SystemMessage) {
    match message {
      | SystemMessage::Watch { watchee, watcher }
        if !target.is_function_ref() && target == &watcher && target != &watchee && self.owns(target) =>
      {
        self.non_cell_watch(target, &watchee);
      },
      | SystemMessage::Unwatch { watchee, watcher }
        if !target.is_function_ref() && target == &watcher && target != &watchee && self.owns(target) =>
      {
        self.non_cell_unwatch(target, &watchee);
      },
      | SystemMessage::Watch { watchee, watcher } => self.non_cell_add_watcher(target, watchee, watcher),
      | SystemMessage::Unwatch { watchee, watcher } => self.non_cell_rem_watcher(target, watchee, watcher),
      | SystemMessage::DeathWatchNotification { actor, existence_confirmed, address_terminated } => {
        self.deliver_non_cell_notice(target, &actor, existence_confirmed, address_terminated);
      },
      | other => {
        let dead_letters = self.dead_letters.as_ref().clone();
        self.dead_letters_shared.route_system_undeliverable(other, target.clone(), &dead_letters);
      },
    }
  }

  /// Handles a `Watch` for a target without a local mailbox.
  ///
  /// A `Watch` that finds the target ended is answered at once. Pekko's
  /// `FunctionRef` answers for itself, with `existenceConfirmed = true`
  /// (`ActorRef.scala:966-999`), rejects externally triggered watches with a
  /// warning (`:979-984`), and logs an error on self-watch (`:985-988`). For
  /// everything else the dead letters answer, as for an actor that has gone,
  /// with `false` (`:717-724`).
  fn non_cell_add_watcher(&self, target: &ActorRef, watchee: ActorRef, watcher: ActorRef) {
    if watchee == *self.dead_letters {
      return;
    }
    if target.is_detached() {
      return;
    }
    if self.owns(target) {
      if let Some(fn_state) = target.function_ref_state() {
        let outcome = fn_state.add_watcher(target, watchee.clone(), watcher.clone());
        self.maintain_address_terminated(target, fn_state.remote_references(), [&watcher]);
        match outcome {
          | FunctionWatchOutcome::Done => {},
          | FunctionWatchOutcome::WarnExternal => {
            let message = format!("externally triggered watch from {watcher} to {watchee} is illegal on FunctionRef");
            self.publish_warning(target, &message);
          },
          | FunctionWatchOutcome::ErrorIllegal => {
            let message = format!("BUG: illegal Watch({watchee},{watcher}) for {target}");
            self.publish_error(target, &message);
          },
          | FunctionWatchOutcome::AnswerTerminated => {
            if watcher != *self.dead_letters {
              let existence_confirmed = target.is_function_ref();
              let actor = if target.is_function_ref() { target.clone() } else { watchee };
              self.send_system_message(
                &watcher,
                SystemMessage::DeathWatchNotification { actor, existence_confirmed, address_terminated: false },
              );
            }
          },
        }
        return;
      }
    }
    if watcher != *self.dead_letters {
      let existence_confirmed = target.is_function_ref();
      self.send_system_message(
        &watcher,
        SystemMessage::DeathWatchNotification { actor: watchee, existence_confirmed, address_terminated: false },
      );
    }
  }

  /// Handles an `Unwatch` for a target without a local mailbox: only a live
  /// function reference holds a table to change, and every other target
  /// ignores the message (`ActorRef.scala:1001-1026`).
  fn non_cell_rem_watcher(&self, target: &ActorRef, watchee: ActorRef, watcher: ActorRef) {
    if self.owns(target) {
      if let Some(fn_state) = target.function_ref_state() {
        let outcome = fn_state.remove_watcher(target, &watchee, &watcher);
        self.maintain_address_terminated(target, fn_state.remote_references(), [&watcher]);
        match outcome {
          | FunctionWatchOutcome::Done | FunctionWatchOutcome::AnswerTerminated => {},
          | FunctionWatchOutcome::WarnExternal => {
            let message = format!("externally triggered unwatch from {watcher} to {watchee} is illegal on FunctionRef");
            self.publish_warning(target, &message);
          },
          | FunctionWatchOutcome::ErrorIllegal => {
            let message = format!("BUG: illegal Unwatch({watchee},{watcher}) for {target}");
            self.publish_error(target, &message);
          },
        }
      }
    }
  }

  /// Delivers a `DeathWatchNotification` to a watcher without a cell.
  fn deliver_non_cell_notice(
    &self,
    target: &ActorRef,
    actor: &ActorRef,
    existence_confirmed: bool,
    address_terminated: bool,
  ) {
    let (existence_confirmed, address_terminated) =
      if let Some(fn_state) = self.owns(target).then(|| target.function_ref_state()).flatten() {
        let (is_live_function, through_function_table, had_outside) = fn_state.on_death_watch_notification(actor);
        self.maintain_address_terminated(target, fn_state.remote_references(), had_outside.then_some(actor));
        if had_outside && !through_function_table {
          (existence_confirmed, address_terminated)
        } else if through_function_table || is_live_function || target.is_function_ref() {
          // Pekko's `FunctionRef` hands every notice on with these flags, also one
          // that it no longer waits for, and goes on watching (`ActorRef.scala:879-880`).
          (true, false)
        } else {
          return;
        }
      } else {
        return;
      };
    let message = Message::new(Terminated::new(actor.clone(), existence_confirmed, address_terminated));
    target.send_message(message, actor.clone());
  }

  /// Identifies the built-in `/user` guardian by its identity and delivery
  /// endpoint. A provided guardian is not the built-in guardian.
  pub(crate) fn is_user_guardian(&self, actor: &ActorRef) -> bool {
    !self.has_provided_user_guardian() && Self::same_watch_target(actor, self.user_guardian())
  }

  /// Takes one from the suspend count of `target` and reserves its mailbox,
  /// which may now have normal messages to run.
  fn resume_mailbox(&self, target: &ActorRef) {
    if let Some(mailbox) = self.mailbox_of(target) {
      mailbox.resume();
      Mailbox::schedule(&mailbox);
    }
  }

  /// Returns whether `target` belongs to this system: its mailbox is run by
  /// this executor, or it is a path of this system that names no actor.
  pub(super) fn is_local(&self, target: &ActorRef) -> bool {
    target.system_key() == self.manual.key()
  }

  /// Returns whether this executor created `target`.
  ///
  /// A stopped function reference still carries its creator's identifier.
  pub(crate) fn owns(&self, target: &ActorRef) -> bool {
    self.is_local(target) || target.owner_executor() == Some(self.id)
  }

  /// Registers `callback` to run with the handle of every actor that stops.
  pub(crate) fn on_termination<F>(&self, callback: F)
  where
    F: Fn(&ActorRef) + Send + 'static,
  {
    let wrapped: TerminationCallback =
      Arc::new(LockCell::new(SpinLockFactory.new_lock(), "TerminationCallback::slot", Some(Box::new(callback))));
    self.inner.with(|s| {
      s.termination_callbacks.push(wrapped);
      self.has_termination_callbacks.store(true, Ordering::Release);
    });
  }

  /// Registers `callback` to run once when the system terminates.
  ///
  /// A refused callback comes back with the refusal, without running. The
  /// caller drops it once it has let go of the executor, so a capture whose
  /// `Drop` calls the system back does not wait for a lock its own thread
  /// holds.
  pub(crate) fn register_system_termination<F>(
    &self,
    callback: F,
  ) -> Result<(), (RejectedExecutionError, SystemTerminationCallback)>
  where
    F: FnOnce() + Send + 'static,
  {
    self.inner.with(|s| s.system_termination_callbacks.register(Box::new(callback)))
  }

  /// Returns the parent of `actor`, when that parent is still registered.
  pub(crate) fn parent_of(&self, actor: &ActorRef) -> Option<ActorRef> {
    self.owns(actor).then(|| actor.parent_if_live()).flatten()
  }

  /// Runs `run`, a reserved run of a calling-thread mailbox, synchronously on
  /// the current thread under that actor's per-actor `ctdLock` driven by
  /// [`CallingThreadLockDecision`] (`CallingThreadDispatcher.scala:144-160`,
  /// `:258-338`, #1224, #1831, #2224).
  ///
  /// When another thread holds the system's permit for an unrelated actor,
  /// this actor's `ctdLock` is still free so the sender processes `run`
  /// immediately without waiting for the unrelated actor's permit (avoiding
  /// #1257 deadlocks). When another thread holds *this* actor's `ctdLock`,
  /// the caller waits and retries until the lock is free. Same-thread reentry
  /// returns `EnqueueOnly` so the outer frame drains the mailbox.
  fn run_on_calling_thread(executor: &Weak<Executor>, run: MailboxRun<ActorCell>) -> Option<MailboxRun<ActorCell>> {
    let Some(executor) = executor.upgrade() else {
      return Some(run);
    };
    let context = executor.effective_context_key();
    let mailbox = Arc::clone(run.mailbox());
    let mut pending_run = Some(run);
    loop {
      match mailbox.ctd_lock.decision(context, pending_run.is_some()) {
        | CallingThreadLockDecision::AcquireAndProcess => {
          if mailbox.ctd_lock.try_acquire(context) {
            let ctd_guard = CtdLockGuard { mailbox: &mailbox, context: Some(context) };
            let slot = Cell::new(pending_run.take());
            Executor::lend(&executor, |executor| {
              if let Some(run) = slot.take() {
                executor.drain_calling_thread(run);
              }
            });
            drop(ctd_guard);
            return None;
          }
          mailbox.ctd_lock.wait_for_release(context);
        },
        | CallingThreadLockDecision::WaitAndRetry => {
          mailbox.ctd_lock.wait_for_release(context);
        },
        | CallingThreadLockDecision::EnqueueOnly => return pending_run,
        | CallingThreadLockDecision::Done => return None,
      }
    }
  }

  /// Runs a calling-thread mailbox until it has nothing left, on this
  /// thread: a run that finds more work after it gave the mailbox back runs
  /// again here instead of waiting for a driver (`process`,
  /// `CallingThreadDispatcher.scala:279-306`).
  fn drain_calling_thread(&self, run: MailboxRun<ActorCell>) {
    let mut next = Some(run);
    while let Some(run) = next.take() {
      if self.is_terminated() {
        drop(run);
        return;
      }
      // A panic goes on to the sender once the lock is released, and nothing
      // here ends the system (`runQueue`, `CallingThreadDispatcher.scala:279-338`).
      // Where the sender is in a run of the system, that run ends it, as a
      // thread the system has made does (`ActorSystem.scala:875-898`, #2658).
      let mut env = self;
      let report = run.run(&mut env, None);
      if let MailboxOutcome::Again(again) = report.outcome {
        next = Some(again);
      }
      self.finish_run();
    }
  }

  /// Returns the uid the system drew at startup.
  pub(crate) fn system_uid(&self) -> i64 {
    self.provider.system_uid().unwrap_or_else(|| self.system_uid.value())
  }

  /// Returns a non-owning handle to the system this executor runs.
  pub(crate) fn weak_system(&self) -> WeakActorSystem {
    WeakActorSystem::new(
      self.root.root().address().system().to_string(),
      self.self_handle.clone(),
      Arc::downgrade(&self.boundary),
      self.dead_letters_weak(),
      self.scheduler_weak(),
      self.default_task_executor_weak(),
    )
  }

  /// Creates a selection for `path` on this shard.
  ///
  /// The selection captures the gate of the system and the dead letters handle
  /// (which carries envelopes addressed to it), so it never borrows the
  /// executor when it sends.
  pub(crate) fn actor_selection(&self, path: ActorPath) -> ActorSelection {
    self.anchored_selection(self.provider.root_guardian_at(path.root().address()), path.elements())
  }

  /// Creates the three guardian actors `/`, `/user`, and `/system`, each with
  /// its own cell and mailbox (`ActorRefProvider.scala:541-606`), before
  /// [`start_guardians`](Self::start_guardians) starts them and wires their
  /// DeathWatch links.
  fn install_guardians(&mut self, guardian: Option<Props>) {
    let root_strategy = SupervisorStrategy::stopping_strategy();
    let (root_ref, root_hub) = self.install_root_guardian(&root_strategy);
    self.root_children = Arc::clone(&root_hub);
    self.root_guardian = root_ref.clone();

    let reserved_user = self.reserve_guardian(&root_hub, "user");
    let (user_ref, user_node) = match guardian {
      | Some(props) => self.install_provided_user_guardian(props, &root_ref, &root_strategy),
      | None => self.install_builtin_user_guardian(&root_ref, &root_strategy),
    };
    Self::enter_root(reserved_user, &user_ref, &user_node);
    self.user_children = Arc::clone(user_node.children());
    self.user_guardian = user_ref.clone();

    // `/system` (`SystemGuardian`, `ActorRefProvider.scala:593-606`).
    let reserved_system = self.reserve_guardian(&root_hub, "system");
    let system_props = Props::new(move || SystemGuardianActor::new(user_ref.clone()));
    let (system_ref, system_node) = self.install_builtin_guardian("system", system_props, &root_ref, &root_strategy);
    system_node.children().replace_strategy(SupervisorStrategy::default_strategy());
    Self::enter_root(reserved_system, &system_ref, &system_node);
    self.system_children = Arc::clone(system_node.children());
    self.system_guardian = system_ref;
  }

  /// Creates `/`, below the bubble walker.
  fn install_root_guardian(&self, strategy: &SupervisorStrategy) -> (ActorRef, Arc<ChildrenHub>) {
    let strategy_cell = Arc::new(LockCell::new(self.locks.new_lock(), "Guardian::root_strategy", strategy.clone()));
    let props = Props::new(move || GuardianActor::new(Arc::clone(&strategy_cell)));
    let mailbox = self.build_guardian_mailbox(self.plan_builtin_guardian_mailbox());
    let root_ref = ActorRef::for_mailbox(next_actor_id(), self.root.clone(), Arc::clone(&mailbox.1))
      .with_uid(0)
      .with_kind(ActorRefKind::RootGuardian);
    Self::make_guardian_queue(&mailbox, &root_ref);
    let node = self.attach_guardian(&root_ref, &self.root_guardian_parent, props, mailbox, strategy);
    let hub = Arc::clone(node.children());
    hub.replace_strategy(strategy.clone());
    drop(hub.add_function_ref(self.dead_letters.as_ref().clone()));
    let _entered = node.mark_entered_parent();
    (root_ref, hub)
  }

  /// Creates `/user` from the props the system was given.
  fn install_provided_user_guardian(
    &self,
    props: Props,
    root: &ActorRef,
    root_strategy: &SupervisorStrategy,
  ) -> (ActorRef, Arc<ActorNode>) {
    let props = Self::resolve_guardian_props(props);
    let path = self.root.with_child("user");
    let mailbox_name = props.mailbox();
    assert!(
      self.inner.with(|s| Self::has_mailbox_in(s, mailbox_name)),
      "Mailbox Type [{}] not configured",
      mailbox_name.unwrap_or_default()
    );
    let mailbox = self.build_guardian_mailbox(self.plan_mailbox_of(&props));
    let user_ref = ActorRef::for_mailbox(next_actor_id(), path, Arc::clone(&mailbox.1))
      .with_kind(ActorRefKind::Child)
      .with_parent(root);
    Self::make_guardian_queue(&mailbox, &user_ref);
    let node = self.attach_guardian(&user_ref, root, props, mailbox, root_strategy);
    (user_ref, node)
  }

  /// Creates `/user` as the built-in guardian.
  fn install_builtin_user_guardian(
    &self,
    root: &ActorRef,
    root_strategy: &SupervisorStrategy,
  ) -> (ActorRef, Arc<ActorNode>) {
    let strategy_cell = Arc::clone(&self.user_guardian_strategy);
    let initial_strategy = strategy_cell.with(|strategy| strategy.clone());
    let props = Props::new(move || GuardianActor::new(Arc::clone(&strategy_cell)));
    let (user_ref, node) = self.install_builtin_guardian("user", props, root, root_strategy);
    node.children().replace_strategy(initial_strategy);
    (user_ref, node)
  }

  /// Creates the built-in guardian `name` below `/`, on the internal dispatcher.
  fn install_builtin_guardian(
    &self,
    name: &str,
    props: Props,
    root: &ActorRef,
    root_strategy: &SupervisorStrategy,
  ) -> (ActorRef, Arc<ActorNode>) {
    let mailbox = self.build_guardian_mailbox(self.plan_builtin_guardian_mailbox());
    let guardian = ActorRef::for_mailbox(next_actor_id(), self.root.with_child(name), Arc::clone(&mailbox.1))
      .with_uid(0)
      .with_kind(ActorRefKind::Child);
    Self::make_guardian_queue(&mailbox, &guardian);
    let node = self.attach_guardian(&guardian, root, props, mailbox, root_strategy);
    (guardian, node)
  }

  fn build_guardian_mailbox(&self, plan: MailboxPlan) -> BuiltMailbox {
    match self.build_mailbox(plan, true, false) {
      | Ok(built) => built,
      | Err(payload) => execution_host::resume_panic(payload),
    }
  }

  /// Makes the queue that a mailbox type of the user's names for `guardian`. A queue
  /// that throws ends the start of the system.
  fn make_guardian_queue(mailbox: &BuiltMailbox, guardian: &ActorRef) {
    if let Err(payload) = mailbox.1.make_queue(guardian) {
      execution_host::resume_panic(payload);
    }
  }

  /// Puts the cell of `guardian` into its mailbox and queues `Create`.
  #[cfg_attr(
    not(feature = "test-support"),
    expect(unused_variables, reason = "only the test support gives a cell its strategy")
  )]
  fn attach_guardian(
    &self,
    guardian: &ActorRef,
    parent: &ActorRef,
    props: Props,
    mailbox: BuiltMailbox,
    strategy: &SupervisorStrategy,
  ) -> Arc<ActorNode> {
    let (mailbox, node) = self.attach_cell_and_node(
      guardian,
      Some(parent.clone()),
      parent,
      props,
      mailbox,
      None,
      0,
      #[cfg(feature = "test-support")]
      strategy,
    );
    // Only the end of the system closes the mailbox before this, and it drops what waits there as well.
    drop(mailbox.system_enqueue(SystemMessage::Create { failure: None }));
    node
  }

  /// Reserves `name` below `/` before the cell of the guardian is built
  /// (`cell.reserveChild`, `ActorRefProvider.scala:567`, `:595`).
  fn reserve_guardian(&self, root: &Arc<ChildrenHub>, name: &str) -> ReservedName {
    root.reserve_child(self.root.with_child(name)).unwrap_or_else(|refusal| panic!("/ refuses /{name}: {refusal:?}"))
  }

  /// Makes `guardian` the child of `/` that `name` is reserved for
  /// (`cell.initChild`, `ActorRefProvider.scala:588`, `:603`).
  fn enter_root(name: ReservedName, guardian: &ActorRef, node: &ActorNode) {
    let _entered = node.mark_entered_parent();
    name.init_child(ChildRecord { child: guardian.clone(), history: RestartHistory::new(), spawn_strategy: None });
  }

  /// Starts `/`, `/user`, and `/system` and wires `/system` watching `/user`
  /// and `/` watching `/system`, matching `LocalActorRefProvider.init`
  /// (`ActorRefProvider.scala:620-628`).
  pub(crate) fn start_guardians(&self) {
    self.start_guardian_actor(&self.root_guardian);
    self.start_guardian_actor(&self.user_guardian);
    self.start_guardian_actor(&self.system_guardian);
    self.watch(&self.system_guardian, &self.user_guardian);
    self.watch(&self.root_guardian, &self.system_guardian);
  }

  /// Starts `guardian` as the last step of its creation (`ref.start()`,
  /// `ActorRefProvider.scala:589`). From here on it handles what it is sent, so it can
  /// also be stopped if the rest of the start fails.
  fn start_guardian_actor(&self, guardian: &ActorRef) {
    let Some(mailbox) = self.mailbox_of(guardian) else {
      return;
    };
    let _start_guard = mailbox.hold_calling_start();
    if mailbox.point() {
      mailbox.observer.notify_registered();
      Mailbox::attach(&mailbox);
    }
  }

  /// Returns the failure catcher the system started with.
  pub(crate) fn failure_catcher(&self) -> Option<&dyn FailureCatcher> {
    self.catcher.as_deref()
  }

  /// Returns the unwrapped inner failure catcher for actor hooks.
  #[inline]
  fn raw_failure_catcher(&self) -> Option<&dyn FailureCatcher> {
    self.raw_catcher.as_deref()
  }

  /// Runs a fallible actor hook under the unwrapped catcher, describing any
  /// undescribed caught panic lazily on the cold failure path.
  #[inline]
  fn run_actor_hook(&self, body: impl FnOnce() -> Result<(), ActorError>) -> HookOutcome {
    run_actor_hook(self.raw_failure_catcher(), Some(&self.failure_descriptions), false, body)
  }

  /// Returns whether the system has a failure catcher.
  pub(super) fn has_failure_catcher(&self) -> bool {
    self.raw_catcher.is_some()
  }

  pub(super) fn require_restart_clock(&self, strategy: &SupervisorStrategy) {
    if let Some((limit, Some(_))) = strategy.restart_permission() {
      if !limit.forbids_restart() {
        assert!(self.now_opt().is_some(), "a finite restart window needs a monotonic clock");
      }
    }
  }

  /// Returns the monotonic time of the fixed clock, or of the
  /// boundary when no clock was fixed in `ActorSystemSetup`, or `None` when
  /// neither exists.
  pub(crate) fn now_opt(&self) -> Option<Duration> {
    self.clock.as_deref().map(Clock::monotonic).or_else(|| self.boundary.monotonic_time())
  }

  pub(super) fn installed_clock(&self) -> Option<Arc<dyn Clock>> {
    self.clock.clone()
  }

  /// Registers a payload type prioritized by control-aware mailboxes.
  pub(crate) fn register_control_message(&self, id: TypeId) {
    self.control_messages.with(|table| table.insert(id));
  }

  fn earliest_timer_deadline(&self) -> Option<Duration> {
    self.inner.with(|state| state.next_timer())
  }

  /// Returns how long it is until the first timer is due.
  ///
  /// This sets the floor of the deadlines to that timer, also when an earlier
  /// one has gone. So whoever sets a timer that comes before it lowers the
  /// floor, and a caller that sleeps until then hears of it.
  pub(crate) fn time_until_next_timer(&self) -> Option<Duration> {
    let deadline = self.inner.with(ExecutorState::next_timer_to_floor)?;
    self.now_opt().map(|now| deadline.saturating_sub(now))
  }

  /// Fires the receive timeouts that are due.
  ///
  /// While a task of the wheel waits for the next drive, they wait as well, and
  /// that drive fires both in the order of their deadlines
  /// ([`fire_due_tasks`](Self::fire_due_tasks)). In a system with pools they do
  /// not wait, because its actors run although nobody drives it.
  ///
  /// The time is read without the executor's lock and compared with the
  /// floor of the deadlines first, so that a look that finds nothing due
  /// takes no executor lock. A deadline is compared only with a time read
  /// from the clock of the generation it was taken under; when the clock
  /// is replaced in between, which moves the deadlines, the time is read
  /// again.
  pub(super) fn fire_due_timers(&self) {
    self.fire_timers_due_by(&|now| (self.manual.pool().is_some() || !self.scheduler.has_due_work()).then_some(now));
  }

  /// [`fire_due_timers`](Self::fire_due_timers), but up to the moment `latest`
  /// answers for the time that was read. `latest` is asked only when a timer
  /// may be due by that time.
  pub(super) fn fire_timers_due_by(&self, latest: &dyn Fn(Duration) -> Option<Duration>) {
    let may_be_due = |moment: &Duration| self.timer_floor.may_be_due(*moment);
    let Some(latest) = self.moment_of_due_timer().and_then(latest).filter(may_be_due) else {
      return;
    };
    loop {
      let next = self.inner.with(ExecutorState::next_timer_to_floor);
      if next.is_none_or(|deadline| deadline > latest) {
        return;
      }
      self.fire_one_receive_timeout(latest);
    }
  }

  /// Reads the time, and returns it when a timer may be due by then.
  fn moment_of_due_timer(&self) -> Option<Duration> {
    if self.timer_floor.is_empty() {
      return None;
    }
    self.now_opt().filter(|now| self.timer_floor.may_be_due(*now))
  }

  /// Reports what a termination callback that panicked under `catcher`
  /// raised, as Pekko reports a termination callback that throws: the
  /// callback runs in `Future.andThen` on the system dispatcher, which hands
  /// the exception to `reportFailure` instead of to the caller
  /// (`ActorSystem.scala:1351`, `AbstractDispatcher.scala:220-224`). The
  /// report runs under `catcher`, so a subscriber that panics does not cut the
  /// remaining callbacks short either. Returns what the report raised.
  #[must_use]
  fn report_termination_callback_failure(
    &self,
    message: Option<String>,
    cause_type: &'static str,
    payload: FailurePayload,
    catcher: &dyn FailureCatcher,
  ) -> Option<ActorError> {
    let make_error = || Self::dispatch_failure(cause_type, message);
    Self::publish_caught_failure(make_error, payload, catcher, |error| self.report_dispatch_failure(error))
  }

  /// Makes the event that `reportFailure` publishes for what a task threw
  /// (`AbstractDispatcher.scala:220-224`).
  ///
  /// It asks the execution host for the time, the thread and the stack, and a
  /// host may panic. So the end of the system makes it under a catcher.
  fn dispatch_failure(cause_type: &str, message: Option<String>) -> Error {
    Error::with_cause_and_message(
      String::from(cause_type),
      message.clone(),
      String::from(DISPATCHER_LOG_SOURCE),
      ACTOR_LOG_CLASS,
      message.as_deref(),
    )
  }

  /// Has `publish` publish the event of `make_error`, whose cause is the caught `payload`. Both run
  /// under `catcher`. Returns what either of them raised.
  ///
  /// The report publishes a clone, and this frame keeps the event that owns
  /// the caught payload until the publication has returned or unwound. An
  /// unwinding subscriber then never drops the last owner, so a payload whose
  /// `Drop` panics cannot panic during that unwind; the kept owner is dropped
  /// afterwards under `catcher` as well.
  #[must_use]
  pub(super) fn publish_caught_failure(
    make_error: impl FnOnce() -> Error,
    payload: FailurePayload,
    catcher: &dyn FailureCatcher,
    publish: impl Fn(Error),
  ) -> Option<ActorError> {
    // From here on the drop of the payload keeps its panic inside.
    let cause = payload.map(ErrorCause::from_payload);
    let mut parts = Some((make_error, cause));
    let mut owner = None;
    let published = catcher.run(&mut || {
      if let Some((make_error, cause)) = parts.take() {
        let mut error = make_error();
        if let Some(cause) = cause {
          error = error.with_captured_cause(cause);
        }
        publish(owner.insert(error).clone());
      }
    });
    let released = catcher.run(&mut || drop(owner.take()));
    if let RunOutcome::Failed { payload: Some(payload), .. } = released {
      Self::drop_caught(payload, catcher);
    }
    Self::raised(published)
  }

  /// Returns what the body of `outcome` raised.
  fn raised(outcome: RunOutcome) -> Option<ActorError> {
    match outcome {
      | RunOutcome::Completed => None,
      | RunOutcome::Failed { message, cause_type, payload } => {
        // A catcher that keeps no payload still gives its name and its text.
        let payload = payload.unwrap_or_else(|| Box::new(()));
        Some(ActorError::from_caught_panic(payload, cause_type, message.as_deref()))
      },
    }
  }

  /// Lets the end of the system fail with what a log handler raised at a report
  /// of the end, if it raised something.
  fn fail_termination(&self, raised: Option<ActorError>) {
    if let Some(cause) = raised {
      self.termination.fail(TerminationFailure::new(cause));
    }
  }

  /// Returns the tags of the actor `source` names, while it is active.
  pub(crate) fn actor_tags(&self, source: &ActorRef) -> BTreeSet<String> {
    if !self.is_local(source) {
      return BTreeSet::new();
    }
    source.actor_node().filter(|node| node.is_active()).map(|node| node.tags().clone()).unwrap_or_default()
  }

  /// Returns the live visible child of `parent` named `name`, if any.
  pub(crate) fn child_of(&self, parent: &ActorRef, name: &str) -> Option<ActorRef> {
    self.owns(parent).then(|| parent.child_by_name(name)).flatten()
  }

  /// Returns the default address of this executor's root path.
  pub(crate) fn root_address(&self) -> Address {
    self.root.root().address().clone()
  }

  /// Returns the address at which the provider makes this system reachable, and the address of the
  /// root path while the provider has none (`ActorRefProvider.addressString`).
  pub(crate) fn default_address(&self) -> Address {
    self.provider.default_address().cloned().unwrap_or_else(|| self.root_address())
  }

  /// Asks the provider of the system for the reference of `path`.
  pub(crate) fn resolve_actor_ref(&self, path: &ActorPath) -> ActorRef {
    self.provider.resolve_actor_ref(path)
  }

  /// Resolves `path` in the tree of this system, as
  /// `LocalActorRefProvider.resolveActorRef` does (`ActorRefProvider.scala:636-664`).
  pub(crate) fn resolve_local_actor_ref(&self, path: &ActorPath) -> ActorRef {
    if path.root() != self.root.root() {
      self.publish_deserialization_debug(|| {
        format!(
          "Resolve (deserialization) of foreign path [{path}] doesn't match root path [{}], using deadLetters.",
          self.root
        )
      });
      return self.dead_letters.as_ref().clone();
    }
    let expected_uid = path.uid();
    let uid_matches = |reference: &ActorRef| expected_uid == 0 || reference.uid() == expected_uid;
    if let Some(guardian) = self.guardian_for_path(path).filter(uid_matches) {
      return guardian;
    }
    if let Some(reference) = self.resolve_path_in_tree(path, UidSelector::from_raw(expected_uid)) {
      return reference;
    }
    // The root guardian answers `temp` with the container of the temporary
    // actors (`ActorRefProvider.scala:554-556`), whose child is looked up by
    // its name (`VirtualPathContainer.getChild`, `ActorRef.scala:805`).
    if path.parent() == self.root.with_child("temp") {
      if let Some(reference) = self.tree.temp_actor(path.name()).filter(uid_matches) {
        return reference;
      }
    }
    self.publish_deserialization_debug(|| {
      format!(
        "Resolve (deserialization) of path [{}] doesn't match an active actor. It has probably been stopped, using deadLetters.",
        path.elements().join("/")
      )
    });
    self.empty_ref_at(path.clone())
  }

  /// Asks the provider of the system for the reference that the text `path` names.
  pub(crate) fn resolve_actor_ref_str(&self, path: &str) -> ActorRef {
    self.provider.resolve_actor_ref_str(path)
  }

  /// Returns the provider of the actor references of this system.
  pub(crate) fn provider(&self) -> &Arc<dyn ActorRefProvider> {
    &self.provider
  }

  /// Resolves the text `path` in the tree of this system, as `LocalActorRefProvider.resolveActorRef(String)`
  /// does (`ActorRefProvider.scala:629-634`).
  pub(crate) fn resolve_local_actor_ref_str(&self, path: &str) -> ActorRef {
    if let Some(parsed) = ActorPath::from_string(path).filter(|parsed| parsed.root() == self.root.root()) {
      return self.resolve_local_actor_ref(&parsed);
    }
    self.publish_deserialization_debug(|| {
      format!("Resolve (deserialization) of unknown (invalid) path [{path}], using deadLetters.")
    });
    self.dead_letters.as_ref().clone()
  }

  /// Creates the reference of a `path` that names no actor, with the uid of that path.
  pub(crate) fn empty_ref_at(&self, path: ActorPath) -> ActorRef {
    let uid = path.uid();
    self.empty_ref(path).with_uid(uid)
  }

  /// Creates the reference of a `path` that names no actor, as Pekko's
  /// `EmptyLocalActorRef`.
  pub(crate) fn empty_ref(&self, path: ActorPath) -> ActorRef {
    ActorRef::for_nobody(path, self.boundary_gate())
  }

  /// Returns the guardian handle for a guardian `path`, when it is one.
  fn guardian_for_path(&self, path: &ActorPath) -> Option<ActorRef> {
    if *path == self.root {
      Some(self.root_guardian.clone())
    } else if *path == self.root.with_child("user") {
      Some(self.user_guardian().clone())
    } else if *path == self.root.with_child("system") {
      Some(self.system_guardian.clone())
    } else {
      None
    }
  }

  /// Installs the dispatcher and mailbox definitions that spawn-time
  /// resolution reads, from the system's [`DispatchSettings`] setup.
  pub(crate) fn set_dispatch_settings(&self, settings: DispatchSettings) {
    let previous = self.inner.with(|s| mem::replace(&mut s.dispatch_settings, settings));
    self.dispatch_settings_overridden.store(true, Ordering::Release);
    drop(previous);
  }

  /// Returns the scheduler tick duration the timers are measured against.
  #[cfg(feature = "test-support")]
  pub(crate) fn scheduler_tick_duration(&self) -> Duration {
    self.inner.with(|s| s.scheduler_tick_duration)
  }

  /// Returns the system's scheduler trait object.
  pub(crate) fn scheduler(&self) -> Arc<dyn Scheduler> {
    self.scheduler.as_scheduler_arc()
  }

  /// Returns the scheduler as the system itself uses it.
  pub(crate) fn system_scheduler(&self) -> Arc<SystemScheduler> {
    Arc::clone(&self.scheduler)
  }

  /// Returns a weak handle to the system's scheduler.
  pub(crate) fn scheduler_weak(&self) -> Weak<SystemScheduler> {
    Arc::downgrade(&self.scheduler)
  }

  /// Returns the handle of the scheduler that the dispatchers get.
  pub(crate) fn active_scheduler_weak(&self) -> WeakScheduler {
    self.scheduler.downgrade()
  }

  /// Returns the system's default task executor for scheduled tasks.
  pub(crate) fn default_task_executor(&self) -> Arc<dyn TaskExecutor> {
    Arc::clone(&self.default_task_executor)
  }

  /// Returns a weak handle to the system's default task executor.
  pub(crate) fn default_task_executor_weak(&self) -> Weak<dyn TaskExecutor> {
    Arc::downgrade(&self.default_task_executor)
  }

  /// Returns the execution context of the system's default dispatcher.
  pub(crate) fn execution_context(&self) -> Arc<dyn TaskExecutor> {
    Arc::from(Box::new(Arc::clone(&self.dispatcher_execution_context)) as Box<dyn TaskExecutor>)
  }

  /// Returns the system's internal task executor for non-reentrant
  /// continuations such as `CoordinatedShutdown`.
  pub(crate) fn internal_task_executor(&self) -> Arc<dyn TaskExecutor> {
    Arc::from(Box::new(Arc::clone(&self.internal_task_executor)) as Box<dyn TaskExecutor>)
  }

  /// Drains queued internal tasks outside the system's permit.
  pub(crate) fn drain_internal_tasks(&self) {
    self.internal_task_executor.drain();
  }

  /// Drops queued internal tasks that have not started yet, without waiting
  /// for tasks already running on another thread (for `Drop`).
  pub(crate) fn clear_pending_internal_tasks(&self) {
    self.internal_task_executor.clear_pending();
  }

  /// Lets go of the work that only this system goes on with (for `Drop`).
  pub(crate) fn release_waiting_work(&self) {
    self.internal_task_executor.release_waiting();
  }

  /// Returns whether queued internal tasks await draining.
  pub(crate) fn has_internal_tasks(&self) -> bool {
    self.internal_task_executor.has_pending()
  }

  /// Snapshots the monotonic worker-completion epoch before an executor drive.
  pub(crate) fn pool_drain_epoch(&self) -> u64 {
    self.internal_task_executor.completion_epoch()
  }

  /// Decides what a caller that waits for the end of the system, and drives it
  /// with [`run_end_until_idle`](Self::run_end_until_idle), does next:
  /// `observed_epoch` is the [`pool_drain_epoch`](Self::pool_drain_epoch) from
  /// before its last drive.
  ///
  /// The caller waits as long as a piece of work is live or another context
  /// holds the end, and drives the system only when that can move the end on.
  /// A run of another context, such as the ticket of a pinned executor, can
  /// hold the close past the caller's own drive (#2486). Inside work of the
  /// system that goes on only after the caller returns, it never waits,
  /// because it would wait for itself (#1224, #2242).
  ///
  /// What it reads, it reads in the order in which work moves, so nothing
  /// passes it by: a piece of work that has ended has moved the epoch of the
  /// internal tasks, which come last.
  pub(crate) fn pool_drain_decision(&self, observed_epoch: u64) -> PoolDrainDecision {
    let listed = self.manual.has_any_runnable();
    let live_work = self.reservations.live();
    let over = self.end_is_over();
    let end_held = self.inner.with(|s| s.driving_termination_callbacks || !s.deferred_completion_contexts.is_empty());
    let inside_own_work = self.is_inside_own_work();
    let internal = self.internal_task_executor.look();
    PoolDrainDecision::decide(PoolDrainInput {
      work_waits: listed || internal.queued,
      inside_own_work,
      live_work,
      in_flight_workers: internal.in_flight,
      // What another context does outside the tables cannot move an end on
      // that is over, so a subscriber it still calls holds nobody up.
      deferred_completions: if over { 0 } else { internal.deferred },
      end_held,
      completed_since_drive: internal.completed_epoch != observed_epoch,
    })
  }

  /// Returns whether the calling context is inside work of the system that goes
  /// on only after the caller returns: a run of one of its actors, or a
  /// callback of its end.
  fn is_inside_own_work(&self) -> bool {
    let context = self.effective_context_id();
    self.inner.with(|s| s.is_in_deferred_or_callbacks(context))
      || self.is_context_inside_actor(context)
      || self.internal_task_executor.look().own_deferred
  }

  /// Returns whether the drop of the system by the calling context happens
  /// inside the system's own work. A task of the coordinated shutdown counts
  /// too, because the end waits for the phase of the task.
  pub(crate) fn is_dropped_inside_own_work(&self) -> bool {
    self.internal_task_executor.runs_on_caller() || self.is_inside_own_work()
  }

  /// Returns whether the boundary lets a caller wait for the end of the system.
  pub(crate) fn boundary_permits_blocking(&self) -> bool {
    self.boundary.may_block_caller()
  }

  /// Returns whether nothing more comes of the end: the termination is
  /// complete, the default dispatcher rejected the termination callbacks task
  /// twice, or the system has closed after a failure of `/`.
  pub(crate) fn end_is_over(&self) -> bool {
    self.termination.is_completed()
      || self.callbacks_rejected.load(Ordering::Acquire)
      || (self.bubble_walker.has_failed() && self.is_terminated())
  }

  /// Returns whether `when_terminated` has completed.
  pub(crate) fn termination_completed(&self) -> bool {
    self.termination.is_completed()
  }

  /// Returns whether the system was forcibly released without completing
  /// `when_terminated` (for example after a failure of `/`).
  pub(crate) fn is_released_without_completion(&self) -> bool {
    self.released_without_completion.load(Ordering::Acquire)
  }

  /// Registers `waker` to be notified if the system is forcibly released
  /// without completing `when_terminated`.
  ///
  /// Returns `true` if forced release has already occurred, in which case
  /// `waker` is not stored. Never clones or drops a `Waker` while holding
  /// `self.inner` (design §5.3).
  pub(crate) fn register_driver_end_waker(&self, waker: &Waker) -> bool {
    let cloned = waker.clone();
    let (already_released, to_drop) = self.inner.with(|s| {
      if self.released_without_completion.load(Ordering::Acquire) {
        return (true, Some(cloned));
      }
      if s.driver_end_waker.as_ref().is_some_and(|existing| existing.will_wake(&cloned)) {
        return (false, Some(cloned));
      }
      let old = s.driver_end_waker.replace(cloned);
      (false, old)
    });
    drop(to_drop);
    already_released
  }

  /// Marks forced release without completing `when_terminated` and takes any
  /// registered `SystemDriver::poll_end` waker in one critical section of
  /// `self.inner`, so the caller can wake it outside the lock.
  fn mark_released_without_completion(&self) -> Option<Waker> {
    self.inner.with(|s| {
      self.released_without_completion.store(true, Ordering::Release);
      s.driver_end_waker.take()
    })
  }

  /// Takes any registered `SystemDriver::poll_end` waker under `self.inner` so
  /// it can be dropped or woken outside the lock.
  fn take_driver_end_waker(&self) -> Option<Waker> {
    self.inner.with(|s| s.driver_end_waker.take())
  }

  /// Wakes an attached driver or waiting caller through the boundary signal.
  pub(crate) fn wake_driver(&self) {
    if let Some(arrivals) = &self.arrivals {
      arrivals.wake();
    }
  }

  /// Returns whether the scheduler stopped at its catch-up tick budget and
  /// still has ticks due.
  pub(crate) fn scheduler_is_catching_up(&self) -> bool {
    self.scheduler.is_catching_up()
  }

  /// Returns the earliest pending timer or scheduler deadline, without running
  /// any work.
  pub(crate) fn next_async_wait(&self) -> Option<Duration> {
    let timer = self.time_until_next_timer();
    timer.into_iter().chain(self.scheduler.time_until_next_tick()).min()
  }

  /// Attaches a `SystemDriver` under `self.inner`, refusing a second driver,
  /// a self-running system, or an active turn of a caller.
  pub(crate) fn attach_driver(&self) -> Result<(), DriverAttachError> {
    self.inner.with(|s| {
      if self.platform.runs_itself() {
        return Err(DriverAttachError::RunsItself);
      }
      if s.driver_attached {
        return Err(DriverAttachError::AlreadyAttached);
      }
      if s.manual_drive_depth > 0 {
        return Err(DriverAttachError::ManualDriveInProgress);
      }
      s.driver_attached = true;
      Ok(())
    })
  }

  /// Detaches the `SystemDriver`, clears any stored `poll_end` waker, and
  /// takes any `self_keep_alive` reference transferred to it, in one critical
  /// section of `self.inner` (design §5.3). Any unwind while dropping the
  /// stored waker is absorbed so the caller always receives the handed-over
  /// keep-alive reference for settlement.
  pub(crate) fn detach_driver(&self) -> Option<(Arc<Executor>, Arc<dyn ExtensionRegistry>)> {
    let (kept, old_waker) = self.inner.with(|s| {
      s.driver_attached = false;
      let old_waker = s.driver_end_waker.take();
      let kept = if s.driver_owns_keep_alive {
        s.driver_owns_keep_alive = false;
        s.self_keep_alive.take()
      } else {
        None
      };
      (kept, old_waker)
    });
    if let Some(waker) = old_waker {
      execution_host::ignore_unwind(|| drop(waker));
    }
    kept
  }

  /// Enters a turn in which the caller runs the work of the system, and keeps a
  /// `SystemDriver` from attaching until the guard drops. Returns `None` while a
  /// driver is attached, whose work it is then.
  ///
  /// The check and the entry are one critical section of `self.inner`, as in
  /// [`attach_driver`](Self::attach_driver), so exactly one of the two wins.
  pub(crate) fn enter_caller_turn(&self) -> Option<ManualDriveGuard<'_>> {
    self.inner.with(|s| {
      if s.driver_attached {
        return None;
      }
      s.manual_drive_depth += 1;
      Some(ManualDriveGuard { shared: self })
    })
  }

  /// Enters a public manual drive turn (`run_one` / `run_until_idle`), which
  /// also refuses a system that runs itself.
  pub(crate) fn enter_manual_drive(&self) -> Result<ManualDriveGuard<'_>, ManualRuntimeRequired> {
    let turn = if self.platform.runs_itself() { None } else { self.enter_caller_turn() };
    turn.ok_or_else(|| ManualRuntimeRequired::new(String::from(self.platform.system_name())))
  }

  /// Returns whether all three guardians and the default dispatcher run on
  /// background pool executors (not requiring a caller to drive `ManualExecutor`).
  pub(crate) fn is_fully_pooled(&self) -> bool {
    let Some(pool) = self.manual.pool() else {
      return false;
    };
    if !pool.has_default_executor() || pool.is_default_handing_on_current_context() {
      return false;
    }
    [&self.root_guardian, self.user_guardian(), &self.system_guardian]
      .into_iter()
      .all(|guardian| guardian.mailbox_endpoint().is_some_and(|mb| mb.pool_slot().is_some()))
  }

  /// Returns whether a pooled system's internal/default executor dispatches
  /// off-thread rather than executing inline on the dropping thread.
  pub(crate) fn uses_async_pool_for_drop(&self) -> bool {
    self.internal_task_executor.runs_drop_off_thread()
  }

  fn has_default_pool_for_callbacks(&self) -> bool {
    self.manual.pool().is_some_and(|pool| pool.has_default_executor())
  }

  fn all_guardians_inactive(&self) -> bool {
    [&self.root_guardian, self.user_guardian(), &self.system_guardian]
      .into_iter()
      .all(|guardian| !guardian.actor_node().is_some_and(|node| node.is_active()))
  }

  /// Returns whether `context` is currently executing inside any live actor's
  /// cell frame (checked only by `pool_drain_decision` while waiting for shutdown).
  fn is_context_inside_actor(&self, context: Option<usize>) -> bool {
    let mut stack = vec![self.root_guardian.clone(), self.user_guardian().clone(), self.system_guardian.clone()];
    if self.has_orphaned_stopping.load(Ordering::Acquire) {
      let orphaned: Vec<ActorRef> =
        self.inner.with(|s| s.orphaned_stopping.values().filter_map(WeakActorRef::upgrade).collect());
      stack.extend(orphaned);
    }
    while let Some(actor) = stack.pop() {
      if actor
        .actor_node()
        .is_some_and(|node| node.is_active() && node.activity().is_some_and(|activity| activity.runs_on(context)))
      {
        return true;
      }
      if let Some(hub) = actor.children_hub() {
        for child in hub.installed_children() {
          if actor == self.root_guardian && matches!(child.path().name(), "user" | "system") {
            continue;
          }
          stack.push(child);
        }
      }
    }
    false
  }

  /// Returns the count of the system's live work, where a caller that waits
  /// for the end sleeps.
  pub(crate) fn reservations(&self) -> &ReservationTracker {
    &self.reservations
  }

  /// Wakes the callers that wait for the end of the system, so that they look
  /// again.
  pub(super) fn wake_waiters(&self) {
    self.reservations.wake();
  }

  fn enter_deferred_completion(&self) -> DeferredCompletionGuard {
    InternalTaskExecutor::enter_deferred_completion(&self.internal_task_executor)
  }

  fn enter_teardown_context(&self) -> DeferredCompletionContextGuard<'_> {
    let context = self.effective_context_key();
    self.inner.with(|s| {
      *s.deferred_completion_contexts.entry(context).or_insert(0) += 1;
    });
    DeferredCompletionContextGuard { shared: self, context }
  }

  pub(super) fn guardian_is_down(&self, guardian: &ActorRef) -> bool {
    self.is_terminated() || guardian.mailbox_is_closed() || self.is_terminating(guardian)
  }

  /// Returns every top-level actor, in name order, from `/user`'s container.
  fn top_level_actors(&self) -> Vec<ActorRef> {
    self.user_guardian().children()
  }

  /// Called by [`BubbleWalker`] once `/` has terminated without failing
  /// (`ActorRefProvider.scala:464-468`).
  ///
  /// Schedules the registered system termination callbacks on the default
  /// dispatcher (or `ManualExecutor` when no default pool exists), then closes
  /// the scheduler and completes `when_terminated` (`ActorSystem.scala:1031,
  /// 1093, 1335-1363`).
  pub(crate) fn root_guardian_ended(&self) {
    let Some(callbacks) = self.inner.with(|s| s.system_termination_callbacks.close_and_take()) else {
      return;
    };
    if self.has_default_pool_for_callbacks() {
      let Some(executor) = self.self_handle.upgrade() else {
        self.execute_termination_callbacks_and_complete(callbacks);
        return;
      };
      let task = TerminationTask { callbacks, executor, _share: WorkShare::take(&self.reservations) };
      let submitted = self.dispatcher_execution_context.try_execute_termination_task(Box::new(move || task.run()));
      if !submitted {
        self.callbacks_rejected.store(true, Ordering::Release);
        self.wake_waiters();
      }
    } else {
      match self.manual.submit_termination_callbacks(callbacks) {
        | Ok(_) => {},
        | Err(ManualTask::TerminationCallbacks(callbacks)) => {
          self.execute_termination_callbacks_and_complete(callbacks)
        },
        | Err(other) => drop(other),
      }
    }
  }

  /// Runs `callbacks` in reverse registration order, then closes tables,
  /// boundary, and scheduler, and completes `when_terminated` (even if a
  /// callback unwinds on a catcherless host).
  fn execute_termination_callbacks_and_complete(&self, callbacks: DropOneByOne<Vec<SystemTerminationCallback>>) {
    let _deferred = self.enter_deferred_completion();
    let _teardown = self.enter_teardown_context();
    let _finish = FinishTerminationOnDrop { shared: self };
    Executor::run_system_termination_callbacks(self, callbacks);
  }

  /// Completes normal system termination after the termination callbacks have
  /// run (or unwound): closes routes/tables/boundary, stops the scheduler,
  /// completes `when_terminated`, and drops any `self_keep_alive` handle.
  fn finish_after_termination_callbacks(&self) {
    let complete_guard = CompleteTerminationOnDrop { shared: self, complete_future: self.bubble_walker.has_ended() };
    let scheduler_guard = StopSchedulerOnDrop { shared: self };
    self.cleanup_tables_and_boundary();
    drop(scheduler_guard);
    drop(complete_guard);
  }

  /// Records that nobody can use the system any more, because its last handle
  /// is dropped.
  ///
  /// A failure of `/` leaves termination open. Once every guardian has finished
  /// and the system is abandoned, forced release frees its resources without
  /// running termination callbacks or completing `when_terminated`.
  pub(crate) fn abandon(&self) {
    self.inner.with(|s| {
      s.abandoned = true;
    });
    self.release_abandoned_dead_end();
  }

  /// A caller waiting for the end handles refused callbacks in `EndWait::settle`.
  /// Only a system holding itself for background termination needs to release
  /// itself on refusal. A failed root needs release even to end the wait.
  pub(crate) fn release_abandoned_dead_end(&self) {
    if self.is_terminated() || !self.all_guardians_inactive() {
      return;
    }
    let failed = self.bubble_walker.has_failed();
    let rejected = self.callbacks_rejected.load(Ordering::Acquire);
    if self.inner.with(|s| s.abandoned && (failed || (rejected && s.self_keep_alive.is_some()))) {
      self.force_release();
    }
  }

  /// Forcibly closes and releases every actor, mailbox, timer, boundary,
  /// scheduler, pool, and keep-alive handle without running pending termination
  /// callbacks or completing `when_terminated` (design §4.11).
  pub(crate) fn force_release(&self) {
    let _teardown = self.enter_teardown_context();
    let callbacks = self.inner.with(|s| s.system_termination_callbacks.close_and_take()).unwrap_or_default();
    execution_host::settle_unwind(
      || Self::drop_in_order(callbacks),
      || execution_host::ignore_unwind(|| self.close_forcibly()),
    );
    self.close_forcibly();
  }

  /// Drops `values` in order. When the drop of one unwinds, the others are dropped before the
  /// panic goes on.
  fn drop_in_order<T>(values: DropOneByOne<Vec<T>>) {
    for value in values {
      drop(value);
    }
  }

  fn close_forcibly(&self) {
    // A forced close ends `/` too. After an ordinary end, or a failure of `/`,
    // the bubble walker has decided already and keeps its state.
    // Only the callbacks' task completes `when_terminated`. Once the default dispatcher
    // has refused it, nothing does (`ActorSystem.scala:1335-1342`,
    // `Dispatcher.scala:103-118`).
    self.bubble_walker.mark_forced_close();
    let complete_future = self.bubble_walker.has_ended() && !self.callbacks_rejected.load(Ordering::Acquire);
    let release_guard = ForceReleaseOnDrop { shared: self, complete_future };
    let scheduler_guard = StopSchedulerOnDrop { shared: self };
    self.cleanup_tables_and_boundary();
    drop(scheduler_guard);
    drop(release_guard);
  }

  /// Publishes the provider shutdown notice when `/` stops a failing child
  /// guardian (`ActorRefProvider.scala:525-529`).
  fn publish_guardian_shutdown_notice(&self, failure: &Failure) {
    self.log_error_of_provider(|| {
      let mut first = Error::with_cause_name(
        failure.cause_name,
        "LocalActorRefProvider".to_string(),
        ACTOR_LOG_CLASS,
        "guardian failed, shutting down system",
      );
      if let Some(cause) = failure.logged_value() {
        first = first.with_captured_cause_of(failure.kind.to_domain(), cause);
      }
      first.with_nested_cause(Self::nested_cause(failure))
    });
  }

  /// Creates a selection for the string `path`, resolving a relative path
  /// from `lookup_root`.
  ///
  /// Mirrors `ActorRefFactory.actorSelection(path: String)`
  /// (`ActorRefProvider.scala:262-271`): a relative path with no elements
  /// selects dead letters, one starting with `/` (and the empty string,
  /// whose only element is empty) is anchored at the root guardian, any other
  /// relative path at `lookup_root`, and an absolute path at the root
  /// guardian of its address. A string that is neither selects dead letters.
  pub(crate) fn actor_selection_from_string(&self, lookup_root: &ActorRef, path: &str) -> ActorSelection {
    if let Some(elements) = RelativeActorPath::try_apply(path) {
      let (anchor, selected) = match elements.split_first() {
        | None => (SelectionAnchor::for_relative(false, false), Vec::new()),
        | Some((head, tail)) if head.is_empty() => (SelectionAnchor::for_relative(true, true), tail.to_vec()),
        | Some(_) => (SelectionAnchor::for_relative(true, false), elements),
      };
      return self.anchored_selection(self.resolve_selection_anchor(anchor, lookup_root), selected);
    }
    match ActorPathExtractor::try_apply(path) {
      | Some((address, elements)) => self.anchored_selection(self.provider.root_guardian_at(&address), elements),
      | None => {
        let anchor = SelectionAnchor::for_unparseable();
        self.anchored_selection(self.resolve_selection_anchor(anchor, lookup_root), Vec::new())
      },
    }
  }

  /// Returns the root guardian when `address` is that of this system, and the dead letters otherwise, as
  /// `LocalActorRefProvider.rootGuardianAt` does (`ActorRefProvider.scala:561-563`).
  pub(crate) fn local_root_guardian_at(&self, address: &Address) -> ActorRef {
    let anchor = SelectionAnchor::for_address_match(address == self.root.root().address());
    self.resolve_selection_anchor(anchor, &self.root_guardian)
  }

  fn resolve_selection_anchor(&self, anchor: SelectionAnchor, lookup_root: &ActorRef) -> ActorRef {
    match anchor {
      | SelectionAnchor::RootGuardian => self.root_guardian.clone(),
      | SelectionAnchor::LookupRoot => lookup_root.clone(),
      | SelectionAnchor::DeadLetters => self.dead_letters.as_ref().clone(),
    }
  }

  /// Creates a selection of `elements` below `anchor`, dropping the empty
  /// elements as `ActorSelection.apply(anchorRef, elements)` does, so a
  /// trailing `/` selects and compares as the path without it.
  pub(crate) fn anchored_selection(&self, anchor: ActorRef, mut elements: Vec<String>) -> ActorSelection {
    elements.retain(|element| !element.is_empty());
    ActorSelection::new(
      self.boundary_gate(),
      self.dead_letters.as_ref().clone(),
      anchor,
      ActorPath::new(self.root.root().clone(), elements),
      Arc::downgrade(&self.tree),
    )
  }

  /// Returns where a mailbox of the default dispatcher runs: its shared pool
  /// slot, a newly created dedicated pinned slot when the resolved default
  /// dispatcher is `Pinned` (#1566), or `None` when a caller drives it by hand.
  /// The deadline of its runs comes along.
  pub(super) fn default_place(&self) -> (Option<PoolPlace>, Option<ThroughputDeadline>) {
    let planned = self.inner.with(|s| match self.lookup_dispatcher_in(s, None) {
      | DispatcherLookup::Configured(ConfiguredDispatcher { id: terminal, .. }) => {
        let pool_slot = s.place_of(terminal).map(|(slot, throughput)| (slot, throughput, false));
        let kind = s.dispatchers.kind_of(terminal);
        let pinned = if pool_slot.is_none() { self.pinned_configurator_in(s, terminal, false, kind)? } else { None };
        Ok((pool_slot, pinned, resolve_throughput_deadline(self, s, terminal)))
      },
      | _ => Ok((None, None, None)),
    });
    let (pool_slot, pinned, deadline) = planned.unwrap_or_else(|error: String| panic!("{error}"));
    match DefaultDispatcherPolicy::actor_placement(pool_slot.is_some(), pinned.is_some()) {
      | ActorExecutorPlacement::SharedPoolSlot => (pool_slot, deadline),
      | ActorExecutorPlacement::DedicatedPinnedExecutor => {
        let place = self
          .manual
          .pool()
          .zip(pinned)
          .map(|(pool, pinned)| (pool.add_dispatcher(self.make_pinned(pinned)), Throughput::new(u32::MAX), true));
        (place, None)
      },
      | ActorExecutorPlacement::Manual => (None, deadline),
    }
  }

  /// Takes the `ctdLock` of `mailbox` for a caller that is about to take the
  /// actor's cell without a reserved run, so that no run of another thread
  /// meets the empty slot. Returns `None` while another thread holds the lock.
  #[cfg(feature = "test-support")]
  fn try_lock_calling_thread<'a>(&self, mailbox: &'a Mailbox<ActorCell>) -> Option<CtdLockGuard<'a>> {
    let context = self.effective_context_key();
    if !mailbox.runs_on_calling_thread() || mailbox.ctd_lock.is_held_by(context) {
      return Some(CtdLockGuard { mailbox, context: None });
    }
    mailbox.ctd_lock.try_acquire(context).then(|| CtdLockGuard { mailbox, context: Some(context) })
  }

  /// Like [`try_lock_calling_thread`](Self::try_lock_calling_thread), but waits
  /// for another thread's run to end, as a sender does
  /// (`CallingThreadDispatcher.scala:310-336`).
  #[cfg(feature = "test-support")]
  fn lock_calling_thread<'a>(&self, mailbox: &'a Mailbox<ActorCell>) -> CtdLockGuard<'a> {
    loop {
      if let Some(guard) = self.try_lock_calling_thread(mailbox) {
        return guard;
      }
      mailbox.ctd_lock.wait_for_release(self.effective_context_key());
    }
  }

  /// Runs `target`'s behaviour once with `message`, outside its mailbox. Until the behaviour takes it,
  /// `message` keeps the panic of its drop inside, so that a call that fails ends no process.
  #[cfg(feature = "test-support")]
  pub(crate) fn receive_directly(
    &self,
    target: &ActorRef,
    message: DropOneByOne<Option<Message>>,
    sender: ActorRef,
  ) -> RunOutcome {
    assert!(!self.is_terminated(), "underlying actor is terminated");
    self.receive_directly_in_run(target, message, sender)
  }

  /// Hands `message` to the actor of `target` on the calling thread, counted
  /// as a run so that a run nested in its `receive` leaves the end of the
  /// system to this call.
  #[cfg(feature = "test-support")]
  fn receive_directly_in_run(
    &self,
    target: &ActorRef,
    message: DropOneByOne<Option<Message>>,
    sender: ActorRef,
  ) -> RunOutcome {
    let mailbox = self.mailbox_of(target);
    let ctd_guard = mailbox.as_ref().map(|mailbox| self.lock_calling_thread(mailbox));
    // Read under the lock: the run waited for may have stopped the actor.
    assert!(!self.is_actor_terminated(target), "underlying actor is terminated");
    let (Some(mailbox), Some(ctd_guard)) = (&mailbox, ctd_guard) else {
      panic!("cannot receive directly while the actor cell is outside its mailbox");
    };
    let Some(cell) = TakenCell::take(mailbox) else {
      panic!("cannot receive directly while the actor cell is outside its mailbox");
    };
    self.receive_taken(target, mailbox, ctd_guard, cell, message, sender)
  }

  /// Takes an existing instance while its mailbox is suspended. This includes
  /// a stop or restart waiting for children. The normal mailbox turn keeps
  /// ownership of a cell that cannot take a direct call.
  #[cfg(feature = "test-support")]
  fn take_suspended_cell<'a>(&self, mailbox: &'a Mailbox<ActorCell>) -> Option<(CtdLockGuard<'a>, TakenCell<'a>)> {
    if !mailbox.is_suspended() || mailbox.cell_is_created() != Some(true) {
      return None;
    }
    let ctd_guard = self.try_lock_calling_thread(mailbox)?;
    let taken = TakenCell::take(mailbox)?;
    if mailbox.is_suspended() && taken.cell.is_created() {
      return Some((ctd_guard, taken));
    }
    // The cell is back before the lock is free: a sender that gets the lock
    // runs the mailbox at once.
    drop(taken);
    drop(ctd_guard);
    None
  }

  /// Runs the behaviour of the taken `cell` once with `message`, puts the cell
  /// back, and releases `ctd_guard`, under which the cell was taken. A failure
  /// is returned instead of reaching the supervisor.
  #[cfg(feature = "test-support")]
  fn receive_taken(
    &self,
    target: &ActorRef,
    mailbox: &Arc<Mailbox<ActorCell>>,
    ctd_guard: CtdLockGuard<'_>,
    taken: TakenCell<'_>,
    mut message: DropOneByOne<Option<Message>>,
    sender: ActorRef,
  ) -> RunOutcome {
    let fatal = FatalTerminateOnUnwind::new(self);
    // The cell is back before an unwind requests the end, as after a run.
    let mut taken = taken;
    let cell = &mut taken.cell;
    if !cell.is_created() {
      self.handle_create(cell, mailbox, None);
      if !cell.is_created() {
        drop(taken);
        drop(ctd_guard);
        fatal.disarm();
        self.finish_run();
        return RunOutcome::Failed {
          message: Some("the actor failed to start".to_string()),
          cause_type: any::type_name::<ActorInitializationError>(),
          payload: None,
        };
      }
    }
    let catcher = self.raw_failure_catcher();
    let message = message.take().expect("only the behaviour takes the message");
    let outcome = match cell.receive(self, message, None, sender, catcher, Some(&self.failure_descriptions)) {
      | Some(failure) => match *failure {
        | (HookOutcome::Failed(_), Some(exception), _) => RunOutcome::Failed {
          message: Some(String::from(exception.message())),
          cause_type: any::type_name::<DeathPactError>(),
          payload: Some(Box::new(exception)),
        },
        | (outcome, ..) => outcome.into_run_outcome(),
      },
      | None => RunOutcome::Completed,
    };
    // A direct call on a suspended instance leaves supervision and
    // child termination messages queued for the actor's mailbox turn.
    let kind = cell.handle().and_then(ActorHandle::dispatcher_kind);
    let run_calling_thread =
      kind == Some(DispatcherKind::CallingThread) && !mailbox.is_suspended() && !self.is_waiting(target);
    if run_calling_thread {
      let mut env = self;
      mailbox.process_all_system_messages(cell, &mut env);
    }
    drop(taken);
    drop(ctd_guard);
    if run_calling_thread {
      Mailbox::schedule(mailbox);
    }
    fatal.disarm();
    self.finish_run();
    outcome
  }

  /// Reads `target`'s retained instance into its handle while the actor
  /// waits for its parent's decision on a failure, as Pekko's
  /// `underlyingActor` returns the failed instance without a turn of
  /// the parent. Two more held instances are read the same way: an
  /// actor below a failed ancestor that waits for a decision, which the
  /// ancestor's failure suspends with the whole subtree, and a suspended
  /// actor whose restart failed fatally, which keeps the fresh instance.
  /// Answers `true` only when it wrote the handle, and `false`, reading
  /// nothing, when neither the actor nor an ancestor awaits a decision,
  /// the actor has no instance or no test handle, or a run has its cell
  /// out; the caller then reads through a probe. The read sends no probe, fires no timer
  /// and leaves the receive timeout deadline alone.
  #[cfg(feature = "test-support")]
  pub(crate) fn read_failed_directly(&self, target: &ActorRef) -> bool {
    let Some(mailbox) = self.mailbox_of(target) else {
      return false;
    };
    let Some((own, parent)) = mailbox.cell_failure_decision() else {
      return false;
    };
    // A failure suspends the whole subtree below the failed actor and keeps
    // its instances until the decision. The ancestors' cells are read
    // outside this actor's gate lock.
    let parent_held = || self.ancestor_awaits_failure_decision(parent.clone());
    if !own && !parent_held() {
      return false;
    }
    let Some(_ctd_guard) = self.try_lock_calling_thread(&mailbox) else {
      return false;
    };
    // The gate is read again on the taken cell: a run may have handled
    // the decision between the two locks.
    let fatal = FatalTerminateOnUnwind::new(self);
    let Some(taken) = TakenCell::take(&mailbox) else {
      fatal.disarm();
      return false;
    };
    let cell = &taken.cell;
    let held = mailbox.awaits_failure_decision(cell) || (cell.is_created() && parent_held());
    let handle = cell.handle().filter(|_| held);
    if let Some(handle) = handle {
      let snapshot = self.caught_probe_snapshot(cell);
      handle.note_read(snapshot, self.receive_timeout_setting(target.key()));
    }
    let was_read = handle.is_some();
    drop(taken);
    fatal.disarm();
    was_read
  }

  /// Returns whether the nearest ancestor from `parent` upwards that has
  /// recorded a failure waits for its own parent's decision with its
  /// instance in place, not for children it stops. An ancestor whose
  /// cell a run has out ends the search with `false`.
  #[cfg(feature = "test-support")]
  fn ancestor_awaits_failure_decision(&self, parent: Option<ActorRef>) -> bool {
    let mut next = parent;
    while let Some(actor) = next {
      let Some(mailbox) = self.mailbox_of(&actor) else {
        return false;
      };
      let Some((failed, parent)) = mailbox.cell_failure_decision() else {
        return false;
      };
      if failed {
        return !self.is_waiting(&actor);
      }
      next = parent;
    }
    false
  }

  /// Runs one synchronous `set_state` request on `target` and settles
  /// its result in this borrow.
  #[cfg(feature = "test-support")]
  pub(crate) fn receive_sync_set_state(
    &self,
    target: &ActorRef,
    ack: &portable_atomic::AtomicBool,
    message: Message,
    reply: Arc<LockCell<SyncSetStateReply>>,
  ) -> Result<Option<Duration>, String> {
    if self.is_actor_terminated(target) {
      return Err(String::from("underlying actor is terminated"));
    }
    if !ack.load(portable_atomic::Ordering::Acquire) {
      return Err(String::from("the machine did not acknowledge what was sent before this call"));
    }
    let sender = self.dead_letters();
    let sync_frame = self.enter_sync_frame(target.key());
    let outcome = self.receive_directly(target, DropOneByOne(Some(message)), sender);
    self.settle_sync_set_state(target, sync_frame, outcome, &reply)
  }

  /// Runs `set_state` on the suspended machine's retained instance, as
  /// Pekko's `TestFSMRef.setState` applies it on `underlyingActor`. A failure
  /// goes to the caller. Returns the untouched request when there is no
  /// suspended instance available, so the caller can use the mailbox probe.
  #[cfg(feature = "test-support")]
  pub(crate) fn receive_sync_set_state_on_suspended(
    &self,
    target: &ActorRef,
    message: Message,
    reply: Arc<LockCell<SyncSetStateReply>>,
  ) -> Result<Result<Option<Duration>, String>, Message> {
    if self.is_actor_terminated(target) {
      return Ok(Err(String::from("underlying actor is terminated")));
    }
    let Some(mailbox) = self.mailbox_of(target) else {
      return Err(message);
    };
    let Some((ctd_guard, cell)) = self.take_suspended_cell(&mailbox) else {
      return Err(message);
    };
    let sender = self.dead_letters();
    let sync_frame = self.enter_sync_frame(target.key());
    let outcome = self.receive_taken(target, &mailbox, ctd_guard, cell, DropOneByOne(Some(message)), sender);
    Ok(self.settle_sync_set_state(target, sync_frame, outcome, &reply))
  }

  /// Settles a synchronous `set_state` request from its run's outcome,
  /// its frame and its own reply slot.
  #[cfg(feature = "test-support")]
  fn settle_sync_set_state(
    &self,
    target: &ActorRef,
    sync_frame: SyncFrameGuard<'_>,
    outcome: RunOutcome,
    reply: &LockCell<SyncSetStateReply>,
  ) -> Result<Option<Duration>, String> {
    let frame_stopped = sync_frame.finish();
    if let RunOutcome::Failed { message, payload, .. } = outcome {
      // The caller gets the text.
      drop(DropOneByOne(payload));
      return Err(message.unwrap_or_default());
    }
    let reply = reply.with(|reply| reply.clone());
    match reply {
      | SyncSetStateReply::Failed(message) => Err(message),
      // Pekko's setState with an explicit stop reason returns normally.
      | SyncSetStateReply::Stopped => Ok(None),
      | _ if frame_stopped || self.is_actor_terminated(target) => Err(String::from("underlying actor is terminated")),
      | SyncSetStateReply::Processed(over) => Ok(over),
      | SyncSetStateReply::Unprocessed => Err(String::from("the machine did not carry out the synchronous set_state")),
    }
  }

  /// Marks the start of one synchronous `set_state` frame for `target`.
  #[cfg(feature = "test-support")]
  fn enter_sync_frame(&self, target: ActorKey) -> SyncFrameGuard<'_> {
    let id = self.inner.with(|s| {
      s.sync_frame_seq = s.sync_frame_seq.wrapping_add(1);
      let id = s.sync_frame_seq;
      s.sync_frames.push(SyncFrameEntry { id, target, stopped: false });
      self.active_sync_frames.fetch_add(1, Ordering::AcqRel);
      id
    });
    SyncFrameGuard { shared: self, id, finished: false }
  }

  /// Returns whether `target` currently runs a frame (`TestActorRef` creation
  /// check).
  #[cfg(feature = "test-support")]
  pub(super) fn is_running_actor(&self, target: &ActorRef) -> bool {
    self.is_local(target)
      && target
        .actor_node()
        .is_some_and(|node| node.is_active() && node.activity().is_some_and(|activity| activity.runs_frame()))
  }

  /// Handles a system message in the run of `cell` (Pekko's
  /// `ActorCell.systemInvoke`). What the handling of one panics with fails the actor alone
  /// (`ActorCell.scala:541-544`).
  fn system_invoke(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, message: SystemMessage) {
    let mut next = Some(message);
    let mut queue = DropOneByOne(VecDeque::new());
    while let Some(message) = next.take().or_else(|| queue.pop_front()) {
      if Self::should_stash(cell, mailbox, &message) {
        cell.push_system_stash(message);
        continue;
      }
      // Only this loop sets messages aside for `cell`, so a cell that has
      // none before a message has none after it.
      let before = cell.has_system_stash().then(|| Self::stash_level(cell, mailbox));
      self.handle_system_catching(cell, mailbox, message);
      if queue.is_empty() && before.is_none() {
        return;
      }
      if !self.has_entry(&cell.self_ref()) {
        // The actor has finished: what it had set aside dies with its
        // cell (Pekko's `clearFieldsForTermination` calls `unstashAll()`
        // and discards the result at `ActorCell.scala:742`). The rest of
        // the local replay queue still goes to dead letters, as Pekko's
        // `invokeAll` sends the remaining `todo` through
        // `sendAllToDeadLetters` (`ActorCell.scala:506-513, 550`).
        self.send_all_system_to_dead_letters(queue);
        return;
      }
      if before.is_some_and(|before| Self::stash_level(cell, mailbox).is_below(before)) {
        let mut stashed = cell.drain_system_stash();
        while let Some(message) = stashed.pop_back() {
          queue.push_front(message);
        }
      }
    }
  }

  /// Returns how much of its system queue `cell` must set aside.
  fn stash_level(cell: &ActorCell, mailbox: &Mailbox<ActorCell>) -> SystemStashLevel {
    let waits = cell.self_ref().children_hub().is_some_and(|hub| hub.waits_for_children());
    SystemStashLevel::new(waits, mailbox.is_suspended())
  }

  /// Returns whether `message` is set aside in the state `cell` is in. The
  /// state is read only for a kind that some state sets aside.
  fn should_stash(cell: &ActorCell, mailbox: &Mailbox<ActorCell>, message: &SystemMessage) -> bool {
    let kind = message.closed_kind();
    SystemStashLevel::can_stash(kind) && Self::stash_level(cell, mailbox).should_stash(kind)
  }

  /// Handles `message`, and fails the actor with what that panics with. Without a failure
  /// catcher the kernel cannot catch, and the panic leaves the run.
  fn handle_system_catching(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, message: SystemMessage) {
    let Some(catcher) = self.failure_catcher() else {
      return self.handle_system(cell, mailbox, message);
    };
    let mut message = Some(message);
    let handled = catcher.run(&mut || {
      if let Some(message) = message.take() {
        self.handle_system(cell, mailbox, message);
      }
    });
    match handled {
      | RunOutcome::Completed => {},
      | RunOutcome::Failed { payload: Some(payload), .. } => self.fail_with_panic(cell, mailbox, payload),
      // A catcher that keeps no payload still gives its name and its text.
      | RunOutcome::Failed { message, cause_type, payload: None } => {
        self.fail_with_cause(cell, mailbox, (cause_type, message, None));
      },
    }
  }

  /// Handles one system message that the run of `cell` takes.
  fn handle_system(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, message: SystemMessage) {
    match message {
      | SystemMessage::Create { failure } => self.handle_create(cell, mailbox, failure),
      | SystemMessage::Suspend => self.fault_suspend(cell, mailbox),
      | SystemMessage::Resume { cause } => self.fault_resume(cell, mailbox, cause),
      | SystemMessage::Recreate { cause } => self.fault_recreate(cell, mailbox, cause),
      | SystemMessage::Failed { failure, uid } => self.handle_failed(cell, mailbox, *failure, uid),
      | SystemMessage::Terminate => self.handle_terminate(cell, mailbox),
      | SystemMessage::Supervise { child, .. } => self.handle_supervise(cell, mailbox, &child),
      | SystemMessage::Watch { watchee, watcher } => self.add_watcher(cell, mailbox, watchee, watcher),
      | SystemMessage::Unwatch { watchee, watcher } => self.rem_watcher(cell, watchee, watcher),
      | SystemMessage::DeathWatchNotification { actor, existence_confirmed, address_terminated } => {
        self.watched_actor_terminated(cell, mailbox, actor, existence_confirmed, address_terminated);
      },
    }
  }

  /// Releases an actor whose startup was rejected (router head during
  /// `context.actor_of` or unparented test actor whose dispatcher rejected
  /// attachment), closing its already-started mailbox, dropping any queued
  /// manual runs, freeing its parent reservation if any, and pruning
  /// `orphaned_stopping` (`ActorRefProvider.scala:752-762`,
  /// `dungeon/Children.scala:322-335`).
  ///
  /// `name` is the reservation of a head that its parent has not noted. The name of the head is
  /// free once its recipe is gone, also when code of the user unwinds: somebody else can create
  /// an actor under it at once (#2480). The parent is told behind that, as it would take the
  /// head for its child while the name is reserved.
  ///
  /// The routees that have started go on without a registered parent, whichever part of
  /// the start failed (`RoutedActorCell.scala:114-130`, #2651, #3031).
  pub(super) fn abort_rejected_router_head(
    &self,
    head: &ActorRef,
    parent: Option<&ActorRef>,
    name: Option<ReservedName>,
  ) {
    if !self.is_local(head) {
      return;
    }
    let Some(node) = head.actor_node() else {
      return;
    };
    if !node.claim_inactive() {
      return;
    }
    // Keep `orphaned_stopping` pruning unwind-safe once `claim_inactive` succeeds.
    let active_guard = OrphanedStoppingGuard { shared: self, key: head.key() };
    let Some(mailbox) = head.mailbox_endpoint() else {
      drop(active_guard);
      return;
    };
    // Before the mailbox closes: a routee may end at any time from now on.
    node.mark_start_refused();
    drop(node.take_deferred_pool());
    head.clear_routed_routees();
    let parent = parent.unwrap_or_else(|| self.user_guardian());
    let name = Cell::new(name);
    let finish_rejected_head = || {
      drop(name.take());
      self.child_ended_under(parent, head);
      self.supervise_unregistered_child(parent, head);
      let (children, leftover_fn_refs, deferred) = node.children().clear_on_terminate();
      self.leave_children_of_refused_head(children, leftover_fn_refs);
      deferred
    };
    let drain = execution_host::settle_unwind(
      || {
        // Before the function references stop: a watcher they tell may unwind, which must
        // not leave the mailbox open.
        let mut drain = self.close_mailbox_of_aborted(head, mailbox);
        let runs = self.manual.take_runs_of(mailbox);
        drop(runs);
        self.close_and_stop_function_refs_of(head);
        // The cell that never ran is let go with the watches of its routees, which are not
        // taken back (`RoutedActorCell.scala:114-130`).
        if let Some(cell) = drain.cell.take() {
          #[cfg(feature = "test-support")]
          if let Some(handle) = cell.handle() {
            handle.mark_terminated();
          }
          drop(cell);
        }
        drain
      },
      || execution_host::ignore_unwind(|| drop(finish_rejected_head())),
    );
    let deferred = finish_rejected_head();
    for message in drain.system.into_iter().filter(|message| !matches!(message, SystemMessage::Create { .. })) {
      self.route_drained_system_message(message, head.clone());
    }
    Self::wake_teammate(mailbox);
    self.publish_envelopes_to_dead_letters(drain.messages, head, Refusal::Closed);
    self.run_termination_callbacks(head);
    drop(active_guard);
    drop(deferred);
  }

  /// Closes the mailbox of `actor`, which never starts. The queue or the interceptor of the
  /// user may unwind out of the close. Nobody comes back to `actor` after that, so its
  /// function references stop here, and the panic of the close goes on.
  fn close_mailbox_of_aborted(&self, actor: &ActorRef, mailbox: &Mailbox<ActorCell>) -> CloseDrain<ActorCell> {
    execution_host::settle_unwind(
      || mailbox.close(),
      || execution_host::ignore_unwind(|| self.close_and_stop_function_refs_of(actor)),
    )
  }

  /// Lets a router head that has started go on without a registered parent, and frees
  /// its name for `parent`.
  ///
  /// `replaceWith` swaps the started cell in although a message it hands over throws
  /// (`RepointableActorRef.scala:129-131, 224-250`). `context.actorOf` only wraps the
  /// failure and frees the name (`ActorRefProvider.scala:752-762`,
  /// `dungeon/Children.scala:330-338`), so nobody stops the head (#3056). `stop_all` still
  /// closes it on shutdown.
  pub(super) fn leave_started_router_head(&self, head: &ActorRef, parent: Option<&ActorRef>) {
    let parent = parent.unwrap_or_else(|| self.user_guardian());
    // The head runs, so it may end at any moment: whoever comes last prunes the record.
    self.inner.with(|s| self.record_orphaned_stopping_in(s, head));
    self.child_ended_under(parent, head);
    Self::leave_running_without_parent(head);
    // An end of the system closes the routes before it takes `orphaned_stopping`. So it either
    // finds the head that was recorded above, or is seen here (#3144).
    if self.is_terminated() {
      self.close_left_behind_end(slice::from_ref(head));
    } else if !self.has_entry(head) {
      self.prune_orphaned_stopping(head.key());
    }
    self.supervise_unregistered_child(parent, head);
  }

  /// Gives `parent` the `Supervise` of `child`, which it no longer holds, so that it
  /// publishes `received Supervise from unregistered child ...` (`ActorCell.scala:712-727`,
  /// #2651).
  ///
  /// `RepointableActorRef.initialize` sends `Supervise` before `point`
  /// (`RepointableActorRef.scala:100-101`). `queue_create` leaves that message out for an
  /// open parent without debug-lifecycle.
  fn supervise_unregistered_child(&self, parent: &ActorRef, child: &ActorRef) {
    if parent.mailbox_endpoint().is_some() && !self.is_debug_lifecycle() && !parent.mailbox_is_closed() {
      self.send_system(parent, SystemMessage::Supervise { child: child.clone(), is_async: true });
    }
  }

  /// Releases a child that never starts: its parent has stopped, or its start
  /// panicked before its parent supervised it.
  pub(super) fn abort_unstarted_child(&self, child: &ActorRef) {
    if !self.is_local(child) {
      return;
    }
    let Some(node) = child.actor_node() else {
      return;
    };
    let Some(mailbox) = child.mailbox_endpoint() else {
      return;
    };
    if mailbox.is_started() || !node.claim_inactive() {
      return;
    }
    // Keep `orphaned_stopping` pruning unwind-safe once `claim_inactive` succeeds.
    let active_guard = OrphanedStoppingGuard { shared: self, key: child.key() };
    drop(node.take_deferred_pool());
    let mut drain = self.close_mailbox_of_aborted(child, mailbox);
    // A router has held what it was sent, and nobody starts it any more (#4034).
    drain.messages.extend(child.take_held());
    let parent = drain.cell.as_ref().and_then(|cell| cell.parent()).unwrap_or_else(|| self.user_guardian().clone());
    let finish_aborted_child = || {
      let removed =
        if self.owns(&parent) { parent.children_hub().and_then(|hub| hub.remove_child(child)) } else { None };
      let parent_leftovers = if let Some((record, ended, leftovers)) = removed {
        drop(record);
        self.drop_values(&parent, Leftover::of_wait(ended));
        leftovers
      } else {
        Vec::new()
      };
      child.clear_routed_routees();
      // Nobody can register a function reference or child any more once the hub
      // closes here. Handle both started and unstarted children before any user
      // callbacks run so an unwind cannot leave open `Mailbox <-> ActorCell`
      // cycles.
      // Only a pool head has started children before its own start: its routees.
      let (children, leftover_fn_refs, deferred) = node.children().clear_on_terminate();
      self.leave_children_of_refused_head(children, leftover_fn_refs);
      if !parent_leftovers.is_empty() {
        self.teardown_leftover_children(parent_leftovers, Vec::new());
      }
      deferred
    };
    // Unwatch and drop the unstarted cell (including its `Props` captures)
    // before removing the child from `parent`'s container so name reuse never
    // races with `Props` drop (#2480).
    execution_host::settle_unwind(
      || {
        if let Some(mut cell) = drain.cell.take() {
          self.unwatch_watched_actors(&mut cell);
          drop(cell);
        }
      },
      || {
        execution_host::ignore_unwind(|| {
          let deferred = finish_aborted_child();
          drop(deferred);
        });
      },
    );
    let deferred = finish_aborted_child();
    // A start that panicked has left its `Create`, which nobody has sent.
    for message in drain.system.into_iter().filter(|message| !matches!(message, SystemMessage::Create { .. })) {
      self.route_drained_system_message(message, child.clone());
    }
    Self::wake_teammate(mailbox);
    self.publish_envelopes_to_dead_letters(drain.messages, child, Refusal::Closed);
    self.run_termination_callbacks(child);
    drop(active_guard);
    drop(deferred);
  }

  /// Tears down any leftover children and function references cleared out of a
  /// parent's `ChildrenHub`, and stops the started children.
  fn teardown_leftover_children(&self, children: Vec<ActorRef>, fn_refs: Vec<ActorRef>) {
    for child in self.release_leftover_children(children, &fn_refs) {
      self.stop(&child);
    }
  }

  /// Leaves the children of a router head whose own start was refused: its routees.
  /// No guardian waits for them, and `stop_all` still closes them on shutdown.
  ///
  /// `RoutedActorCell.start` stops neither the routees that have started nor the one
  /// that did not (`RoutedActorCell.scala:114-130`). Every other parent stops its
  /// children (`dungeon/FaultHandling.scala:188`, `dungeon/Children.scala:132-146`).
  fn leave_children_of_refused_head(&self, children: Vec<ActorRef>, fn_refs: Vec<ActorRef>) {
    for child in self.release_leftover_children(children, &fn_refs) {
      Self::leave_running_without_parent(&child);
    }
  }

  /// Closes `left` and what is below them, as the end of the system does with every actor it
  /// finds. That end may have passed before they were recorded. It runs nobody any more, so a
  /// stop would not reach them.
  ///
  /// Everything else is the business of that end, which may still go on: an actor has one
  /// closer, whoever takes it out of its node first.
  fn close_left_behind_end(&self, left: &[ActorRef]) {
    let (actors, fn_refs, deferred) = Self::drain_trees(left.to_vec(), &self.dead_letters);
    let mut watches = WatchesOnUnwind::new(self, &fn_refs);
    let open_mailboxes = RestOnUnwind::mailboxes(&actors);
    left.iter().for_each(|child| self.prune_orphaned_stopping(child.key()));
    Self::close_function_refs_for_stop_all(&fn_refs);
    let dropped_watchers = watches.take_from_functions();
    let held = Self::close_actor_mailboxes_for_stop_all(open_mailboxes);
    drop(dropped_watchers);
    watches.release_non_cell_watches();
    drop(watches);
    drop(held);
    drop(deferred);
  }

  /// Records `children`, which no parent holds any more, in `orphaned_stopping` before any
  /// callback runs, stops `fn_refs`, leaves a child whose start was refused as it is and
  /// aborts one that never starts. Returns the children that have started and go on.
  ///
  /// Behind an end of the system nobody goes on: all of them are closed here.
  fn release_leftover_children(&self, mut children: Vec<ActorRef>, fn_refs: &[ActorRef]) -> Vec<ActorRef> {
    children.retain(|child| self.is_local(child));
    if !children.is_empty() {
      self.inner.with(|s| children.iter().for_each(|child| self.record_orphaned_stopping_in(s, child)));
      // An end of the system closes the routes before it takes `orphaned_stopping`. So it
      // either finds the children that were recorded above, or is seen here (#3144, #3148).
      if self.is_terminated() {
        self.close_left_behind_end(&children);
        children.clear();
      }
    }
    let (started, unstarted): (Vec<_>, Vec<_>) = children.into_iter().partition(Self::has_started);
    for reference in fn_refs {
      self.stop_function_ref(reference);
    }
    for child in &unstarted {
      if Self::is_start_refused(child) {
        Self::leave_running_without_parent(child);
      } else {
        self.abort_unstarted_child(child);
      }
    }
    started
  }

  fn is_start_refused(child: &ActorRef) -> bool {
    child.actor_node().is_some_and(|node| node.is_start_refused())
  }

  /// Takes `actor` out of its parent, which waits for it no more.
  ///
  /// A routee that a refused head leaves behind goes on
  /// (`RoutedActorCell.scala:114-130`), and so does a head that had started before its
  /// creation was refused (`RepointableActorRef.scala:224-250`). A child whose start was refused stays
  /// unstarted and keeps what is sent to it: its watchers are not told, nothing
  /// goes to dead letters, and the routees of a refused pool go on
  /// (`RepointableActorRef.scala:129-131`, `dungeon/Children.scala:132-146`,
  /// #2651). `stop_all` closes both through `orphaned_stopping`.
  fn leave_running_without_parent(actor: &ActorRef) {
    if let Some(node) = actor.actor_node() {
      node.mark_detached_unparented();
    }
  }

  /// Records `actor` in `orphaned_stopping` while `SharedTables::inner` is
  /// already held, so `gather_runs` and `stop_all` still discover it and its
  /// descendants even when no parent `ChildrenHub` holds it.
  pub(super) fn record_orphaned_stopping_in(&self, state: &mut ExecutorState, actor: &ActorRef) {
    state.orphaned_stopping.insert(actor.key(), actor.downgrade());
    self.has_orphaned_stopping.store(true, Ordering::Release);
  }

  /// Removes `key` from `orphaned_stopping`, dropping the weak handle outside
  /// `SharedTables::inner`.
  fn prune_orphaned_stopping(&self, key: ActorKey) {
    if !self.has_orphaned_stopping.load(Ordering::Acquire) {
      return;
    }
    let removed = self.inner.with(|s| {
      let removed = s.orphaned_stopping.remove(&key);
      if s.orphaned_stopping.is_empty() {
        self.has_orphaned_stopping.store(false, Ordering::Release);
      }
      removed
    });
    drop(removed);
  }

  /// Finalizes an actor's per-actor node at the end of `finish_terminate` (or
  /// on unwind once its mailbox has closed and its parent may have removed it).
  fn finalize_actor_node(&self, target: &ActorRef) {
    if let Some(node) = self.is_local(target).then(|| target.actor_node()).flatten() {
      let (leftover_children, leftover_fn_refs, deferred) = node.children().clear_on_terminate();
      let active_guard = node.claim_inactive().then(|| OrphanedStoppingGuard { shared: self, key: target.key() });
      drop(node.take_deferred_pool());
      if active_guard.is_none() {
        self.prune_orphaned_stopping(target.key());
      }
      if !leftover_children.is_empty() || !leftover_fn_refs.is_empty() {
        self.teardown_leftover_children(leftover_children, leftover_fn_refs);
      }
      drop(active_guard);
      drop(deferred);
    } else {
      self.prune_orphaned_stopping(target.key());
    }
  }

  /// Hands over an idle actor of the balancing team of `mailbox`, when the
  /// team has a message left that `mailbox` does not take. Returns the refusal
  /// when the executor refused that run twice ([`MailboxRun::hand_over`]).
  fn wake_teammate(mailbox: &Mailbox<ActorCell>) -> Option<SecondRefusal> {
    mailbox.reserve_teammate().and_then(MailboxRun::hand_over)
  }

  /// Handles `Watch` in the run of `cell` (Pekko's `DeathWatch.addWatcher`).
  fn add_watcher(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, watchee: ActorRef, watcher: ActorRef) {
    let self_ref = cell.self_ref();
    let watchee_self = watchee == self_ref;
    let watcher_self = watcher == self_ref;
    if watchee_self && !watcher_self {
      let previous = cell.death_watch_mut().insert_watched_by(watcher.watch_key(), watcher.clone());
      self.maintain_address_terminated(&self_ref, cell.watching().remote_references(), [&watcher]);
      if previous.is_none() && self.is_debug_lifecycle() {
        self.publish_debug(&self_ref, &format!("now watched by {watcher}"));
      }
    } else if !watchee_self && watcher_self {
      self.cell_watch(cell, mailbox, &watchee);
    }
  }

  /// Handles `Unwatch` in the run of `cell` (Pekko's `DeathWatch.remWatcher`).
  fn rem_watcher(&self, cell: &mut ActorCell, watchee: ActorRef, watcher: ActorRef) {
    let self_ref = cell.self_ref();
    let watchee_self = watchee == self_ref;
    let watcher_self = watcher == self_ref;
    if watchee_self && !watcher_self {
      let removed = cell.death_watch_mut().remove_watched_by(&watcher.watch_key());
      self.maintain_address_terminated(&self_ref, cell.watching().remote_references(), [&watcher]);
      if removed.is_some() && self.is_debug_lifecycle() {
        self.publish_debug(&self_ref, &format!("no longer watched by {watcher}"));
      }
    } else if !watchee_self && watcher_self {
      self.remove_watch(Some(cell.watching()), &self_ref, &watchee);
    }
  }

  /// Registers `cell` as a watcher of `watchee` and sends the `Watch`.
  ///
  /// Fails `cell` when it already watches `watchee` with a message of its
  /// own: what Pekko's `checkWatchingSame` throws fails the actor that handles
  /// the `Watch` (`ActorCell.scala:542-543`).
  fn cell_watch(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, watchee: &ActorRef) {
    let self_ref = cell.self_ref();
    let Err(error) = self.register_watch(Some(cell.watching()), &self_ref, watchee, None) else {
      return;
    };
    let error = ActorError::from(error);
    let cause_type = error.cause_type();
    let failure = Failure {
      child: self_ref,
      kind: FailureKind::MessageHandling,
      cause_name: cause_type,
      message: Some(error.to_string()),
      cause_type,
      causes: DropBoth::new(Some(ErrorCause::from_actor_error(error)), None),
      original_actor: None,
      initialization_path: None,
      escalation: false,
    };
    self.handle_invoke_failure(cell, mailbox, failure, &[]);
  }

  /// Makes `watcher`, which watches what is in `watching`, watch `watchee` with `notice`
  /// in place of its `Terminated` if there is one (`dungeon/DeathWatch.scala:36-66`).
  ///
  /// The watch is registered before the `Watch` is sent, so a `watchee` that answers at
  /// once finds it. An actor that has ended has no `watching` any more. It sends its
  /// `Watch` all the same.
  ///
  /// # Errors
  ///
  /// Returns the error of a `watchee` that `watcher` already watches with another notice
  /// (`checkWatchingSame`, `:126-132`). That watch stays.
  pub(crate) fn register_watch(
    &self,
    watching: Option<&Watching>,
    watcher: &ActorRef,
    watchee: &ActorRef,
    notice: Option<&WatchNotice>,
  ) -> Result<(), WatchMessageMismatchError> {
    if watcher == watchee {
      return Ok(());
    }
    let registration =
      watching.map(|watching| watching.register(&*self.locks, watchee, notice.map(WatchNotice::message)));
    if let Some(Registration::Known(previous)) = registration {
      return WatchNotice::check_watching_same(watcher, watchee, previous.as_ref(), notice);
    }
    if let Some(watching) = watching {
      self.maintain_address_terminated(watcher, watching.remote_references(), [watchee]);
    }
    self.send_system_message(watchee, SystemMessage::Watch { watchee: watchee.clone(), watcher: watcher.clone() });
    Ok(())
  }

  /// Makes `watcher`, which watches what is in `watching`, stop watching `watchee`, and
  /// takes back a notice that is still queued (`dungeon/DeathWatch.scala:68-80`).
  ///
  /// The `Unwatch` is sent before the watch goes, as Pekko does it. So a `Watch` that
  /// another thread sends for a new watch comes behind it.
  pub(crate) fn remove_watch(&self, watching: Option<&Watching>, watcher: &ActorRef, watchee: &ActorRef) {
    let key = watchee.watch_key();
    let notice = if watcher != watchee && watching.is_none_or(|watching| watching.contains(&key)) {
      self.send_system_message(watchee, SystemMessage::Unwatch { watchee: watchee.clone(), watcher: watcher.clone() });
      // A run may have made the watch a notice since `contains`.
      watching.and_then(|watching| {
        let (watch, notice) = watching.cancel(&key);
        self.maintain_address_terminated(watcher, watching.remote_references(), [watchee]);
        drop(watch);
        notice
      })
    } else {
      watching.and_then(|watching| watching.take_terminated(&key))
    };
    self.account_for_removed_notice(notice.as_ref());
  }

  /// Calls [`register_watch`](Self::register_watch) for the `Terminated` of `watchee` on
  /// the thread of the caller, whether a run has the cell of `watcher` or not
  /// (`TestActorRef.scala:142`, `RoutedActorCell.scala:69-73`).
  ///
  /// # Errors
  ///
  /// Returns the error of [`register_watch`](Self::register_watch).
  pub(crate) fn watch_directly(&self, watcher: &ActorRef, watchee: &ActorRef) -> Result<(), WatchMessageMismatchError> {
    self.register_watch(Self::activity_of(watcher).as_deref().map(CellActivity::watching), watcher, watchee, None)
  }

  /// Calls [`remove_watch`](Self::remove_watch) on the thread of the caller, whether a run
  /// has the cell of `watcher` or not (`TestActorRef.scala:151`, `RoutedActorCell.scala:82-89`).
  pub(crate) fn unwatch_directly(&self, watcher: &ActorRef, watchee: &ActorRef) {
    self.remove_watch(Self::activity_of(watcher).as_deref().map(CellActivity::watching), watcher, watchee);
  }

  fn activity_of(actor: &ActorRef) -> Option<Arc<CellActivity>> {
    actor.actor_node().and_then(|node| node.activity())
  }

  /// Counts the notice for `key` that `mailbox` took, if `watching` still has it. The end
  /// of the system then waits for it.
  ///
  /// It does not wait for one on the queue of a team. Any member may take that
  /// notice, and one that does not watch the actor drops it
  /// (`DeathWatch.scala:82-95`), so the watcher may never see it.
  fn count_queued_notice(&self, watching: &Watching, mailbox: &Mailbox<ActorCell>, key: &WatchKey) {
    if mailbox.has_team() {
      return;
    }
    // The count goes up first, because an `unwatch` on another thread lowers it as soon as
    // the notice is confirmed.
    self.queued_notices.fetch_add(1, Ordering::Relaxed);
    if !watching.confirm_queued(key) {
      self.subtract_queued_notices(1);
    }
  }

  /// Handles `DeathWatchNotification` while the caller owns the cell.
  /// The current mailbox run can deliver accepted notices. A CallingThread
  /// direct receive schedules them after returning the cell.
  ///
  /// The notice is recorded before the mailbox gets it, unlike in
  /// `DeathWatch.scala:104-112`. Otherwise an `unwatch` on another thread would find
  /// neither the watch nor the notice in between, and the actor would still be told.
  fn watched_actor_terminated(
    &self,
    cell: &mut ActorCell,
    mailbox: &Mailbox<ActorCell>,
    actor: ActorRef,
    existence_confirmed: bool,
    address_terminated: bool,
  ) {
    let self_ref = cell.self_ref();
    let key = actor.watch_key();
    // The end of a child that is not watched asks nothing more (`DeathWatch.scala:104`).
    let is_watched = cell.watching().contains(&key);
    if is_watched && self.is_terminating(&self_ref) {
      drop(cell.watching().remove(&key));
      self.maintain_address_terminated(&self_ref, cell.watching().remote_references(), [&actor]);
    } else if is_watched && cell.watching().begin_termination(key.clone()).is_some() {
      self.maintain_address_terminated(&self_ref, cell.watching().remote_references(), [&actor]);
      let notice = Terminated::new(actor.clone(), existence_confirmed, address_terminated);
      let envelope = Envelope::without_recipient(Message::new(notice), actor.clone());
      let mut queued = false;
      self_ref.catch_send(mailbox, || {
        mailbox.observer.dispatch(&self_ref);
        match mailbox.enqueue(mailbox.addressed(envelope, &self_ref)) {
          | Ok(()) => queued = true,
          | Err(refused) => mailbox.route_refused_all(refused, &self_ref),
        }
        None
      });
      if queued {
        self.count_queued_notice(cell.watching(), mailbox, &key);
        self_ref.catch_send(mailbox, || Self::wake_teammate(mailbox));
      }
    }
    self.handle_child_terminated(cell, mailbox, &actor);
  }

  /// Handles `Create` (Pekko's `ActorCell.create`).
  fn handle_create(
    &self,
    cell: &mut ActorCell,
    mailbox: &Mailbox<ActorCell>,
    failure: Option<ActorInitializationError>,
  ) {
    if let Some(failure) = failure {
      self.raise_carried_failure(cell, mailbox, failure);
      return;
    }
    if cell.is_created() || cell.has_failed_start() {
      return;
    }
    if let Some(entry_is_new) = self.open_parent_entry(cell.self_ref()) {
      self.create_now(cell, mailbox, entry_is_new);
    }
  }

  /// Raises the failure that `Create` carries. `create` throws it before it looks
  /// at the actor (`ActorCell.scala:668`), and `Create` does not wait while the
  /// actor waits for its children (`SystemMessage.scala:226`). So an actor that is
  /// there keeps its instance until its supervisor decides.
  fn raise_carried_failure(
    &self,
    cell: &mut ActorCell,
    mailbox: &Mailbox<ActorCell>,
    failure: ActorInitializationError,
  ) {
    if !cell.is_created() {
      // The failure takes the place of what the mailbox threw, which a restart
      // would raise otherwise.
      drop(DropOneByOne(cell.take_creation_failure()));
      cell.record_start_failure();
    }
    let failure = Failure::new(cell.self_ref(), ActorError::from(failure));
    self.handle_invoke_failure(cell, mailbox, failure, &[]);
  }

  /// Builds the instance of `cell` and runs its `pre_start` under the catcher.
  /// `entry_is_new` says that the parent table entry of the actor was made for
  /// this start, so it still has the default strategy.
  fn create_now(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, entry_is_new: bool) {
    let self_ref = cell.self_ref();
    let mut stack = cell.take_stack();
    self.end_incarnation(cell, &self_ref);
    let mut local = cell.take_local_state();
    let frame = cell.enter_hook_frame(self.effective_context_id());
    let dead_letters = self.dead_letters();
    let creation_failure = cell.take_creation_failure();
    let wrapper = creation_failure.as_ref().map_or(InitializationWrapper::Creation, CreationFailure::wrapper);
    let outcome = {
      let mut context = ActorContext::new(&self_ref, dead_letters, self, &mut stack, &mut local);
      self.run_actor_hook(|| match creation_failure {
        | Some(failure) => failure.raise(),
        | None => cell.create(&mut context, entry_is_new),
      })
    };
    self.drop_discarded_messages(&self_ref, &mut local);
    cell.restore_local_state(local);
    drop(frame);
    match outcome {
      | HookOutcome::Completed => match self.start_receive_timeout(cell) {
        | Ok(()) => {
          cell.restore_stack(stack);
          if self.is_debug_lifecycle() {
            let created = self.actor_log_class(&self_ref).map_or("", |class| class.type_name());
            self.publish_debug(&self_ref, &format!("started ({created})"));
          }
        },
        | Err(message) => {
          let has_catcher = self.has_failure_catcher();
          if has_catcher {
            self.end_incarnation(cell, &self_ref);
            self.clear_receive_timeout(cell);
            cell.record_start_failure();
            self.drop_behavior_stack(&self_ref, stack);
            let failure = Failure::of_start(self_ref, wrapper, ActorError::message(message));
            self.handle_invoke_failure(cell, mailbox, failure, &[]);
          } else {
            self.end_incarnation(cell, &self_ref);
            panic!("{message}");
          }
        },
      },
      | HookOutcome::Failed(failure) => {
        let ActorHookFailure { message, cause_type, cause, .. } = *failure;
        self.end_incarnation(cell, &self_ref);
        self.clear_receive_timeout(cell);
        cell.record_start_failure();
        // A catcher that keeps no payload still gives its name and its text.
        let thrown =
          cause.unwrap_or_else(|| ActorError::from_caught_panic(Box::new(()), cause_type, message.as_deref()));
        let failure = Failure::of_start(self_ref.clone(), wrapper, thrown);
        // `create` empties the stack before anybody hears of the failure (`ActorCell.scala:661-666`).
        self.drop_behavior_stack_before(&self_ref, stack, || {
          self.handle_invoke_failure(cell, mailbox, failure, &[]);
        });
      },
    }
  }

  /// Asks every child of `parent` to stop and records the wait for started children.
  ///
  /// Nobody waits for a child that has not started, or whose start panicked
  /// (`dungeon/Children.scala:132-146`). When `parent` ends, such a child never
  /// starts any more, and leaves the table of all actors. A child whose start was
  /// refused only gets `Terminate`, which waits in it for ever.
  pub(super) fn stop_children_and_wait(&self, parent: &ActorRef, reason: WaitReason) -> bool {
    if !self.owns(parent) {
      return false;
    }
    let parent_ends = matches!(reason, WaitReason::Termination);
    let Some(hub) = parent.children_hub() else {
      return false;
    };
    let (started, unstarted, displaced) = hub.begin_stop_children(reason);
    self.drop_values(parent, displaced);
    for child in &started {
      self.stop(child);
    }
    for child in &unstarted {
      if parent_ends && !Self::is_start_refused(child) {
        self.abort_unstarted_child(child);
      } else {
        self.stop(child);
      }
    }
    !started.is_empty()
  }

  /// Completes system work for calling-thread children that a calling-thread
  /// parent is stopping, in the order the parent's table walks them, which is
  /// the order of the `Terminate` sends. Their termination notices return to
  /// the parent's active mailbox run. Children on other dispatchers keep their
  /// queued turns. This is the child-stop path of Pekko's
  /// `CallingThreadDispatcher.systemDispatch`.
  #[cfg(feature = "test-support")]
  fn run_calling_thread_child_stops(&self, parent: &ActorCell) {
    if parent.handle().and_then(ActorHandle::dispatcher_kind) != Some(DispatcherKind::CallingThread) {
      return;
    }
    let target = parent.self_ref();
    let children: Vec<_> = target.children_hub().map(|hub| hub.dying_children()).unwrap_or_default();
    let mut env = self;
    for child in children {
      let Some(mailbox) = self.mailbox_of(&child) else {
        continue;
      };
      let kind = mailbox.cell_dispatcher_kind();
      if kind != Some(DispatcherKind::CallingThread) {
        continue;
      }
      let Some(_ctd_guard) = self.try_lock_calling_thread(&mailbox) else {
        continue;
      };
      let Some(mut taken) = TakenCell::take(&mailbox) else {
        continue;
      };
      mailbox.process_all_system_messages(&mut taken.cell, &mut env);
    }
  }

  /// Asks the actor, function reference, or temporary reply address to stop.
  ///
  /// Mirrors Pekko's `InternalActorRef.stop`: an actor gets a `Terminate`
  /// on its system queue, which its own run handles, and no table is marked.
  /// Marking a child that is to die is `stop_from_context`. An actor of this
  /// system that has already stopped gets its `Terminate` routed to the dead
  /// letters as a suppressed letter, as Pekko's closed mailbox hands the
  /// message to `system.deadLetters`. A temporary reply address handles
  /// `Terminate` on its own route. A local function reference ends inside this
  /// call.
  pub(crate) fn stop(&self, target: &ActorRef) {
    #[cfg(feature = "test-support")]
    if self.active_sync_frames.load(Ordering::Acquire) > 0 {
      self.inner.with(|s| {
        let key = target.key();
        for frame in &mut s.sync_frames {
          if frame.target == key {
            frame.stopped = true;
          }
        }
      });
    }
    if target.is_temporary_reply() {
      self.send_system_message(target, SystemMessage::Terminate);
      return;
    }
    if self.owns(target) && target.function_ref_state().is_some() {
      self.stop_function_ref(target);
      return;
    }
    if !target.is_local() {
      // `RemoteActorRef.stop` (`RemoteActorRefProvider.scala:824`).
      drop(target.send_system_message(SystemMessage::Terminate));
      return;
    }
    // An actor has its mailbox before its parent holds it. The mailbox keeps the stop for the
    // start, as every cell does (`RepointableActorRef.scala:257,292-303`).
    let new_mailbox = || {
      let is_open = self.is_local(target) && !target.mailbox_is_closed();
      target.mailbox_endpoint().filter(|_| is_open).cloned()
    };
    let Some(mailbox) = self.mailbox_of(target).or_else(new_mailbox) else {
      if self.is_local(target) && target.mailbox_is_closed() {
        self.route_closed_system_message(SystemMessage::Terminate, target.clone());
      }
      return;
    };
    target.catch_send(&mailbox, || match target.endpoint().system_send(&mailbox, SystemMessage::Terminate) {
      | Ok(refusal) => refusal,
      | Err(message) => {
        self.route_closed_system_message(message, target.clone());
        None
      },
    });
  }

  /// Asks `target` to stop on behalf of the system, as `ActorSystem::stop`
  /// does.
  ///
  /// Mirrors `ActorSystem.scala:970-979`: a top-level child (`/user/*` or
  /// `/system/*`) is stopped by its guardian, which takes a [`StopChild`] as
  /// an ordinary message and then sends the child [`SystemMessage::Terminate`].
  /// A mailbox handles a system message before the next ordinary one
  /// (`Mailbox.scala:262-295`), so what the child still holds then becomes
  /// dead letters (`Mailbox.scala:354-368`). A guardian that has stopped
  /// answers with a `DeadLetter` instead. While the system guardian waits for
  /// termination hooks, it leaves `StopChild` unhandled. Every other target,
  /// the guardians themselves included, gets `Terminate` directly, as
  /// `case _` does. A `/system/<name>` function
  /// reference has no mailbox and is closed here and now, as `stop` does.
  pub(crate) fn stop_from_system(&self, target: &ActorRef) {
    if self.owns(target) && target.function_ref_state().is_some_and(|state| state.is_live()) {
      self.stop(target);
      return;
    }
    let parent = target.path().parent();
    let guardian = if parent == self.user_guardian().path() {
      Some(self.user_guardian().clone())
    } else if parent == self.system_guardian.path() {
      Some(self.system_guardian.clone())
    } else {
      None
    };
    if let Some(guardian) = guardian {
      let sender = self.dead_letters();
      let message = Message::new(StopChild::new(target.clone()));
      guardian.send_message(message, sender);
      return;
    }
    self.stop(target);
  }

  /// Sends [`StopChild`] for `target` to its guardian, when `target` is a
  /// child of `/user` or `/system`, and returns whether it did.
  ///
  /// It reads only the guardians and the dead letters handle, which are
  /// fixed when the executor is created, and posts to the guardian's
  /// mailbox directly, so the caller does not need the permit. A guardian that has
  /// stopped takes the message as a `DeadLetter` when it is delivered. Once
  /// the system has closed its routes, the guardian's gate drops the message.
  pub(crate) fn tell_guardian_to_stop(&self, target: &ActorRef) -> bool {
    let parent = target.path().parent();
    let guardian = if parent == self.user_guardian().path() {
      self.user_guardian()
    } else if parent == self.system_guardian.path() {
      &self.system_guardian
    } else {
      return false;
    };
    guardian.send_message(Message::new(StopChild::new(target.clone())), self.dead_letters());
    true
  }

  /// Asks `target` to stop on behalf of `owner`, marking a started child in
  /// `owner`'s table first.
  pub(crate) fn stop_from_context(&self, owner: &ActorRef, target: &ActorRef) {
    if self.owns(owner) && Self::has_started(target) {
      if let Some(hub) = owner.children_hub() {
        hub.mark_dying(target);
      }
    }
    self.stop(target);
  }

  /// Returns whether whoever stops `child` waits for it
  /// (`dungeon/Children.scala:139-142`).
  fn has_started(child: &ActorRef) -> bool {
    child.mailbox_endpoint().is_none_or(|mailbox| mailbox.is_started())
  }

  /// Handles `Terminate` (Pekko's `FaultHandling.terminate`).
  fn handle_terminate(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>) {
    let self_ref = cell.self_ref();
    let was_terminating = self.is_terminating(&self_ref);
    self.clear_receive_timeout(cell);
    self.unwatch_watched_actors(cell);
    if self.stop_children_and_wait(&self_ref, WaitReason::Termination) {
      if !was_terminating {
        mailbox.suspend();
        if !cell.is_failed_fatally() {
          cell.set_perpetrator(Some(self_ref.clone()));
        }
        if self.is_debug_lifecycle() {
          self.publish_debug(&self_ref, "stopping");
        }
      }
      #[cfg(feature = "test-support")]
      self.run_calling_thread_child_stops(cell);
      return;
    }
    self.finish_terminate(cell, mailbox);
  }

  /// Finishes the stop of `cell` (Pekko's `finishTerminate`).
  ///
  /// Mirrors Pekko's nested `finally` blocks in `FaultHandling.finishTerminate`
  /// (`actor/dungeon/FaultHandling.scala:247-276`): an error in an earlier step
  /// does not skip the steps behind it, and is handed to `handle_invoke_failure`
  /// as `ActorCell.systemInvoke` catches it (`actor/ActorCell.scala:527-544`).
  fn finish_terminate(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>) {
    if let Some(failure) = self.run_finish_terminate(cell, mailbox) {
      self.fail_finish_terminate(cell, mailbox, cell.self_ref(), failure);
    }
  }

  /// Runs every step of [`finish_terminate`](Self::finish_terminate), and returns what the
  /// last one that failed threw.
  fn run_finish_terminate(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>) -> Option<RunOutcome> {
    let target = cell.self_ref();
    let sender = cell.failed_sender();
    let parent = cell.parent();
    let is_root = target == self.root_guardian;
    let catcher = self.failure_catcher();
    let mut deferred_failure: Option<RunOutcome> = None;
    let mut run_step = |step: &mut dyn FnMut()| {
      if let Some(catcher) = catcher {
        let outcome = catcher.run(step);
        if matches!(outcome, RunOutcome::Failed { .. }) {
          // The later failure takes the place of the earlier one, as in a `finally` block.
          drop(DropOneByOne(deferred_failure.replace(outcome)));
        }
      } else {
        step();
      }
    };

    struct FinishTerminateCleanup<'a> {
      tables: &'a SharedTables,
      cell: &'a mut ActorCell,
      target: ActorRef,
      parent: Option<ActorRef>,
      mailbox: &'a Mailbox<ActorCell>,
      parent_notified: bool,
      parent_notified_via_dwn: bool,
      watchers_notified: bool,
      unwatched: bool,
      function_refs_closed: bool,
      is_root: bool,
    }

    impl Drop for FinishTerminateCleanup<'_> {
      fn drop(&mut self) {
        self.tables.finish_terminate_cleanup(
          self.cell,
          &self.target,
          self.parent.as_ref(),
          self.mailbox,
          self.parent_notified,
          self.parent_notified_via_dwn,
          self.watchers_notified,
          self.unwatched,
          self.function_refs_closed,
          self.is_root,
        );
      }
    }

    let mut cleanup = FinishTerminateCleanup {
      tables: self,
      cell: &mut *cell,
      target: target.clone(),
      parent: parent.clone(),
      mailbox,
      parent_notified: false,
      parent_notified_via_dwn: false,
      watchers_notified: false,
      unwatched: false,
      function_refs_closed: false,
      is_root,
    };
    self.run_post_stop(cleanup.cell, sender);
    run_step(&mut || {
      target.clear_routed_routees();
      self.close_and_stop_function_refs_of(&target);
      cleanup.function_refs_closed = true;
    });
    run_step(&mut || {
      self.queued_to_dead_letters(cleanup.cell);
    });
    if !is_root {
      run_step(&mut || {
        cleanup.parent_notified_via_dwn =
          self.finish_terminate_notify_parent(cleanup.cell, &target, parent.as_ref(), &mut cleanup.parent_notified);
      });
    }
    run_step(&mut || {
      cleanup.watchers_notified = true;
      self.tell_watchers_we_died(cleanup.cell, cleanup.parent_notified_via_dwn);
    });
    run_step(&mut || {
      self.unwatch_watched_actors(cleanup.cell);
      cleanup.unwatched = true;
    });
    if self.is_debug_lifecycle() {
      self.publish_debug(&target, "stopped");
    }
    self.run_termination_callbacks(&target);
    self.flush_deferred_replies(cleanup.cell);
    self.clear_receive_timeout(cleanup.cell);
    if is_root {
      // Finalize `/` before telling the bubble walker so termination callbacks
      // and cleanup observe `/` as already inactive and watchers as already
      // notified (`dungeon/FaultHandling.scala:258-263`).
      self.finalize_actor_node(&target);
      run_step(&mut || {
        self.send_system_message(
          &self.root_guardian_parent,
          SystemMessage::DeathWatchNotification {
            actor: target.clone(),
            existence_confirmed: true,
            address_terminated: false,
          },
        );
        cleanup.parent_notified = true;
      });
    }
    drop(cleanup);
    deferred_failure
  }

  /// Hands what a step of [`finish_terminate`](Self::finish_terminate) threw to
  /// `handle_invoke_failure`.
  ///
  /// Mirrors `ActorCell.systemInvoke` catching an exception thrown out of
  /// `finishTerminate` (`ActorCell.scala:542-544`, `FaultHandling.scala:263-266`)
  /// and forwarding `Failed` to `parent` (`FaultHandling.scala:215-234`).
  /// For `/user` and `/system`, `/` has already removed the child and logs the
  /// dropped `Failed` at debug level (`FaultHandling.scala:323`). For `/`,
  /// `BubbleWalker` has already processed `DeathWatchNotification(/)` and
  /// transitioned out of `Walking`, so it ignores `Failed(/)` without failing
  /// system termination (`ActorRefProvider.scala:483-493`, #2860).
  fn fail_finish_terminate(
    &self,
    cell: &mut ActorCell,
    mailbox: &Mailbox<ActorCell>,
    child: ActorRef,
    outcome: RunOutcome,
  ) {
    let RunOutcome::Failed { message, cause_type, payload } = outcome else {
      return;
    };
    let failure = Failure {
      child,
      kind: FailureKind::MessageHandling,
      cause_name: cause_type,
      message,
      cause_type,
      causes: DropBoth::new(payload.map(ErrorCause::from_payload), None),
      original_actor: None,
      initialization_path: None,
      escalation: false,
    };
    self.handle_invoke_failure(cell, mailbox, failure, &[]);
  }

  /// Closes the mailbox if it is still open (for example when unwinding out of
  /// `post_stop` on a catcherless boundary before `queued_to_dead_letters`),
  /// detaches the terminated actor from its parent if notification did not run,
  /// and finalizes its per-actor node.
  ///
  /// Something has failed already when a send is left for here, and it may be unwinding. So
  /// the panic of a log handler at the report of such a send stays inside.
  #[expect(clippy::too_many_arguments, reason = "unwind cleanup mirrors the remaining finish_terminate flags")]
  fn finish_terminate_cleanup(
    &self,
    cell: &mut ActorCell,
    target: &ActorRef,
    parent: Option<&ActorRef>,
    mailbox: &Mailbox<ActorCell>,
    parent_notified: bool,
    mut parent_notified_via_dwn: bool,
    watchers_notified: bool,
    unwatched: bool,
    function_refs_closed: bool,
    is_root: bool,
  ) {
    if !mailbox.has_ended() {
      let drain = mailbox.close();
      let runs = self.manual.take_runs_of(mailbox);
      drop(runs);
      execution_host::ignore_unwind(|| drop(drain));
      Self::wake_teammate(mailbox);
    }
    target.clear_routed_routees();
    if !function_refs_closed {
      execution_host::ignore_unwind(|| self.close_and_stop_function_refs_of(target));
    }
    self.clear_receive_timeout(cell);
    self.finalize_actor_node(target);
    if !parent_notified {
      execution_host::ignore_unwind(|| {
        if is_root {
          self.send_system_message(
            &self.root_guardian_parent,
            SystemMessage::DeathWatchNotification {
              actor: target.clone(),
              existence_confirmed: true,
              address_terminated: false,
            },
          );
          parent_notified_via_dwn = true;
        } else {
          let mut notified = false;
          parent_notified_via_dwn = self.finish_terminate_notify_parent(cell, target, parent, &mut notified);
        }
      });
    }
    if !watchers_notified {
      execution_host::ignore_unwind(|| self.tell_watchers_we_died(cell, parent_notified_via_dwn));
    }
    if !unwatched {
      execution_host::ignore_unwind(|| self.unwatch_watched_actors(cell));
    }
    if is_root || self.is_guardian(target) {
      self.release_abandoned_dead_end();
    }
  }

  /// Notifies the parent (or frees the child name under a non-cell parent),
  /// clears the dead-letter listener if it was `target`, and marks any test
  /// handle terminated.
  fn finish_terminate_notify_parent(
    &self,
    _cell: &ActorCell,
    target: &ActorRef,
    parent: Option<&ActorRef>,
    parent_notified: &mut bool,
  ) -> bool {
    let parent_notified_via_dwn = match parent {
      | Some(parent) => {
        *parent_notified = true;
        if self.has_entry(parent) {
          self.send_system_message(
            parent,
            SystemMessage::DeathWatchNotification {
              actor: target.clone(),
              existence_confirmed: true,
              address_terminated: false,
            },
          );
          true
        } else {
          self.child_ended_under(parent, target);
          if parent.mailbox_endpoint().is_none() && !self.is_guardian(parent) {
            self.send_system_message(
              parent,
              SystemMessage::DeathWatchNotification {
                actor: target.clone(),
                existence_confirmed: true,
                address_terminated: false,
              },
            );
            true
          } else {
            false
          }
        }
      },
      | None => {
        *parent_notified = true;
        self.child_ended_under(self.user_guardian(), target);
        false
      },
    };
    #[cfg(feature = "test-support")]
    if let Some(handle) = _cell.handle() {
      handle.mark_terminated();
    }
    parent_notified_via_dwn
  }

  /// Frees the name of `child` under `parent`.
  pub(super) fn child_ended_under(&self, parent: &ActorRef, child: &ActorRef) {
    if !self.owns(parent) {
      return;
    }
    let Some((record, ended, leftovers)) = parent.children_hub().and_then(|hub| hub.remove_child(child)) else {
      return;
    };
    drop(record);
    self.drop_values(parent, Leftover::of_wait(ended));
    if !leftovers.is_empty() {
      self.teardown_leftover_children(leftovers, Vec::new());
    }
  }

  /// Handles the `DeathWatchNotification` of `child` when the table of the
  /// parent `cell` holds it.
  fn handle_child_terminated(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, child: &ActorRef) {
    let self_ref = cell.self_ref();
    // The hook does not run for a parent that never finished starting, as
    // Pekko's `if (actor != null)` guard decides.
    let is_created = cell.is_created();
    let Some((record, next, hook, leftovers)) =
      self_ref.children_hub().and_then(|hub| hub.remove_child_for_termination(child, is_created))
    else {
      return;
    };
    drop(record);
    if !leftovers.is_empty() {
      self.teardown_leftover_children(leftovers, Vec::new());
    }
    let failed = hook.and_then(|strategy| self.run_child_terminated_hook(cell, child, &strategy));
    if let Some((cause_name, cause_type, message, cause_payload)) = failed {
      // The hook's failure is reported here once, and then fails the
      // parent in this run with the failure the hook itself raised, so
      // the decision above the parent reports that failure, and not
      // this report, a second time.
      let cause_payload = cause_payload.map(ErrorCause::from_payload);
      self.publish_cell_failure(
        &self_ref,
        cause_name,
        Some(HANDLE_CHILD_TERMINATED_FAILED_MESSAGE),
        cause_payload.clone(),
      );
      let failure = Failure {
        child: self_ref,
        kind: FailureKind::MessageHandling,
        cause_name,
        message,
        cause_type,
        causes: DropBoth::new(cause_payload, None),
        original_actor: None,
        initialization_path: None,
        escalation: false,
      };
      self.handle_invoke_failure(cell, mailbox, failure, &[]);
    }
    match next {
      | Some(WaitReason::Termination) => self.finish_terminate(cell, mailbox),
      | Some(WaitReason::Creation) => self.finish_create(cell, mailbox),
      | Some(WaitReason::Recreation(cause)) => self.finish_recreate(cell, mailbox, cause),
      | None => {},
    }
  }

  /// Runs the child-terminated hook of the parent `cell` for `child`, and
  /// returns the failure the hook raised when it failed.
  ///
  /// Mirrors `FaultHandling.handleChildTerminated`: the parent's strategy hook
  /// runs with the parent's context, so it may start a replacement child.
  /// The hook gets every child the parent still holds (Pekko's `children`),
  /// including a child that is running a message and a child that has stopped
  /// but whose notice the parent has not handled yet.
  /// Its `sender()` comes from the parent's retained [`FailedMessage`]. A
  /// child's `Failed` records that child as the sender even when a different
  /// child terminates. The hook sees dead letters when the record is empty,
  /// including while the parent waits for children during restart.
  ///
  /// A hook that throws fails with the panic it raised; a hook that tries to
  /// create a child while the parent is terminating fails with the refusal
  /// Pekko's `attachChild` throws.
  fn run_child_terminated_hook(
    &self,
    cell: &mut ActorCell,
    child: &ActorRef,
    strategy: &SupervisorStrategy,
  ) -> Option<HookFailure> {
    let parent = cell.self_ref();
    let siblings = self.children_of(&parent);
    let mut stack = cell.take_stack();
    let mut local = cell.take_local_state();
    // An outer hook on the same parent (a calling-thread actor stopped from its
    // hook ends here, #259) keeps what it recorded: its record is put back.
    let outer_refused = parent.children_hub().is_some_and(|hub| hub.swap_hook_child_creation_refused(false));
    let catcher = self.failure_catcher();
    let frame = cell.enter_hook_frame(self.effective_context_id());
    let hook_sender = cell.failed_sender().unwrap_or_else(|| self.dead_letters());
    let outcome = {
      let mut context = ActorContext::new(&parent, hook_sender, self, &mut stack, &mut local);
      match catcher {
        | Some(catcher) => catcher.run(&mut || strategy.handle_child_terminated(&mut context, child, &siblings)),
        | None => {
          strategy.handle_child_terminated(&mut context, child, &siblings);
          RunOutcome::Completed
        },
      }
    };
    self.drop_discarded_messages(&parent, &mut local);
    cell.restore_local_state(local);
    drop(frame);
    cell.restore_stack(stack);
    let refused = parent.children_hub().is_some_and(|hub| hub.swap_hook_child_creation_refused(outer_refused));
    match outcome {
      | RunOutcome::Failed { message, cause_type, payload } => Some((cause_type, cause_type, message, payload)),
      | RunOutcome::Completed if refused => {
        let error = ActorError::from(ActorSpawnError::Terminating);
        let cause_type = error.cause_type();
        Some((cause_type, cause_type, Some(error.to_string()), Some(Box::new(error))))
      },
      | RunOutcome::Completed => None,
    }
  }

  /// Runs `postStop` on the behaviour of `cell`, publishing an error when it
  /// throws, and then drops all five user-holding fields inside `CellFrame`
  /// under `failure_catcher` before the mailbox closes or the parent is
  /// notified (#2480, approved 2026-12-31).
  ///
  /// One frame holds all of it, whichever way `post_stop` ends. A destructor is
  /// code of the actor, so the actor lives until the last field has gone, also
  /// when a forced end closes its mailbox meanwhile. No frame follows: an actor
  /// that has ended stays ended (`Mailbox.scala:199-210`).
  fn run_post_stop(&self, cell: &mut ActorCell, sender: Option<ActorRef>) {
    struct ClearOnExit<'a>(&'a mut ActorCell);

    impl Drop for ClearOnExit<'_> {
      fn drop(&mut self) {
        self.0.clear_for_termination();
      }
    }

    let self_ref = cell.self_ref();
    let hook_sender = sender.unwrap_or_else(|| self.dead_letters());
    let frame = cell.enter_hook_frame(self.effective_context_id());
    // Without a catcher `post_stop` unwinds out of here, and the fields are still in the cell.
    let clearing = ClearOnExit(cell);
    let cell = &mut *clearing.0;
    let (ran, post_stop_stack) = match self.end_timers(&self_ref, &mut cell.local) {
      | HookOutcome::Completed => {
        cell.run_post_stop_hook(self, hook_sender, self.raw_failure_catcher(), Some(&self.failure_descriptions))
      },
      | failed => (failed, BehaviorStack::new()),
    };
    self.publish_hook_failure(&self_ref, ran);
    self.clear_cell_for_termination(cell, &self_ref, post_stop_stack);
    drop(clearing);
    drop(frame);
  }

  /// Cancels the timers of `target` in `local`, and drops their messages. The last hook of an
  /// incarnation runs only behind [`HookOutcome::Completed`].
  ///
  /// `Timers` cancels them in the same `try` as the hook (`Timers.scala:41-48`), so a task that
  /// panics as it is cancelled takes the place of the hook. A message that panics as it is
  /// dropped does not: no hook of Pekko waits for a message to be freed.
  fn end_timers(&self, target: &ActorRef, local: &mut CellLocalState) -> HookOutcome {
    let Some(timers) = local.timers.as_mut() else {
      return HookOutcome::Completed;
    };
    let cancelled = self.run_actor_hook(|| {
      timers.cancel_tasks();
      Ok(())
    });
    self.drop_values(target, timers.take_timers());
    cancelled
  }

  /// Ends the incarnation of `cell`, the actor `target`: cancels its timers, and drops what
  /// it leaves behind. The garbage collector does that in Pekko, where it fails nobody. So a
  /// panic is published, and the start or the restart goes on (#3871).
  fn end_incarnation(&self, cell: &mut ActorCell, target: &ActorRef) {
    let frame = cell.enter_hook_frame(self.effective_context_id());
    let cancelled = self.end_timers(target, &mut cell.local);
    self.publish_hook_failure(target, cancelled);
    let (child_failures, stash) = cell.local.reset_incarnation();
    self.drop_values(target, child_failures);
    self.drop_values(target, stash);
    drop(frame);
  }

  /// Drops the message whose handling failed, with the incarnation of `cell` that it failed.
  fn release_failed_message(&self, cell: &mut ActorCell, target: &ActorRef) {
    let Some(failed) = cell.take_failed_message() else { return };
    let frame = cell.enter_hook_frame(self.effective_context_id());
    self.drop_values(target, Leftover::of_message(failed));
    drop(frame);
  }

  /// Drops `values` that `target` kept, each one under the catcher on its own: a second panic
  /// during the unwind of the first one would end the process.
  fn drop_values<T>(&self, target: &ActorRef, values: impl IntoIterator<Item = T>) {
    execution_host::drop_each_with(values, |value| self.drop_termination_field(target, Some(value)));
  }

  /// Publishes how a last hook, or the drop of a value, failed `target`
  /// (`dungeon/FaultHandling.scala:254-257`).
  fn publish_hook_failure(&self, target: &ActorRef, outcome: HookOutcome) {
    if let HookOutcome::Failed(failure) = outcome {
      self.publish_failed_drop(target, *failure);
    }
  }

  /// Drops one termination-cleared value under the system's failure catcher,
  /// publishing any panic as a `post_stop`-phase failure
  /// (`FaultHandling.scala:254-257`).
  fn drop_termination_field<T>(&self, self_ref: &ActorRef, value: Option<T>) {
    if let Some(value) = value {
      self.publish_panic_of(self_ref, move || drop(value));
    }
  }

  /// Runs `step` of the end of `self_ref` under the system's failure catcher, publishing a panic
  /// as [`drop_termination_field`](Self::drop_termination_field) does.
  fn publish_panic_of(&self, self_ref: &ActorRef, step: impl FnOnce()) {
    let outcome = self.run_actor_hook(move || {
      step();
      Ok(())
    });
    self.publish_hook_failure(self_ref, outcome);
  }

  /// Drops the frames of `stack` one by one, the head first, each under the
  /// failure catcher, so that every frame that panics is published and none
  /// keeps the others or the lifecycle of the actor from going on. Pekko only
  /// forgets the stack (`ActorCell.scala:737-740`).
  ///
  /// Without a catcher the first panic goes to the caller, and the drop of
  /// `stack` keeps those of the other frames inside.
  fn drop_behavior_stack(&self, self_ref: &ActorRef, mut stack: BehaviorStack) {
    while let Some(frame) = stack.pop_frame() {
      self.drop_termination_field(self_ref, Some(frame));
    }
  }

  /// Drops `stack` as [`drop_behavior_stack`](Self::drop_behavior_stack) does, and then goes on
  /// with `next`.
  ///
  /// Without a catcher the panic of a frame still goes to the caller, but behind `next`: nobody
  /// else would finish the restart, or tell the supervisor of the failure. A panic of `next`
  /// stays inside then, as the caller can get only one.
  fn drop_behavior_stack_before(&self, self_ref: &ActorRef, stack: BehaviorStack, next: impl FnOnce()) {
    let mut next = Some(next);
    execution_host::settle_unwind(
      || self.drop_behavior_stack(self_ref, stack),
      || {
        if let Some(next) = next.take() {
          execution_host::ignore_unwind(next);
        }
      },
    );
    if let Some(next) = next {
      next();
    }
  }

  /// Drops the messages that the actor `self_ref` is done with, each in a run of the failure
  /// catcher of its own.
  ///
  /// It is for the end of a hook, and for an actor whose handling has failed or that stops. After
  /// every other message [`ActorCell::receive`] drops them in the run that handles the message.
  pub(super) fn drop_discarded_messages(&self, self_ref: &ActorRef, local: &mut CellLocalState) {
    while let Some(message) = local.discarded.pop() {
      self.drop_termination_field(self_ref, Some(message));
    }
  }

  /// Publishes how the last hook of `target` failed, or how a value that it is done with panicked
  /// as it was dropped, and lets go of the error.
  #[cold]
  #[inline(never)]
  pub(super) fn publish_failed_drop(&self, target: &ActorRef, failure: ActorHookFailure) {
    let ActorHookFailure { message, cause_type, cause, .. } = failure;
    let cause = cause.map(ErrorCause::from_actor_error);
    let errors = Self::errors_to_publish(cause.as_ref());
    self.publish_cell_failure(target, cause_type, message.as_deref(), cause);
    self.drop_published(target, errors);
  }

  /// Shares the errors of `cause`, each by itself, with the event that is about to tell of them.
  ///
  /// The event then takes none of them along. When the log panics, they go in its unwind without a
  /// word, and that panic reaches the caller.
  fn errors_to_publish(cause: Option<&ErrorCause>) -> DropOneByOne<Vec<Leftover>> {
    DropOneByOne(cause.cloned().into_iter().flat_map(Leftover::of_error).collect())
  }

  /// Drops `errors`, which an event of `target` has told of and no supervisor gets, one by one.
  ///
  /// The `Error` of a drop that panics carries no value. The payload of that panic may panic again
  /// as it is dropped, and so on without an end.
  fn drop_published(&self, target: &ActorRef, errors: DropOneByOne<Vec<Leftover>>) {
    execution_host::drop_each_with(errors, |error| {
      let dropped = self.run_actor_hook(move || {
        drop(error);
        Ok(())
      });
      if let HookOutcome::Failed(failure) = dropped {
        execution_host::with_quiet_drop(failure, |failure| {
          self.publish_cell_failure(target, failure.cause_type, failure.message.as_deref(), None);
        });
      }
    });
  }

  /// Takes all five user-holding fields out of `cell` and drops them
  /// sequentially under the failure catcher with `settle_unwind` so a
  /// panicking destructor on a catcherless host still clears every remaining
  /// field before unwinding into [`FinishTerminateCleanup`].
  ///
  /// The timers that `post_stop` has started, and the failures that the actor
  /// recorded for its children, which are the user's error values
  /// (`ActorAdapter.scala:83`), go first, with the messages that the actor is
  /// done with. When one of them unwinds, the five fields are still in the cell
  /// for the guard of [`run_post_stop`](Self::run_post_stop).
  fn clear_cell_for_termination(&self, cell: &mut ActorCell, self_ref: &ActorRef, post_stop_stack: BehaviorStack) {
    let cancelled = self.end_timers(self_ref, &mut cell.local);
    self.publish_hook_failure(self_ref, cancelled);
    self.drop_values(self_ref, cell.local.take_child_failures());
    self.drop_discarded_messages(self_ref, &mut cell.local);
    let (behavior, stack, props, stash, failures) = cell.take_termination_values();
    let mut stack = Some(stack);
    let mut post_stop_stack = Some(post_stop_stack);
    let mut props = Some(props);
    let mut stash = Some(stash);
    let mut failures = Some(failures);
    execution_host::settle_unwind(
      || self.drop_termination_field(self_ref, behavior),
      || {
        execution_host::ignore_unwind(|| drop(stack.take()));
        execution_host::ignore_unwind(|| drop(post_stop_stack.take()));
        execution_host::ignore_unwind(|| drop(props.take()));
        execution_host::ignore_unwind(|| drop(stash.take()));
        drop(failures.take());
      },
    );
    execution_host::settle_unwind(
      || {
        if let Some(stack) = stack.take() {
          self.drop_behavior_stack(self_ref, stack);
        }
      },
      || {
        execution_host::ignore_unwind(|| drop(post_stop_stack.take()));
        execution_host::ignore_unwind(|| drop(props.take()));
        execution_host::ignore_unwind(|| drop(stash.take()));
        drop(failures.take());
      },
    );
    execution_host::settle_unwind(
      || {
        if let Some(stack) = post_stop_stack.take() {
          self.drop_behavior_stack(self_ref, stack);
        }
      },
      || {
        execution_host::ignore_unwind(|| drop(props.take()));
        execution_host::ignore_unwind(|| drop(stash.take()));
        drop(failures.take());
      },
    );
    execution_host::settle_unwind(
      || self.drop_termination_field(self_ref, props.take()),
      || {
        execution_host::ignore_unwind(|| drop(stash.take()));
        drop(failures.take());
      },
    );
    execution_host::settle_unwind(
      || self.drop_values(self_ref, stash.take().into_iter().flatten()),
      || {
        drop(failures.take());
      },
    );
    self.drop_values(self_ref, failures.take().into_iter().flatten());
  }

  /// Publishes every envelope in `envelopes` as a dead letter for
  /// `recipient`, preserving each envelope's original sender.
  ///
  /// Mirrors Pekko's `MessageQueue.cleanUp` (`dispatch/Mailbox.scala:422-428`)
  /// for a closed mailbox, which drains the queue without a `try` around each envelope: a panic ends
  /// the loop so envelopes behind it do not reach dead letters. They are only
  /// dropped, one by one, because their drops may panic as well.
  fn publish_envelopes_to_dead_letters(
    &self,
    envelopes: DropOneByOne<Vec<Envelope>>,
    recipient: &ActorRef,
    refusal: Refusal,
  ) {
    for envelope in envelopes {
      let (own, message, sender) = envelope.into_parts();
      self.publish_dead_letter(message, sender, own.as_ref().unwrap_or(recipient), refusal);
    }
  }

  /// Applies `mailbox_capacity` to a returning stash against `queued_backlog`.
  fn split_stash_overflow(
    capacities: (CapacityLimit, CapacityLimit),
    stash: Vec<(u64, Envelope)>,
    queued_backlog: usize,
  ) -> (Vec<Envelope>, Vec<Envelope>) {
    let (mailbox_capacity, _) = capacities;
    let room = mailbox_capacity.bound().map_or(usize::MAX, |bound| bound.saturating_sub(queued_backlog));
    let total = stash.len();
    let mut envelopes = stash.into_iter().map(|(_, envelope)| envelope);
    if total > room {
      let victims: Vec<_> = envelopes.by_ref().take(total - room).collect();
      let victims: Vec<_> = victims.into_iter().rev().collect();
      return (victims, envelopes.collect());
    }
    (Vec::new(), envelopes.collect())
  }

  /// Sends the envelopes still queued locally for the stopped `cell` to dead
  /// letters, in queue order.
  fn queued_to_dead_letters(&self, cell: &mut ActorCell) {
    let target = cell.self_ref();
    let Some(mailbox) = self.mailbox_of(&target) else {
      // A forced end has closed the mailbox under this run. The actor ends here all
      // the same, before anybody is told of it (#3870).
      drop(target.mailbox_endpoint().map(|mailbox| mailbox.close()));
      return;
    };
    // Any stash the actor chose to keep was returned to the mailbox by
    // `post_stop_with_context` (`Stash.scala:99-101`); discard anything left.
    self.drop_values(&target, cell.take_stash());
    let drain = mailbox.close();
    let runs = self.manual.take_runs_of(&mailbox);
    drop(runs);
    drop(drain.cell);
    Self::wake_teammate(&mailbox);
    for message in drain.system {
      self.route_drained_system_message(message, target.clone());
    }
    if mailbox.is_logger_queue() {
      let log_level = self.inner.with(|s| s.event_stream.clone()).and_then(|stream| stream.log_level());
      let sink = self.event_sink();
      LoggerQueue::flush_envelopes(drain.messages, log_level, sink.as_deref());
    } else {
      self.publish_envelopes_to_dead_letters(drain.messages, &target, Refusal::Closed);
    }
    // A queue of the user's may keep the actor. It goes last, and outside every lock.
    drop(drain.queue);
  }

  /// Returns `stash` to the front of `owner`'s mailbox queue.
  pub(crate) fn unstash_envelopes(
    &self,
    owner: &ActorRef,
    watching: &Watching,
    capacities: (CapacityLimit, CapacityLimit),
    stash: DropOneByOne<Vec<(u64, Envelope)>>,
  ) {
    if stash.is_empty() {
      return;
    }
    let mailbox = self.mailbox_of(owner);
    let backlog = mailbox.as_ref().map_or(0, |mailbox| mailbox.number_of_messages());
    let watch_key =
      |envelope: &Envelope| envelope.message().downcast_ref::<Terminated>().map(|notice| notice.target().watch_key());
    let mut queued_terminations = BTreeMap::new();
    for key in stash.iter().filter_map(|(_, envelope)| watch_key(envelope)) {
      *queued_terminations.entry(key).or_insert(0_usize) += 1;
    }
    let mut count_refusals = |envelopes: &[Envelope]| {
      for key in envelopes.iter().filter_map(watch_key) {
        if let Some(count) = queued_terminations.get_mut(&key) {
          *count = count.saturating_sub(1);
        }
      }
    };
    // A mailbox that is open has no room for them (`dispatch/Mailbox.scala:642-650`).
    let refusal = || mailbox.as_ref().map_or(Refusal::Closed, |mailbox| mailbox.refusal());
    let (overflow, remaining) = Self::split_stash_overflow(capacities, stash.into_inner(), backlog);
    let (overflow, remaining) = (DropOneByOne(overflow), DropOneByOne(remaining));
    count_refusals(&overflow);
    self.publish_envelopes_to_dead_letters(overflow, owner, refusal());
    let refused = match &mailbox {
      | Some(mailbox) => {
        let remaining = remaining.into_iter().map(|envelope| mailbox.addressed(envelope, owner)).collect();
        mailbox
          .refuse_late_on_unwind(owner, || Mailbox::send_first(mailbox, remaining))
          .err()
          .map(DropOneByOne)
          .unwrap_or_default()
      },
      | None => remaining,
    };
    count_refusals(&refused);
    self.publish_envelopes_to_dead_letters(refused, owner, refusal());

    let Some(mailbox) = mailbox.filter(|mailbox| !mailbox.is_closed()) else {
      return;
    };
    // Pekko's StashSupport.enqueueFirst calls terminatedQueuedFor even after an overflow.
    for (key, count) in queued_terminations {
      if count != 0 || mailbox.has_bounded_deque() {
        watching.retain_uncounted(&*self.locks, key.clone());
      }
      if count != 0 {
        self.count_queued_notice(watching, &mailbox, &key);
      }
    }
  }

  /// Sends the replies that `cell` deferred when it stopped.
  ///
  /// Each reply mirrors a future of its own, so one that panics keeps none of the others back.
  fn flush_deferred_replies(&self, cell: &mut ActorCell) {
    let ready = cell.take_deferred_replies();
    // The reply mirrors `future pipeTo replyTo` inside the actor, whose
    // sender is the actor's implicit `self` (`actor/Actor.scala` L518,
    // `pattern/PipeToSupport.scala` L31): the recipient sees the stopped
    // actor as `sender()`.
    let sender = cell.self_ref();
    for DeferredReply { reply_to, message } in ready {
      self.publish_panic_of(&sender, || reply_to.send_message(message, sender.clone()));
    }
  }

  /// Clears every watch the cell `cell` holds as a watcher.
  ///
  /// The messages that `watch_with` registered go last, one by one, so a panic of one keeps no
  /// `Unwatch` and no other message back.
  fn unwatch_watched_actors(&self, cell: &mut ActorCell) {
    let watcher = cell.self_ref();
    let notices = DropOneByOne(cell.watching().take_terminated_notices());
    self.subtract_queued_notices(notices.values().filter(|notice| notice.is_queued()).count());
    let watched = DropOneByOne(cell.watching().take_all());
    let references = cell.watching().remote_references();
    self.maintain_address_terminated(&watcher, references, watched.iter().map(|(watchee, _)| watchee));
    for (watchee, _) in watched.iter() {
      self.send_system_message(watchee, SystemMessage::Unwatch { watchee: watchee.clone(), watcher: watcher.clone() });
    }
  }

  /// Sends one `Unwatch` to each target watched by `watcher` through either
  /// `ActorSystem::watch` or `FunctionRef::watch`.
  pub(super) fn release_function_ref_watches(&self, watcher: &ActorRef, outside: Vec<ActorRef>, own: Vec<ActorRef>) {
    let mut released = BTreeSet::new();
    for watchee in outside.into_iter().chain(own) {
      if released.insert(watchee.watch_key()) {
        let target = watchee.clone();
        self.send_system_message(&target, SystemMessage::Unwatch { watchee, watcher: watcher.clone() });
      }
    }
  }

  /// Runs every termination callback with `target`, in the order the
  /// notices arrive.
  ///
  /// A callback that stops another reference on the same call stack, as
  /// Pekko's unsubscriber may on a `Terminated` it receives, queues the new
  /// notice; the outermost caller runs it once the running callback returns.
  ///
  /// A callback that panics under the system's catcher does not cut the stop
  /// short. Pekko tells a function reference's watchers inside
  /// `finishTerminate`, whose `try`/`finally` chain still closes the mailbox,
  /// tells the parent and the watchers, and clears the actor before the
  /// exception leaves (`dungeon/FaultHandling.scala:247-276`). The other
  /// callbacks and the queued notices run too, so every reference still ends
  /// with its parent and each notice is told once. What a callback raised
  /// never reaches the caller: it is reported as an `Error` on the event
  /// stream, as Pekko's dispatcher reports a callback that throws (#578).
  pub(super) fn run_termination_callbacks(&self, target: &ActorRef) {
    if !self.has_termination_callbacks.load(Ordering::Acquire) {
      return;
    }
    let waits = self.inner.with(|s| {
      if !s.termination_callbacks.is_empty() {
        let callbacks = s.termination_callbacks.clone();
        s.termination_callback_queue.push_back((target.clone(), callbacks));
      }
      !s.termination_callback_queue.is_empty()
    });
    if waits {
      self.drive_termination_callbacks();
    }
  }

  fn drive_termination_callbacks(&self) {
    let context = self.effective_context_id();
    let owns_queue = self.inner.with(|s| {
      if s.driving_termination_callbacks || s.termination_callback_queue.is_empty() {
        return false;
      }
      s.driving_termination_callbacks = true;
      s.callbacks_context = context;
      true
    });
    if !owns_queue {
      return;
    }
    let _wake = WakeWaiters { shared: self };
    let mut driver = TerminationCallbackDriver { shared: self, armed: true };
    while let Some((target, callbacks)) = self.inner.with(|s| {
      let next = s.termination_callback_queue.pop_front();
      if next.is_none() {
        s.driving_termination_callbacks = false;
        s.callbacks_context = None;
      }
      next
    }) {
      for callback in callbacks.iter() {
        let Some(function) = callback.with(Option::take) else {
          continue;
        };
        let loan = TerminationCallbackLoan { slot: callback, function: Some(function) };
        let Some(function) = loan.function.as_ref() else {
          continue;
        };
        self.run_termination_callback(|| function(&target));
      }
    }
    driver.armed = false;
  }

  /// Runs one termination callback, and reports what it raises when the system
  /// has a catcher.
  pub(crate) fn run_termination_callback(&self, callback: impl Fn()) {
    match self.failure_catcher() {
      | Some(catcher) => {
        if let RunOutcome::Failed { message, cause_type, payload } = catcher.run(&mut || callback()) {
          let raised = self.report_termination_callback_failure(message, cause_type, payload, catcher);
          drop(raised.map(UserValue::new));
        }
      },
      | None => callback(),
    }
  }

  /// Names the caller's execution context with the boundary of this system
  /// (`execution_host::effective_context_id`).
  pub(crate) fn effective_context_id(&self) -> Option<usize> {
    execution_host::effective_context_id(Some(&|| self.boundary.reentry_context_id()))
  }

  /// Returns the map key for per-context state in [`ExecutorState`].
  pub(super) fn effective_context_key(&self) -> usize {
    self.effective_context_id().unwrap_or(0)
  }

  /// Returns `error` with the type name and the text the setup's
  /// [`FailureDescriptions`] give its panic payload, or `None` when they do
  /// not describe it. A description that panics under the catcher leaves the
  /// error undescribed instead of unwinding through the caller.
  pub(crate) fn describe_failure(&self, error: &ActorError) -> Option<ActorError> {
    let catcher = self.raw_failure_catcher();
    let Some(catcher) = catcher else {
      return error.described_by(&self.failure_descriptions);
    };
    let mut described = None;
    if let RunOutcome::Failed { payload: Some(thrown), .. } =
      catcher.run(&mut || described = error.described_by(&self.failure_descriptions))
    {
      Self::drop_caught(thrown, catcher);
    }
    described
  }

  /// Drops a caught failure's `payload` under `catcher`. A `Drop` that
  /// panics yields a new value, which is dropped the same way up to three
  /// times; the last one is let go without running its `Drop`.
  pub(crate) fn drop_caught(payload: Box<dyn Any + Send>, catcher: &dyn FailureCatcher) {
    let mut later = payload;
    for _ in 0..3 {
      let mut slot = Some(later);
      match catcher.run(&mut || drop(slot.take())) {
        | RunOutcome::Failed { payload: Some(next), .. } => later = next,
        | RunOutcome::Completed | RunOutcome::Failed { payload: None, .. } => return,
      }
    }
    let _leaked = ManuallyDrop::new(later);
  }

  /// Asks `watcher` to watch `target`.
  ///
  /// The `Watch` goes to the watcher, as Pekko sends the watch it asks for
  /// on behalf of the system guardian (`ActorRefProvider.scala:624`): the
  /// watcher registers it in its own run and sends the `Watch` of the watched
  /// actor from there (the second branch of `DeathWatch.addWatcher`).
  pub(crate) fn watch(&self, watcher: &ActorRef, target: &ActorRef) {
    if watcher != target {
      self.send_system_message(watcher, SystemMessage::Watch { watchee: target.clone(), watcher: watcher.clone() });
    }
  }

  /// Registers `watcher`, a reference without a mailbox, as a watcher of
  /// `target` and sends the `Watch`. Fails the guardian, as
  /// [`cell_watch`](Self::cell_watch) fails an actor, when it already watches
  /// `target` with a message of its own.
  fn non_cell_watch(&self, watcher: &ActorRef, target: &ActorRef) {
    if let Some(fn_state) = watcher.function_ref_state() {
      if fn_state.watch_outside(target) {
        self.maintain_address_terminated(watcher, fn_state.remote_references(), [target]);
        self.send_system_message(target, SystemMessage::Watch { watchee: target.clone(), watcher: watcher.clone() });
      }
    }
  }

  /// Asks `watcher` to stop watching `target`, in the watcher's own run as
  /// [`watch`](Self::watch) does.
  pub(crate) fn unwatch(&self, watcher: &ActorRef, target: &ActorRef) {
    if watcher != target {
      self.send_system_message(watcher, SystemMessage::Unwatch { watchee: target.clone(), watcher: watcher.clone() });
    }
  }

  /// Removes the watch of `target` by `watcher`, a reference without a
  /// mailbox, and sends the `Unwatch`.
  fn non_cell_unwatch(&self, watcher: &ActorRef, target: &ActorRef) {
    if let Some(fn_state) = watcher.function_ref_state() {
      let still_watched = fn_state.unwatch_outside(watcher, target);
      self.maintain_address_terminated(watcher, fn_state.remote_references(), [target]);
      if !still_watched {
        self.send_system_message(target, SystemMessage::Unwatch { watchee: target.clone(), watcher: watcher.clone() });
      }
    }
  }

  /// Runs every mailbox that has work, until nothing is left or a task of the
  /// wheel has come due, which the caller runs without the system's permit.
  pub(crate) fn run_until_idle(&self) {
    self.drive_until_idle(ManualExecutor::pop, || {
      let due = self.scheduler.needs_drive();
      if !due {
        self.fire_due_timers();
      }
      due
    });
  }

  /// Runs every task that is left, also one an executor of the pools runs,
  /// until nothing is left, as a caller that must finish the end itself does.
  /// It does not wait for the work of other contexts:
  /// [`pool_drain_decision`](Self::pool_drain_decision) tells the caller
  /// whether some of it is left.
  pub(crate) fn run_end_until_idle(&self) {
    self.drive_until_idle(ManualExecutor::pop_any, || {
      // The end of the system waits for no drive.
      self.fire_timers_due_by(&Some);
      false
    });
  }

  /// Runs the tasks that `pop` finds until none is left or `stops`, which is
  /// asked before each of them and fires the deadlines that are due, says so.
  fn drive_until_idle(
    &self,
    pop: impl Fn(&Arc<ManualExecutor<ActorCell>>) -> Option<CountedTask<ActorCell>>,
    stops: impl Fn() -> bool,
  ) {
    while !stops() {
      let Some(task) = pop(&self.manual) else {
        return;
      };
      self.run_task(task, None);
    }
  }

  /// Hands at most one normal message to an actor, and returns whether it did.
  pub(crate) fn run_one(&self) -> bool {
    self.fire_due_timers();
    self.run_one_ready()
  }

  /// Runs at most one ready task that no pool executor runs (manual/calling-thread
  /// dispatchers), without touching the timers or the tasks of a pool.
  pub(crate) fn run_one_manual_ready(&self) -> bool {
    self.run_one_ready()
  }

  /// Runs the mailboxes of hand-driven dispatchers that hold system messages,
  /// until none is left, so that every actor that has been started has handled
  /// its `Create` and every parent its `Supervise` (#2875).
  ///
  /// A run hands its actor at most one normal message. Normal messages that
  /// are left and due timers wait for the caller's drive, so an actor that
  /// keeps sending itself messages does not hold this call. `max_runs` ends it when the system work itself never does.
  pub(crate) fn drain_manual_system_work(&self, max_runs: usize) {
    for _ in 0..max_runs {
      let Some(task) = ManualExecutor::pop_system_work(&self.manual) else {
        return;
      };
      self.run_task(task, Some(Throughput::new(1)));
    }
  }

  /// Runs what is ready on the hand-driven dispatchers until nothing is left, but
  /// makes `max_runs` runs of at most one normal message each. So an actor that always
  /// has work, such as a guardian of the user, does not hold the caller.
  pub(crate) fn drive_at_most(&self, max_runs: usize) {
    for _ in 0..max_runs {
      self.fire_due_tasks();
      self.fire_due_timers();
      match ManualExecutor::pop(&self.manual) {
        | Some(task) => {
          self.run_task(task, Some(Throughput::new(1)));
        },
        | None if self.scheduler.needs_drive() => {},
        | None => return,
      }
    }
  }

  /// Runs what [`drain_manual_system_work`](Self::drain_manual_system_work) runs until
  /// `actor` has its cell, for a caller that needs the cell and may be the only one that
  /// drives the system (#2773). Returns whether it has one.
  pub(crate) fn run_system_work_until_started(&self, actor: &ActorRef, max_runs: usize) -> bool {
    let has_started = || actor.mailbox_endpoint().is_some_and(|mailbox| mailbox.is_started());
    for _ in 0..max_runs {
      if has_started() {
        break;
      }
      let Some(task) = ManualExecutor::pop_system_work(&self.manual) else {
        break;
      };
      self.run_task(task, Some(Throughput::new(1)));
    }
    has_started()
  }

  fn run_one_ready(&self) -> bool {
    while let Some(task) = ManualExecutor::pop(&self.manual) {
      if self.run_task(task, Some(Throughput::new(1))) {
        return true;
      }
    }
    false
  }

  /// Tries to hand deferred end-of-system work (`CoordinatedShutdown`) to the
  /// internal dispatcher pool thread. Returns `true` only when the pool
  /// accepted the ticket for asynchronous execution (not inline on the caller).
  /// Without a default executor it returns `false`, also when the internal
  /// dispatcher has threads: the guardians then run in the caller's drive, and
  /// the end would wait for it.
  pub(crate) fn try_hand_end_to_pool(&self) -> bool {
    self.manual.pool().is_some_and(|pool| pool.has_default_executor())
      && self.internal_task_executor.try_execute_async(Box::new(|| {}))
  }

  /// Runs one piece of work and returns whether it handed a normal message to
  /// an actor.
  pub(super) fn run_task(&self, taken: CountedTask<ActorCell>, budget: Option<Throughput>) -> bool {
    let (share, task) = taken.into_parts();
    if self.is_terminated() {
      drop(share);
      drop(task);
      return false;
    }
    // An unwind requests the end of the system before it releases the share, so
    // the work counts until then (`Mailbox.scala:262-272`, #2639).
    let fatal = FatalTerminateOnUnwind::new(self);
    let delivered = self.run_in_frame(task, budget);
    drop(share);
    fatal.disarm();
    delivered
  }

  /// Runs `task` and returns whether it handed a normal message to an actor.
  fn run_in_frame(&self, task: ManualTask<ActorCell>, budget: Option<Throughput>) -> bool {
    match task {
      | ManualTask::Run(run) => self.run_mailbox(run, budget),
      | ManualTask::TerminationCallbacks(callbacks) => {
        self.execute_termination_callbacks_and_complete(callbacks);
        false
      },
    }
  }

  /// Runs one mailbox, then does what the run left.
  fn run_mailbox(&self, run: MailboxRun<ActorCell>, budget: Option<Throughput>) -> bool {
    let mut env = self;
    let report = run.run(&mut env, budget);
    // The rest waits for the next drive, also for a calling-thread mailbox:
    // a run with a budget (`run_one`) stops after it (#259).
    if let MailboxOutcome::Again(again) = report.outcome {
      self.manual.submit_queued(ManualTask::Run(again));
    }
    self.finish_run();
    report.delivered > 0
  }

  /// Handles the messages of `run`, whose mailbox a thread got from its executor
  /// (`Mailbox.scala:262-272`), and leaves the mailbox scheduled. The thread
  /// makes it idle once it has left the system.
  ///
  /// What the end of a run owes the system comes after that, in
  /// [`follow_handed_run`](Self::follow_handed_run). Most runs owe nothing, so
  /// the thread hears here whether this one does.
  pub(super) fn run_handed_mailbox(&self, run: MailboxRun<ActorCell>) -> Option<HandledRun<ActorCell>> {
    if self.is_terminated() {
      return None;
    }
    self.fire_due_timers();
    // The run ends before an unwind requests the end, as in `run_task`.
    let fatal = FatalTerminateOnUnwind::new(self);
    let mut env = self;
    // Asked while the mailbox is still scheduled, which loses no wake-up. The end of
    // a run makes no parked ticket runnable, because nothing holds the tasks of the
    // list back, and `notify` hands the tickets over itself. The share of the run
    // wakes who waits for it as it goes (`ReservationTracker::release`). A timer that
    // comes due from here on waits for the next change of the system, like one that
    // comes due after the run.
    let has_follow_up = || self.moment_of_due_timer().is_some() || self.manual.has_parked_tickets();
    let handled = run.handle(&mut env, has_follow_up);
    fatal.disarm();
    Some(handled)
  }

  /// Does what comes after a run on a thread of an executor, now that the mailbox
  /// is idle. When messages are left, the same reference to the mailbox goes
  /// back to the executor through `link`, in `again`.
  pub(super) fn follow_handed_run(&self, again: Option<MailboxRun<ActorCell>>, link: &ExecutorLink<ActorCell>) {
    let fatal = FatalTerminateOnUnwind::new(self);
    if let Some(refusal) = again.and_then(|again| link.hand_over(again)) {
      self.report_uncaught_rejection(refusal);
    }
    self.finish_run();
    fatal.disarm();
    self.manual.hand_parked_tickets_over();
  }

  /// Ends the system for a panic that escapes a run on a thread that has left
  /// the system already.
  pub(crate) fn end_for_escaped_panic(&self) {
    drop(FatalTerminateOnUnwind::new(self));
  }

  /// Returns how long one sleep for an arrival may last. Several callers may
  /// sleep on the one arrival signal at once, and one that wakes takes the
  /// signal from the others; each sleep is kept short so that the others look
  /// again for work (#256, #1224).
  fn arrival_sleep(wait: Duration) -> Duration {
    wait.min(SHARED_ARRIVAL_SLICE)
  }

  /// Does what a run left, now that the actor is back in its mailbox.
  fn finish_run(&self) {
    self.fire_due_timers();
  }

  /// Hands one normal message to the actor of `cell` (Pekko's `ActorCell.invoke`).
  fn invoke(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, envelope: Envelope) -> Next {
    let (message, sender) = envelope.into_message();
    if cell.has_failed_message() {
      self.replace_failed_message(cell, None);
    }
    let kind = MessageKind::of(&message);
    #[cfg(feature = "test-support")]
    if kind == MessageKind::ActorControl {
      if let Some(control) = message.downcast_ref::<ActorControl>() {
        return self.invoke_actor_control(cell, &message, control);
      }
    }
    // Before and after, the receive timeout looks at the message that arrived,
    // whatever `receive` gets in its place. The parent is told of a failure
    // before the timeout is scheduled again (`ActorCell.scala:570-584`).
    let Ok((message, arrived_type)) = self.receive_timeout_type(cell, message) else {
      // The exception ends the run of Pekko's mailbox (`Mailbox.scala:262-293`).
      return Next::Yield;
    };
    let timeout_begun = self.receive_timeout_begin(cell, arrived_type);
    if let Some(failure) = self.receive_message(cell, mailbox, message, kind, sender) {
      let (outcome, death_pact, failed_message) = *failure;
      self.handle_receive_outcome(cell, mailbox, outcome, death_pact, failed_message);
    }
    self.receive_timeout_end(cell, arrived_type, timeout_begun);
    self.fire_due_timers();
    Next::Continue
  }

  /// Records or clears the failed message of `cell`, and drops the one that a resumed actor
  /// still keeps.
  #[cold]
  #[inline(never)]
  fn replace_failed_message(&self, cell: &mut ActorCell, failed_message: Option<FailedMessage>) {
    if let Some(replaced) = cell.replace_failed_message(failed_message) {
      self.drop_leftovers(cell, Leftover::of_message(replaced));
    }
  }

  /// Drops `failure`, which the actor of `cell` is done with, each of its errors by itself. A
  /// second panic in the same run of the catcher would abort the process.
  fn drop_failure(&self, cell: &ActorCell, failure: Failure) {
    self.drop_leftovers(cell, Leftover::of_failure(failure));
  }

  /// Drops the cause of a restart or a resume as [`drop_failure`](Self::drop_failure) does a
  /// failure.
  fn drop_cause(&self, cell: &ActorCell, cause: RestartCause) {
    self.drop_leftovers(cell, Leftover::of_restart(cause));
  }

  /// Drops `leftovers` one by one, as [`drop_handled`](Self::drop_handled) does a single value.
  fn drop_leftovers(&self, cell: &ActorCell, leftovers: DropOneByOne<Vec<Leftover>>) {
    let _frame = CellFrame::enter(cell.activity(), self.effective_context_id());
    self.drop_values(&cell.self_ref(), leftovers);
  }

  /// Drops `value`, which the actor of `cell` is done with, in a frame of the actor and under
  /// the failure catcher.
  ///
  /// The drop is code of the user. Pekko leaves the value to the garbage collector, which fails
  /// nobody, so a panic is published and the actor goes on (2026-12-31, #3907).
  fn drop_handled<T>(&self, cell: &ActorCell, value: T) {
    let _frame = CellFrame::enter(cell.activity(), self.effective_context_id());
    self.drop_termination_field(&cell.self_ref(), Some(value));
  }

  /// Tells the parent of `cell` when handling a message failed, and leaves
  /// `failed_message` for the restart.
  #[cold]
  #[inline(never)]
  fn handle_receive_outcome(
    &self,
    cell: &mut ActorCell,
    mailbox: &Mailbox<ActorCell>,
    outcome: HookOutcome,
    death_pact: Option<DeathPactError>,
    failed_message: FailedMessage,
  ) {
    let HookOutcome::Failed(failure) = outcome else {
      return;
    };
    let ActorHookFailure { message, cause_type, cause, .. } = *failure;
    let cause = cause.map(ErrorCause::from_actor_error);
    cell.set_failed_message(Some(failed_message));
    // A stop after a reply, which the message asked for before it failed,
    // wins: its `Terminate` is queued, and no decision applies.
    if cell.has_deferred_replies() {
      self.drop_leftovers(cell, DropOneByOne(cause.into_iter().flat_map(Leftover::of_error).collect()));
      return;
    }
    let (kind, cause_name, message, cause_type, cause_payload) = match death_pact {
      | Some(exception) => (
        FailureKind::DeathPact,
        DEATH_PACT_CAUSE,
        Some(String::from(exception.message())),
        any::type_name::<DeathPactError>(),
        Some(ErrorCause::from_payload(Box::new(exception))),
      ),
      | None if cause.as_ref().is_some_and(ErrorCause::is::<ActorInitializationError>) => {
        (FailureKind::Initialization, ACTOR_INITIALIZATION_CAUSE, message, cause_type, cause)
      },
      | None => (FailureKind::MessageHandling, cause_type, message, cause_type, cause),
    };
    let child = cell.self_ref();
    let origin = Self::raised_initialization(cause_payload.as_ref(), &child);
    let initialization_path = (kind == FailureKind::Initialization).then(|| Arc::new(origin));
    let failure = Failure {
      child,
      kind,
      cause_name,
      message,
      cause_type,
      causes: DropBoth::new(cause_payload, None),
      original_actor: None,
      initialization_path,
      escalation: false,
    };
    self.handle_invoke_failure(cell, mailbox, failure, &[]);
  }

  /// Returns the actor that an [`ActorInitializationError`] in `cause` names, with
  /// the wrapper that its text needs. One without a reference is taken as a
  /// failure of `child`, which raised it.
  fn raised_initialization(cause: Option<&ErrorCause>, child: &ActorRef) -> CauseOrigin {
    let raised = cause.and_then(|cause| cause.with_ref(ActorInitializationError::clone).ok().flatten());
    let Some(raised) = raised else {
      return CauseOrigin::new(child.path(), InitializationWrapper::Raised);
    };
    CauseOrigin::of(&raised, child, InitializationWrapper::Raised)
  }

  /// Hands `message`, which is of `kind`, to the cell itself or to its actor,
  /// once the envelope of a timer is opened and a stale one dropped
  /// (`Timers.aroundReceive`).
  ///
  /// Returns `None` when nothing is left to do, and otherwise how the handling
  /// ended, with the record that a failure leaves in the cell.
  fn receive_message(
    &self,
    cell: &mut ActorCell,
    mailbox: &Mailbox<ActorCell>,
    mut message: Message,
    kind: MessageKind,
    sender: ActorRef,
  ) -> Option<Box<(HookOutcome, Option<DeathPactError>, FailedMessage)>> {
    if kind == MessageKind::TimerTick {
      let header = TimerSchedulerImpl::extract_timer_msg(&message)?;
      let opened = match cell.intercept_timer_msg(header) {
        | TimerInterceptOutcome::Deliver(opened) => Ok(opened),
        | TimerInterceptOutcome::Removed => {
          Err(self.log_discarded_timer(|| format!("Received timer [{}] that has been removed, discarding", header.key)))
        },
        | TimerInterceptOutcome::OldInstance => Err(
          self
            .log_discarded_timer(|| format!("Received timer [{}] from old restarted instance, discarding", header.key)),
        ),
        | TimerInterceptOutcome::OldGeneration { expected } => Err(self.log_discarded_timer(|| {
          format!(
            "Received timer [{}] from old generation [{}], expected generation [{}], discarding",
            header.key, header.generation, expected
          )
        })),
      };
      let opened = match opened {
        | Ok(opened) => opened,
        | Err(HookOutcome::Completed) => return None,
        | Err(failed) => {
          let sender = sender.or_dead_letters(|| self.dead_letters());
          return Some(Box::new((failed, None, FailedMessage::new(sender, message, cell.next_delivery()))));
        },
      };
      if let MessageKind::AutoReceived(kind) = MessageKind::of(&opened) {
        return self.auto_receive_message(cell, mailbox, (opened, kind), Some(message), sender);
      }
      message = opened;
    } else if let MessageKind::AutoReceived(kind) = kind {
      return self.auto_receive_message(cell, mailbox, (message, kind), None, sender);
    }
    cell.receive(self, message, None, sender, self.raw_failure_catcher(), Some(&self.failure_descriptions))
  }

  /// Logs that a message of a timer is dropped. Pekko does so in `aroundReceive`
  /// (`Timers.scala:51-63`), so a failure of a subscriber is one of the actor.
  fn log_discarded_timer(&self, line: impl FnOnce() -> String) -> HookOutcome {
    self.run_actor_hook(|| {
      self.log_of_timers(LogLevel::Debug, line);
      Ok(())
    })
  }

  /// Handles a message that the cell receives itself, with its kind (Pekko's
  /// `ActorCell.autoReceiveMessage`), and returns what
  /// [`receive_message`](Self::receive_message) does.
  ///
  /// `timer_msg` is the envelope of the timer that brought `message`. The log
  /// then names the actor itself as the sender, but the envelope stays the
  /// current message, and an `Identify` is answered to its sender
  /// (`Timers.scala:55-56`). A message without a sender names the dead letters
  /// here, as every envelope of Pekko does.
  fn auto_receive_message(
    &self,
    cell: &mut ActorCell,
    mailbox: &Mailbox<ActorCell>,
    (message, kind): (Message, AutoReceivedKind),
    timer_msg: Option<Message>,
    sender: ActorRef,
  ) -> Option<Box<(HookOutcome, Option<DeathPactError>, FailedMessage)>> {
    let sender = sender.or_dead_letters(|| self.dead_letters());
    let from_itself = timer_msg.is_some().then(|| cell.self_ref());
    self.publish_auto_receive(cell, &message, from_itself.as_ref().unwrap_or(&sender));
    let outcome = match kind {
      | AutoReceivedKind::Terminated => {
        let (message, current) = self.prepare_terminated_message(cell, message, timer_msg)?;
        return cell.receive(
          self,
          message,
          current,
          sender,
          self.raw_failure_catcher(),
          Some(&self.failure_descriptions),
        );
      },
      | AutoReceivedKind::AddressTerminated => {
        self.cell_address_terminated(cell, &message);
        return None;
      },
      | AutoReceivedKind::Kill => {
        let delivery = cell.next_delivery();
        self.invoke_kill(cell, mailbox, FailedMessage::new(sender, timer_msg.unwrap_or(message), delivery));
        return None;
      },
      | AutoReceivedKind::PoisonPill => {
        // Only the end of the system closes the mailbox during a run, and it stops the actor by itself.
        drop(mailbox.system_enqueue(SystemMessage::Terminate));
        return None;
      },
      | AutoReceivedKind::Selection => {
        let selection = message.downcast_ref::<ActorSelectionMessage>()?;
        if selection.elements().is_empty() {
          let selected = selection.message().clone();
          let kind = MessageKind::of(&selected);
          let failure = self.receive_message(cell, mailbox, selected, kind, sender);
          // The envelope may hold the last reference to the message by now.
          self.drop_handled(cell, message);
          return failure;
        }
        self.invoke_selection(cell, selection, &sender)
      },
      | AutoReceivedKind::Identify => self.invoke_identify(cell, message.downcast_ref::<Identify>()?, &sender),
    };
    if matches!(outcome, HookOutcome::Completed) {
      self.drop_handled(cell, message);
      return None;
    }
    let current = match timer_msg {
      | Some(timer_msg) => {
        self.drop_handled(cell, message);
        timer_msg
      },
      | None => message,
    };
    Some(Box::new((outcome, None, FailedMessage::new(sender, current, cell.next_delivery()))))
  }

  /// Takes the snapshot `cell`'s instance publishes for a test's read,
  /// under the catcher when one is set; a snapshot that panics reads as
  /// none.
  #[cfg(feature = "test-support")]
  fn caught_probe_snapshot(&self, cell: &ActorCell) -> Option<Box<dyn Any + Send + Sync>> {
    match self.failure_catcher() {
      | Some(catcher) => {
        let mut taken = None;
        drop(DropOneByOne(Some(catcher.run(&mut || taken = cell.probe_snapshot()))));
        taken
      },
      | None => cell.probe_snapshot(),
    }
  }

  #[cfg(feature = "test-support")]
  fn invoke_actor_control(&self, cell: &mut ActorCell, message: &Message, control: &ActorControl) -> Next {
    let key = cell.key();
    let payload_type = message.receive_timeout_type_id();
    let timeout_check = control.check_receive_timeout.then(|| self.receive_timeout_begin(cell, Some(payload_type)));
    if let Some(handle) = cell.handle().cloned() {
      let snapshot = self.caught_probe_snapshot(cell);
      let setting = self.receive_timeout_setting(key);
      handle.note_probe(control.sequence, snapshot, setting);
    }
    if let Some(begun) = timeout_check {
      self.receive_timeout_end(cell, Some(payload_type), begun);
    }
    self.fire_due_timers();
    Next::Continue
  }

  fn invoke_kill(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, failed_message: FailedMessage) {
    cell.set_failed_message(Some(failed_message));
    let failure = Failure {
      child: cell.self_ref(),
      kind: FailureKind::Killed,
      cause_name: ACTOR_KILLED_CAUSE,
      message: Some(ACTOR_KILLED_MESSAGE.to_string()),
      cause_type: any::type_name::<ActorKilledError>(),
      causes: DropBoth::new(
        Some(ErrorCause::from_payload(Box::new(ActorKilledError::new(ACTOR_KILLED_MESSAGE)))),
        None,
      ),
      original_actor: None,
      initialization_path: None,
      escalation: false,
    };
    self.handle_invoke_failure(cell, mailbox, failure, &[]);
  }

  /// Resolves the rest of a selection that `cell` received
  /// (`ActorCell.receiveSelection`, `ActorCell.scala:603-607`). An element that
  /// is no name fails the cell, as an exception out of `receiveSelection` does.
  fn invoke_selection(&self, cell: &ActorCell, selection: &ActorSelectionMessage, sender: &ActorRef) -> HookOutcome {
    let _frame = CellFrame::enter(cell.activity(), self.effective_context_id());
    let anchored = self.anchored_selection(cell.self_ref(), Vec::new());
    self.run_actor_hook(|| {
      anchored.resume(&self.tree, selection, sender.clone())?;
      Ok(())
    })
  }

  fn invoke_identify(&self, cell: &ActorCell, identify: &Identify, sender: &ActorRef) -> HookOutcome {
    // Pekko's `autoReceiveMessage` answers `Identify` before the
    // behaviour sees it, and `NotInfluenceReceiveTimeout` keeps the
    // deadline as it was.
    let _frame = CellFrame::enter(cell.activity(), self.effective_context_id());
    let target = cell.self_ref();
    let identity = Message::new(ActorIdentity::from_message(identify.message_id().clone(), Some(target.clone())));
    self.run_actor_hook(|| {
      sender.send_message(identity, target);
      Ok(())
    })
  }

  /// Takes the queued notice of an arrived `Terminated`, and returns the
  /// message for `receive` with the one that is current meanwhile, if that is
  /// another (Pekko's `receivedTerminated`). A `watch_with` message takes the
  /// place of the `Terminated` in both, so the cell never acts on it. Returns
  /// `None` when no notice is queued, which drops the message.
  fn prepare_terminated_message(
    &self,
    cell: &mut ActorCell,
    message: Message,
    timer_msg: Option<Message>,
  ) -> Option<(Message, Option<Message>)> {
    let watch_key = message.downcast_ref::<Terminated>()?.target().watch_key();
    let notice = cell.watching().take_terminated(&watch_key)?;
    self.account_for_removed_notice(Some(&notice));
    Some(match notice.into_custom() {
      | Some(custom) => (custom, None),
      | None => (message, timer_msg),
    })
  }

  /// Waits at most `max` for work: a mailbox to run, a message that reached a
  /// function reference, or a task of the scheduler that waits for the next
  /// drive.
  ///
  /// On a boundary without a wake signal nothing can wake the caller, so this
  /// looks once and returns.
  pub(crate) fn await_envelope(&self, max: Duration) -> bool {
    self.fire_due_timers();
    let arrived = self.arrivals.as_ref().map_or(0, |arrivals| arrivals.count());
    let has_work = |shared: &Self| {
      shared.manual.has_runnable()
        || shared.has_internal_tasks()
        || shared.arrivals.as_ref().is_some_and(|arrivals| arrivals.count() != arrived)
        || shared.scheduler.needs_drive()
    };
    if has_work(self) {
      return true;
    }
    let Some(arrivals) = self.arrivals.clone() else {
      return false;
    };
    let wait_cap = self.time_until_next_timer().map_or(max, |wait| max.min(wait));
    let use_boundary_clock = self.earliest_timer_deadline().is_none() && self.boundary.monotonic_time().is_some();
    let wait_clock = |shared: &Self| {
      if use_boundary_clock {
        shared.boundary.monotonic_time()
      } else {
        shared.now_opt()
      }
    };
    // A caller that sleeps without the permit (#256) may find on waking
    // that another thread set a timer it must not sleep past; it returns, and
    // its caller waits again against the new deadline.
    let first_timer = self.earliest_timer_deadline();
    let timers_moved = |shared: &Self| shared.earliest_timer_deadline() != first_timer;
    let Some(start) = wait_clock(self) else {
      while arrivals.wait(wait_cap) {
        if has_work(self) || timers_moved(self) {
          return has_work(self);
        }
      }
      return has_work(self);
    };
    let wait_cap = match self.earliest_timer_deadline() {
      | Some(deadline) if deadline <= start => {
        self.fire_due_timers();
        return has_work(self);
      },
      | Some(deadline) => max.min(deadline - start),
      | None => max,
    };
    let deadline = start.saturating_add(wait_cap);
    let mut unchanged_waits = 0_u32;
    loop {
      let now = wait_clock(self).unwrap_or(deadline);
      if now >= deadline {
        self.fire_due_timers();
        return has_work(self);
      }
      let remaining = deadline - now;
      let slice = Self::arrival_sleep(remaining);
      let signaled = arrivals.wait(slice);
      self.fire_due_timers();
      if has_work(self) {
        return true;
      }
      if timers_moved(self) {
        return false;
      }
      if !signaled && slice >= remaining {
        return has_work(self);
      }
      if wait_clock(self).is_some_and(|reading| reading > now) {
        unchanged_waits = 0;
      } else {
        unchanged_waits += 1;
        if unchanged_waits >= 128 {
          return has_work(self);
        }
      }
    }
  }

  /// Starts the ordinary end of the system and returns at once.
  ///
  /// Mirrors Pekko's `ActorSystemImpl.finalTerminate` (`ActorSystem.scala:1143-1148`):
  /// marks the system as told to end, unsubscribes and stops the dead-letter listener if
  /// still registered and dead letters are not logged during shutdown, and sends
  /// `Terminate` to `/user`. Termination then cascades through `/user` ->
  /// `/system` (hooks + loggers) -> `/` -> `BubbleWalker` -> termination
  /// callbacks on the default dispatcher -> scheduler close -> `when_terminated`.
  pub(crate) fn begin_termination(&self) {
    self.settle_attention.raise_end();
    if self.is_terminated() {
      return;
    }
    let listener = self.inner.with(|s| {
      let first = if s.dead_letter_listener_stops_first { s.dead_letter_listener.take() } else { None };
      first.and_then(|listener| listener.upgrade()).map(|listener| (listener, s.event_stream.clone()))
    });
    if let Some((listener, stream)) = listener {
      if let Some(stream) = stream {
        stream.unsubscribe_all(Some(listener.clone()));
      }
      self.stop(&listener);
    }
    self.stop(self.user_guardian());
  }

  fn cleanup_tables_and_boundary(&self) {
    self.routes_closed.store(true, Ordering::SeqCst);
    execution_host::settle_unwind(
      || self.end_reply_deadlines_at_termination(),
      || execution_host::ignore_unwind(|| self.close_tables_and_boundary()),
    );
    self.close_tables_and_boundary();
  }

  /// Closes what the routes led to. Once the tree is drained nothing finds its
  /// actors again, so what still has to close is guarded before the first step
  /// that drops what the user gave (#101).
  fn close_tables_and_boundary(&self) {
    self.address_terminated_topic.clear();
    let (orphaned, teams) = self.inner.with(|s| {
      let orphaned = mem::take(&mut s.orphaned_stopping);
      self.has_orphaned_stopping.store(false, Ordering::Release);
      let teams: Vec<_> = s.dispatcher_instances.values_mut().filter_map(|instance| instance.team.take()).collect();
      (orphaned, teams)
    });
    let (actors, fn_refs, deferred) = self.drain_tree_for_stop_all(orphaned);
    let mut open_teams = RestOnUnwind::new(&teams, |(team, ..)| drop(team.end()));
    let mut watches = WatchesOnUnwind::new(self, &fn_refs);
    let open_mailboxes = RestOnUnwind::mailboxes(&actors);
    Self::close_function_refs_for_stop_all(&fn_refs);
    let dropped_watchers = watches.take_from_functions();
    let held = Self::close_actor_mailboxes_for_stop_all(open_mailboxes);
    let shared: Vec<_> = open_teams.rest.by_ref().map(|(team, ..)| team.end()).collect();
    drop(open_teams);
    let tasks = self.manual.close();
    drop(dropped_watchers);
    watches.release_non_cell_watches();
    drop(watches);
    drop(fn_refs);
    Self::drop_in_order(held);
    drop(shared);
    drop(teams);
    drop(tasks);
    drop(actors);
    self.tree.clear();
    self.queued_notices.store(0, Ordering::Relaxed);
    self.has_termination_callbacks.store(false, Ordering::Release);
    self.clear_scheduled_on_stop_all();
    self.close_boundary_once();
    drop(deferred);
  }

  fn drain_tree_for_stop_all(
    &self,
    orphaned: BTreeMap<ActorKey, WeakActorRef>,
  ) -> (Vec<ActorRef>, Vec<ActorRef>, Vec<DeferredDrops>) {
    let mut roots = vec![self.root_guardian.clone(), self.user_guardian().clone(), self.system_guardian.clone()];
    for weak in orphaned.into_values() {
      if let Some(actor) = weak.upgrade() {
        roots.push(actor);
      }
    }
    Self::drain_trees(roots, &self.dead_letters)
  }

  /// Takes the actors and function references out of the trees below `stack`.
  fn drain_trees(
    mut stack: Vec<ActorRef>,
    dead_letters: &ActorRef,
  ) -> (Vec<ActorRef>, Vec<ActorRef>, Vec<DeferredDrops>) {
    let mut actors = Vec::new();
    let mut fn_refs = Vec::new();
    let mut deferred = Vec::new();
    while let Some(current) = stack.pop() {
      if let Some(node) = current.actor_node() {
        if node.claim_inactive() {
          actors.push(current.clone());
        }
      }
      if let Some(hub) = current.children_hub() {
        let (children, refs, drops) = hub.clear_on_terminate();
        stack.extend(children);
        // The dead letters stay open: they take what the rest of the end drops.
        fn_refs.extend(refs.into_iter().filter(|reference| reference != dead_letters));
        deferred.push(drops);
      }
    }
    (actors, fn_refs, deferred)
  }

  fn close_function_refs_for_stop_all(fn_refs: &[ActorRef]) {
    let mut open = RestOnUnwind::new(fn_refs, Self::close_function_ref_for_stop_all);
    open.rest.by_ref().for_each(Self::close_function_ref_for_stop_all);
  }

  fn close_function_ref_for_stop_all(reference: &ActorRef) {
    if let Some(function) = reference.function() {
      function.close();
    }
  }

  fn close_actor_mailboxes_for_stop_all(
    mut open: RestOnUnwind<'_, ActorRef>,
  ) -> DropOneByOne<Vec<CloseDrain<ActorCell>>> {
    let mut held = DropOneByOne(Vec::new());
    held.extend(open.rest.by_ref().filter_map(Self::close_actor_mailbox_for_stop_all));
    held
  }

  fn close_actor_mailbox_for_stop_all(actor: &ActorRef) -> Option<CloseDrain<ActorCell>> {
    // A run on another thread may have the actor.
    let mut drain = actor.mailbox_endpoint().map(|mailbox| mailbox.cut_off());
    if let Some(drain) = &mut drain {
      drain.messages.extend(actor.take_held());
    }
    drop(actor.actor_node().and_then(|node| node.take_deferred_pool()));
    drain
  }

  fn clear_scheduled_on_stop_all(&self) {
    let (dropped_rest, receive_timeout_tasks, scheduled_router_deadlines) = self.inner.with(|s| {
      let receive_timeouts = mem::take(&mut s.receive_timeouts);
      let receive_timeout_tasks = mem::take(&mut s.receive_timeout_tasks);
      s.receive_timeout_index.clear();
      s.receive_timeout_indexed.clear();
      let scheduled_router_deadlines = mem::take(&mut s.scheduled_router_deadlines);
      let queued_callbacks =
        if s.driving_termination_callbacks { VecDeque::new() } else { mem::take(&mut s.termination_callback_queue) };
      let callbacks = (mem::take(&mut s.termination_callbacks), queued_callbacks);
      ((receive_timeouts, callbacks), receive_timeout_tasks, scheduled_router_deadlines)
    });
    for (_, handle) in receive_timeout_tasks.into_values() {
      if let Some(handle) = handle {
        handle.cancel();
      }
    }
    for (expire, handle) in scheduled_router_deadlines.into_values() {
      if let Some(handle) = handle {
        handle.cancel();
      }
      drop(expire);
    }
    drop(dropped_rest);
  }

  /// Asks the boundary the system was created with to close, once.
  ///
  /// A failed close is reported like a failed termination callback, so a log
  /// handler that panics at the report lets the end of the system fail.
  fn close_boundary_once(&self) {
    if self.inner.with(|s| mem::replace(&mut s.boundary_close_attempted, true)) {
      return;
    }
    let boundary = &self.boundary;
    let Some(catcher) = self.failure_catcher() else {
      boundary.close();
      return;
    };
    let RunOutcome::Failed { message, payload, .. } = catcher.run(&mut || boundary.close()) else {
      return;
    };
    // The log gets the text.
    drop(DropOneByOne(payload));
    let error = match message {
      | Some(message) => format!("the shard boundary failed to close: {message}"),
      | None => String::from("the shard boundary failed to close"),
    };
    let reported = catcher.run(&mut || {
      self.publish_failure_event(Error::new(self.own_log_source(), SYSTEM_LOG_CLASS, &error));
    });
    self.fail_termination(Self::raised(reported));
  }

  /// Closes the scheduler once, after the last termination callback and before
  /// `when_terminated` completes (`ActorSystem.scala:1093`,
  /// `AbstractDispatcher.scala:245-259, 287-305`), and then shuts the
  /// executors of the dispatchers down. An error of the scheduler is published
  /// like a panic of its `close`, and a log handler that panics at it fails the
  /// end as well.
  fn stop_scheduler_only(&self) {
    if !self.inner.with(|s| !mem::replace(&mut s.scheduler_stopped, true)) {
      return;
    }
    let mut failed = None;
    self.report_unwind(|| failed = self.scheduler.close().err());
    if let Some(error) = failed {
      self.report_end(|| self.publish_scheduler_close_error(error));
    }
    self.report_unwind(|| {
      if let Some(pool) = self.manual.pool() {
        pool.shutdown();
      }
    });
    self.report_unwind(|| self.dispatcher_execution_context.shutdown());
  }

  /// Clears and drops any `self_keep_alive` handle outside `self.inner`, and lets go of the
  /// work that waits for a system that nobody else holds.
  pub(crate) fn clear_self_keep_alive(&self) {
    let keep_alive = self.inner.with(|s| {
      s.keep_alive_closed = true;
      s.driver_owns_keep_alive = false;
      s.self_keep_alive.take()
    });
    if let Some((executor, extensions)) = keep_alive {
      self.release_waiting_work();
      drop(extensions);
      drop(executor);
    }
  }

  /// Runs `step`, and reports a panic as the default dispatcher reports a
  /// termination callback that throws (`ActorSystem.scala:1354`). It never
  /// unwinds, so the end may run it while its caller's thread unwinds. When the
  /// report panics, the end of the system fails with that panic.
  ///
  /// The event is made and published in one catcher, and this frame keeps it
  /// until then, as [`publish_caught_failure`](Self::publish_caught_failure)
  /// does. What comes before only reads the type and the text of the payload, and
  /// moves the payload to where its drop is quiet.
  fn report_unwind(&self, step: impl FnOnce()) {
    let Err(payload) = catch_unwind(step) else {
      return;
    };
    let (cause_type, message) = execution_host::describe_panic_payload(payload.as_ref());
    let cause = ErrorCause::from_payload(payload);
    let mut owner = None;
    self.report_end(|| {
      let error = Self::dispatch_failure(cause_type, message).with_captured_cause(cause);
      self.report_dispatch_failure(owner.insert(error).clone());
    });
    execution_host::ignore_unwind(|| drop(owner));
  }

  /// Runs `report`, which reports a failure of the end, and lets the end of the
  /// system fail with what it raises. It never unwinds.
  fn report_end(&self, report: impl FnOnce()) {
    let raised = catch_unwind(report).err().map(ActorError::from_panic_payload);
    execution_host::ignore_unwind(|| self.fail_termination(raised));
  }

  /// Returns whether the system enables process exit on fatal errors.
  pub(crate) const fn exit_on_fatal_error(&self) -> bool {
    self.fatal_error_settings.exit_on_fatal_error()
  }

  /// Returns whether the system has been terminated.
  pub(crate) fn is_terminated(&self) -> bool {
    self.routes_closed.load(Ordering::SeqCst)
  }

  /// Returns the contexts whose blocking waits may drive this system.
  #[cfg(feature = "blocking-api")]
  pub(crate) fn wait_drivers(&self) -> Arc<WaitDrivers> {
    Arc::clone(self.termination.wait_drivers())
  }

  /// Returns the actor tree of this system, where an ask to an actor of the
  /// system registers its reply address under `/temp`.
  pub(crate) fn temp_container_tree(&self) -> Arc<ActorTree> {
    Arc::clone(&self.tree)
  }

  /// Returns what a handle that names no actor of this system knows of it.
  pub(crate) fn boundary_gate(&self) -> BoundaryGate {
    let gate = match self.manual.owner() {
      | Some(owner) => BoundaryGate::detached().with_owner(Arc::clone(owner)),
      | None => BoundaryGate::detached(),
    };
    let gate = gate.with_dead_letters(self.dead_letters_weak());
    #[cfg(feature = "blocking-api")]
    let gate = gate.with_wait_drivers(Arc::clone(self.termination.wait_drivers()));
    gate
  }

  /// Returns a handle that observes the end of this system.
  pub(crate) fn termination_future(&self) -> TerminationFuture {
    self.termination.clone()
  }

  /// Returns whether the actor behind `target` has ended.
  pub(crate) fn is_actor_terminated(&self, target: &ActorRef) -> bool {
    !self.is_live(target)
  }

  pub(crate) fn stopped_noop_ref(&self, old: &ActorRef) -> ActorRef {
    assert!(
      self.is_local(old) && self.is_actor_terminated(old),
      "expected a stopped actor on this shard: {}",
      old.path()
    );
    old.detached_noop()
  }

  /// Returns the shard key of this system.
  pub(crate) fn system_key(&self) -> usize {
    self.manual.key()
  }

  /// Checks that the system still starts actors.
  ///
  /// # Errors
  ///
  /// Returns [`ActorSpawnError::Terminating`] once the system has been
  /// terminated (`dungeon/Children.scala:313-314`).
  pub(super) fn ensure_running(&self) -> Result<(), ActorSpawnError> {
    if self.is_terminated() {
      return Err(ActorSpawnError::Terminating);
    }
    Ok(())
  }

  /// Routes `message`, whose selection named no actor at `path`, through the
  /// dead letter rules.
  pub(crate) fn route_unresolved_selection(&self, path: ActorPath, message: Message, sender: ActorRef) {
    self.dead_letters_shared.route_unresolved(message, sender, self.empty_ref(path), &self.dead_letters);
  }

  /// Returns whether `target` is live (has not terminated), as Pekko's
  /// `ActorRef.isTerminated` asks the reference itself
  /// (`ActorRef.scala:361`, `dungeon/Dispatch.scala:71`,
  /// `ActorRefProvider.scala:545-605`, `pattern/AskSupport.scala:648`).
  pub(super) fn is_live(&self, target: &ActorRef) -> bool {
    if !target.is_local() {
      // `RemoteActorRef.isTerminated` (`RemoteActorRefProvider.scala:764`).
      return true;
    }
    if self.owns(target) || self.is_guardian(target) {
      return self.is_live_own(target);
    }
    if let Some(owner) = target.system_tables() {
      return owner.is_live_own(target);
    }
    !target.is_terminated()
  }

  fn is_live_own(&self, target: &ActorRef) -> bool {
    if let Some(mailbox) = target.mailbox_endpoint() {
      return !mailbox.has_ended();
    }
    if let Some(fn_state) = target.function_ref_state() {
      return fn_state.is_live();
    }
    if target == self.dead_letters.as_ref() {
      return self.root_children.contains_function_ref(target);
    }
    false
  }

  /// Resolves `path` by walking each parent's [`ChildrenHub`] from the root
  /// guardian, matching cell children first and falling back to function
  /// references (`ActorRefProvider.scala:636-655`, `ActorRef.scala:400-420`,
  /// `dungeon/Children.scala:230-245`). Does not filter out closed mailboxes so
  /// a stopped child stays reachable until its parent removes its name (#2607).
  fn resolve_path_in_tree(&self, path: &ActorPath, requested: UidSelector) -> Option<ActorRef> {
    if path.root() != self.root.root() || path == &self.root {
      return None;
    }
    let elements: Vec<String> = path.elements().into_iter().filter(|segment| !segment.is_empty()).collect();
    if elements.is_empty() {
      return None;
    }
    let mut current = self.root_guardian.clone();
    for (index, element) in elements.iter().enumerate() {
      let uid = if index + 1 == elements.len() { requested } else { UidSelector::ANY };
      current = current.children_hub()?.get_single_child(true, element, uid)?;
    }
    Some(current)
  }

  /// Returns whether `target` is one of the system's three guardians (`/`,
  /// `/user`, or `/system`).
  pub(super) fn is_guardian(&self, target: &ActorRef) -> bool {
    target == &self.root_guardian || target == self.user_guardian() || target == &self.system_guardian
  }

  /// Returns whether `target` is one of the built-in guardians (`/`, `/system`,
  /// or built-in `/user`).
  fn is_builtin_guardian(&self, target: &ActorRef) -> bool {
    target == &self.root_guardian || self.builtin_user_guardian() == Some(target) || target == &self.system_guardian
  }

  /// Fails `cell` with the panic that its handling of a system message raised
  /// (`ActorCell.scala:541-544`).
  pub(super) fn fail_with_panic(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, payload: PanicPayload) {
    // A resizer may return its error instead of raising it.
    let (cause_type, message) = match payload.downcast_ref::<ActorError>() {
      | Some(error) => (error.cause_type(), error.text()),
      | None => execution_host::describe_panic_payload(payload.as_ref()),
    };
    self.fail_with_cause(cell, mailbox, (cause_type, message, Some(ErrorCause::from_payload(payload))));
  }

  /// Fails `cell` with a failure of its own of the type `cause_type`, which has the text `message`
  /// and, where a catcher has kept it, the value `cause`.
  fn fail_with_cause(
    &self,
    cell: &mut ActorCell,
    mailbox: &Mailbox<ActorCell>,
    (cause_type, message, cause): (&'static str, Option<String>, Option<ErrorCause>),
  ) {
    let failure = Failure {
      child: cell.self_ref(),
      kind: FailureKind::MessageHandling,
      cause_name: cause_type,
      message,
      cause_type,
      causes: DropBoth::new(cause, None),
      original_actor: None,
      initialization_path: None,
      escalation: false,
    };
    self.handle_invoke_failure(cell, mailbox, failure, &[]);
  }

  /// Handles a failure of `cell` inside its own run (Pekko's `handleInvokeFailure`). When
  /// that throws as well, the actor [stops](Self::stop_in_emergency).
  pub(super) fn handle_invoke_failure(
    &self,
    cell: &mut ActorCell,
    mailbox: &Mailbox<ActorCell>,
    mut failure: Failure,
    suspend_exclusions: &[ActorRef],
  ) {
    let self_ref = cell.self_ref();
    mailbox.suspend();
    let skip_child = if cell.perpetrator().is_none() {
      let failed_child = cell.failed_envelope_child();
      if !cell.is_failed_fatally() {
        cell.set_perpetrator(Some(failed_child.clone().unwrap_or_else(|| self_ref.clone())));
      }
      failed_child
    } else {
      None
    };
    failure.escalation = cell.is_escalation();
    let mut spared = suspend_exclusions.to_vec();
    spared.extend(skip_child);
    let cause_type = failure.cause_type;
    let Some(catcher) = self.failure_catcher() else {
      return self.tell_of_failure(cell, failure, &spared);
    };
    let mut failure = Some(failure);
    let told = catcher.run(&mut || {
      if let Some(failure) = failure.take() {
        self.tell_of_failure(cell, failure, &spared);
      }
    });
    if matches!(told, RunOutcome::Failed { .. }) {
      self.stop_in_emergency(cell, mailbox, cause_type, told, catcher);
    }
  }

  /// Suspends the children of `cell` but `spared`, and tells its parent of `failure`.
  fn tell_of_failure(&self, cell: &ActorCell, failure: Failure, spared: &[ActorRef]) {
    self.send_all(SupervisionSends::suspend(self.children_of(&cell.self_ref()), spared));
    // A supervisor without a cell (a function reference, `deadLetters`, an ask
    // reply reference) ignores `Failed` (`ActorRef.scala:875-883`), leaving the
    // failed child suspended until somebody stops it. The parent of `/` is the
    // one reference without a mailbox that handles it.
    let handles_failed =
      |parent: &ActorRef| parent.mailbox_endpoint().is_some() || *parent == self.root_guardian_parent;
    if let Some(parent) = cell.parent().filter(handles_failed) {
      self.send_system_message(&parent, SystemMessage::failed(Box::new(failure)));
      if self.builtin_user_guardian() == Some(&parent) {
        if let Some(parent_mailbox) = self.mailbox_of(&parent) {
          self.manual.prioritize_run(&parent_mailbox);
        }
      }
    } else {
      self.drop_failure(cell, failure);
    }
  }

  /// Stops `cell`, whose failure of the type `cause_type` could not be handled because of
  /// `thrown` (`dungeon/FaultHandling.scala:236-245`).
  ///
  /// What the stop throws leaves the run in Pekko, where the uncaught exception handler logs
  /// it. An actor that has ended already has nothing left to stop.
  fn stop_in_emergency(
    &self,
    cell: &mut ActorCell,
    mailbox: &Mailbox<ActorCell>,
    cause_type: &str,
    thrown: RunOutcome,
    catcher: &dyn FailureCatcher,
  ) {
    let RunOutcome::Failed { message, cause_type: thrown_type, payload } = thrown else {
      return;
    };
    let self_ref = cell.self_ref();
    let text = format!("emergency stop: exception in failure handling for {cause_type}");
    // From here on the drop of the payload keeps its panic inside.
    let cause = payload.map(ErrorCause::from_payload);
    let errors = Self::errors_to_publish(cause.as_ref());
    // The event asks the execution host for the time, the thread and the stack, and a host may
    // panic. The actor stops all the same, as when the log panics.
    self.swallow(|| {
      let (source, thrown_type) = (self_ref.path().to_string(), String::from(thrown_type));
      let error = Error::with_cause_and_message(thrown_type, message.clone(), source, ACTOR_LOG_CLASS, Some(&text))
        .with_diagnostics(empty_mdc(), self.actor_log_class(&self_ref));
      self.publish_as_cell(match &cause {
        | Some(cause) => error.with_captured_cause(cause.clone()),
        | None => error,
      });
    });
    drop(cause);
    self.drop_published(&self_ref, errors);
    if mailbox.has_ended() {
      return;
    }
    let stopped = catcher.run(&mut || self.children_of(&self_ref).iter().for_each(|child| self.stop(child)));
    // The later failure takes the place of the earlier one, as in a `finally` block.
    let mut thrown = DropOneByOne(Some(stopped));
    if let Some(finished) = self.run_finish_terminate(cell, mailbox) {
      drop(DropOneByOne(thrown.replace(finished)));
    }
    if let Some(thrown) = thrown.take() {
      self.report_uncaught_error(thrown, catcher);
    }
  }

  /// Formats Pekko's debug line when a parent drops a `Failed` from a child it
  /// no longer knows (`actor/dungeon/FaultHandling.scala:323`).
  fn format_dropped_failed(failure: &Failure) -> String {
    match failure.message.as_deref() {
      | Some(message) if !message.is_empty() => {
        format!("dropping Failed({}: {}) from unknown child {}", failure.cause_name, message, failure.child)
      },
      | _ => format!("dropping Failed({}) from unknown child {}", failure.cause_name, failure.child),
    }
  }

  /// Handles the `Failed` of a child in the run of `cell`, its parent
  /// (Pekko's `handleFailure`).
  ///
  /// A failure of a child that is no longer in the table, under the same
  /// identifier, generation and `uid`, is dropped. The decider runs under the
  /// catcher. The chosen strategy controls whether the failure is logged.
  /// The directive is applied: a restart sends the child a
  /// `Recreate`, a stop sends it a `Terminate`, a resume sends it a `Resume`
  /// with the failure's cause, and a decider panic fails the parent in this
  /// run using the retained failure envelope.
  fn handle_failed(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, failure: Failure, uid: i32) {
    let self_ref = cell.self_ref();
    let failed_msg = Message::new(failure.clone());
    let message_type = failed_msg.payload_type_name();
    let delivery = cell.next_delivery();
    let sender = failure.child.clone();
    self.replace_failed_message(
      cell,
      Some(FailedMessage { sender, message: Some(failed_msg), delivery, message_type, is_child_failure: true }),
    );
    if uid != failure.child.uid() || !self.is_child_in_table(&self_ref, &failure.child) {
      let existing_uid =
        self_ref.children_hub().and_then(|hub| hub.child(failure.child.path().name())).map(|child| child.uid());
      let text = match existing_uid {
        | Some(existing) => {
          let cause = failure.message.as_deref().unwrap_or(failure.cause_name);
          format!("dropping Failed({}) from old child {} (uid={} != {})", cause, failure.child, existing, uid)
        },
        | None => Self::format_dropped_failed(&failure),
      };
      self.publish_debug(&self_ref, &text);
      if self.is_builtin_guardian(&self_ref) {
        let payload = cell.take_failed_payload();
        self.drop_handled(cell, payload);
        self.drop_failure(cell, failure);
      }
      return;
    }
    let parent_not_top =
      !(self.is_builtin_guardian(&self_ref) || self.builtin_user_guardian() == cell.parent().as_ref());
    let inputs = self.decision_inputs(&self_ref, &failure, parent_not_top);
    let supervision_context = self.supervision_context(cell, &failure.child);
    match self.choose_decision(supervision_context, &failure, &inputs) {
      | Decision::Apply(directive, recorded_failure, strategy, all_for_one) => {
        if let Some(recorded_cause) = recorded_failure {
          let replaced = cell.local.record_child_failure(failure.child.clone(), recorded_cause);
          self.drop_values(&self_ref, replaced);
        }
        if Self::same_watch_target(&self_ref, &self.root_guardian) && matches!(directive, Directive::Stop) {
          if Self::same_watch_target(&failure.child, &self.system_guardian)
            && self.system_guardian_failure_claimed.swap(true, Ordering::AcqRel)
          {
            return;
          }
          // `LocalActorRefProvider.rootGuardianStrategy` logs this notice in
          // its decider before `SupervisorStrategy.logFailure` logs the
          // guardian's own failure (ActorRefProvider.scala:525-529,
          // actor/FaultHandling.scala:404-427).
          self.publish_guardian_shutdown_notice(&failure);
        }
        let domain_directive = directive.to_domain();
        match self.should_log_supervision_failure_catching(&strategy, &failure, domain_directive) {
          | Ok(true) => self.log_supervision_failure(&failure, domain_directive),
          | Ok(false) => {},
          | Err((message, cause_type, payload)) => {
            let own_failure = Failure {
              child: self_ref,
              kind: FailureKind::MessageHandling,
              cause_name: cause_type,
              message,
              cause_type,
              causes: DropBoth::new(payload.map(ErrorCause::from_payload), None),
              original_actor: None,
              initialization_path: None,
              escalation: false,
            };
            self.handle_invoke_failure(cell, mailbox, own_failure, &[]);
            return;
          },
        }
        let local = match directive {
          | Directive::Escalate => {
            // The deciding parent takes no local action and logs nothing,
            // as Pekko's `handleFailure` returns `false` for `Escalate`
            // before `logFailure` is reached. It fails in this run so the
            // child's original cause reaches its own parent unchanged.
            let original_actor = Some(failure.original_actor.unwrap_or_else(|| failure.child.path()));
            let escalated = Failure { child: self_ref, original_actor, ..failure };
            self.handle_invoke_failure(cell, mailbox, escalated, &[]);
            return;
          },
          | Directive::Resume => LocalDirective::Resume,
          | Directive::Restart => LocalDirective::Restart,
          | Directive::Stop => LocalDirective::Stop,
        };
        let cause = RestartCause::of(&failure);
        self.apply_directive(Some(&self_ref), &failure, local, &strategy, all_for_one, cause);
        if self.is_builtin_guardian(&self_ref) {
          let payload = cell.take_failed_payload();
          self.drop_handled(cell, payload);
          self.drop_failure(cell, failure);
        }
      },
      | Decision::DeciderPanicked { message, cause_type, payload } => {
        let own_failure = Failure {
          child: self_ref,
          kind: FailureKind::MessageHandling,
          cause_name: cause_type,
          message,
          cause_type,
          causes: DropBoth::new(payload.map(ErrorCause::from_payload), None),
          original_actor: None,
          initialization_path: None,
          escalation: false,
        };
        self.handle_invoke_failure(cell, mailbox, own_failure, &[]);
      },
    }
  }

  /// Reads what the decision for `failure` of a child in the table of
  /// `table_parent` is made from.
  fn decision_inputs(&self, table_parent: &ActorRef, failure: &Failure, parent_not_top: bool) -> DecisionInputs {
    let (governing, spawn_strategy) = if self.owns(table_parent) {
      table_parent.children_hub().map_or((None, None), |hub| hub.decision_strategies(&failure.child))
    } else {
      (None, None)
    };
    DecisionInputs { governing, spawn_strategy, escalation: failure.escalation, parent_not_top }
  }

  fn actor_kind_of(&self, actor: &ActorRef) -> ActorKind {
    if !self.is_local(actor) {
      return ActorKind::Classic;
    }
    actor.actor_node().filter(|node| node.is_active()).map_or(ActorKind::Classic, |node| node.actor_kind())
  }

  fn supervision_context(&self, cell: &ActorCell, child: &ActorRef) -> SupervisionContext {
    SupervisionContext::new(cell.is_watching_target(child), self.actor_kind_of(child))
  }

  /// Chooses the directive for a failure from `inputs`, running a
  /// decider under the catcher when one is chosen.
  fn choose_decision(
    &self,
    supervision_context: SupervisionContext,
    failure: &Failure,
    inputs: &DecisionInputs,
  ) -> Decision {
    let (child, kind) = (&failure.child, failure.kind);
    let cause = Self::failure_cause(failure);
    let selection = StrategySelection::select(StrategySelectionInput {
      failure_kind: kind.to_domain(),
      parent_not_top: inputs.parent_not_top,
      escalation: inputs.escalation,
      has_governing: inputs.governing.is_some(),
      governing_is_all_for_one: inputs.governing.as_ref().is_some_and(SupervisorStrategy::is_all_for_one),
      governing_has_custom_decider: inputs.governing.as_ref().is_some_and(SupervisorStrategy::has_custom_decider),
      has_spawn: inputs.spawn_strategy.is_some(),
      spawn_is_all_for_one: inputs.spawn_strategy.as_ref().is_some_and(SupervisorStrategy::is_all_for_one),
      spawn_has_custom_decider: inputs.spawn_strategy.as_ref().is_some_and(SupervisorStrategy::has_custom_decider),
    });
    let strategy = if selection.uses_spawn_strategy() {
      inputs.spawn_strategy.clone()
    } else if selection == StrategySelection::DefaultPolicy {
      None
    } else {
      inputs.governing.clone()
    }
    .unwrap_or_else(SupervisorStrategy::default_strategy);
    match selection {
      | StrategySelection::SpawnDeciderAllForOne => {
        self.decide_with_catcher(strategy, supervision_context, child, &cause, AllForOne::Spawned)
      },
      | StrategySelection::GoverningDeciderAllForOne => {
        self.decide_with_catcher(strategy, supervision_context, child, &cause, AllForOne::Governing)
      },
      | StrategySelection::SpawnDeciderOneForOne | StrategySelection::GoverningDeciderOneForOne => {
        self.decide_with_catcher(strategy, supervision_context, child, &cause, AllForOne::None)
      },
      | StrategySelection::SpawnPolicy | StrategySelection::GoverningPolicy | StrategySelection::DefaultPolicy => {
        Decision::Apply(strategy.decide(kind), None, strategy, AllForOne::None)
      },
    }
  }

  /// Evaluates `strategy`'s decider under the failure catcher and wraps the
  /// result into a [`Decision`].
  fn decide_with_catcher(
    &self,
    strategy: SupervisorStrategy,
    supervision_context: SupervisionContext,
    child: &ActorRef,
    cause: &FailureCause,
    all_for_one: AllForOne,
  ) -> Decision {
    match self.decide_catching(strategy.clone(), supervision_context, child, cause) {
      | Ok((directive, recorded_failure)) => Decision::Apply(directive, recorded_failure, strategy, all_for_one),
      | Err((message, cause_type, payload)) => Decision::DeciderPanicked { message, cause_type, payload },
    }
  }

  /// Applies a chosen directive for `failure`.
  ///
  /// A resume sends the failed child alone a `Resume` with the failure's
  /// cause, leaving the siblings and the restart records untouched. A restart
  /// the strategy still has to permit is asked against the child's restart
  /// record: a granted restart sends the child a `Recreate` with the failure's
  /// cause, a refused one stops it. A stop sends a `Terminate`. Under an
  /// all-for-one strategy a restart is granted only when every child in the
  /// table may still restart, asked in the order the children stand in the
  /// table and stopping at the first refusal, whose own request is still
  /// counted: the granted restart suspends every sibling but the failed child
  /// and recreates them all, and a refused one, like a stop, stops them all.
  ///
  /// A restart uses the record in `table_parent` or the child's own entry.
  fn apply_directive(
    &self,
    table_parent: Option<&ActorRef>,
    failure: &Failure,
    directive: LocalDirective,
    strategy: &SupervisorStrategy,
    all_for_one: AllForOne,
    cause: RestartCause,
  ) {
    let child = &failure.child;
    let domain_directive = directive.to_domain();
    let consumes_budget = domain_directive.consumes_restart_budget();
    if !consumes_budget && domain_directive.resolve_with_permission(false) == SupervisionDirective::Resume {
      self.send_all(SupervisionSends::resume_failed(child, cause));
      return;
    }
    let user_decision = table_parent.is_none() || table_parent == self.builtin_user_guardian();
    if all_for_one == AllForOne::Governing && user_decision {
      let siblings = self.top_level_actors();
      let permitted = if consumes_budget {
        match strategy.restart_permission() {
          | Some((limit, window)) => {
            let mut granted = true;
            for sibling in &siblings {
              let now = self.restart_permission_time(limit, window);
              if !self.has_entry(sibling) {
                continue;
              }
              let parent = self.is_child_in_table(self.user_guardian(), sibling).then_some(self.user_guardian());
              if !self.request_permission_for(parent, sibling, limit, window, now) {
                granted = false;
                break;
              }
            }
            granted
          },
          | None => true,
        }
      } else {
        false
      };
      let children = AllForOneChildren::by_name(
        siblings
          .into_iter()
          .filter(|sibling| self.has_entry(sibling))
          .map(|sibling| (sibling.path().name().to_string(), sibling))
          .collect(),
      );
      match domain_directive.resolve_with_permission(permitted) {
        | SupervisionDirective::Restart => self.send_all(children.restart_sends(child, &cause)),
        | SupervisionDirective::Stop => {
          for sibling in children.iter() {
            self.stop(sibling);
          }
        },
        | SupervisionDirective::Resume => self.send_all(SupervisionSends::resume_failed(child, cause)),
        | SupervisionDirective::Escalate => {},
      }
      return;
    }
    if let Some(parent) = table_parent.filter(|_| all_for_one != AllForOne::None) {
      let children = AllForOneChildren::by_name(
        parent
          .children_hub()
          .map(|hub| {
            let list = if user_decision && all_for_one == AllForOne::Spawned {
              hub.installed_spawned_children()
            } else {
              hub.installed_children()
            };
            list.into_iter().map(|child| (child.path().name().to_string(), child)).collect()
          })
          .unwrap_or_default(),
      );
      let permitted = if consumes_budget {
        match strategy.restart_permission() {
          | Some((limit, window)) => {
            let now = self.restart_permission_time(limit, window);
            let sibling_refs: Vec<ActorRef> = children.iter().cloned().collect();
            parent
              .children_hub()
              .is_some_and(|hub| hub.all_for_one_restart_permission(&sibling_refs, limit, window, now))
          },
          | None => true,
        }
      } else {
        false
      };
      match domain_directive.resolve_with_permission(permitted) {
        | SupervisionDirective::Restart => self.send_all(children.restart_sends(child, &cause)),
        | SupervisionDirective::Stop => {
          for sibling in children.iter() {
            self.stop_from_context(parent, sibling);
          }
        },
        | SupervisionDirective::Resume => self.send_all(SupervisionSends::resume_failed(child, cause)),
        | SupervisionDirective::Escalate => {},
      }
      return;
    }
    let permitted = if consumes_budget {
      match strategy.restart_permission() {
        | Some((limit, window)) => {
          let now = self.restart_permission_time(limit, window);
          self.request_permission_for(table_parent, child, limit, window, now)
        },
        | None => {
          if strategy.records_plain_restart() {
            self.record_plain_for(table_parent, child);
          }
          true
        },
      }
    } else {
      false
    };
    match domain_directive.resolve_with_permission(permitted) {
      | SupervisionDirective::Restart => {
        self.send_system(child, SystemMessage::Recreate { cause });
        if let Some(mailbox) = self.mailbox_of(child).filter(|_| user_decision && !self.children_of(child).is_empty()) {
          self.manual.prioritize_run(&mailbox);
        }
      },
      | SupervisionDirective::Stop => match table_parent {
        | Some(parent) => self.stop_from_context(parent, child),
        | None => self.stop(child),
      },
      | SupervisionDirective::Resume => self.send_all(SupervisionSends::resume_failed(child, cause)),
      | SupervisionDirective::Escalate => {},
    }
  }

  fn restart_permission_time(&self, limit: RetryLimit, window: Option<Duration>) -> Duration {
    if window.is_some() && !limit.forbids_restart() {
      let Some(now) = self.now_opt() else {
        panic!("a finite restart window needs a monotonic clock");
      };
      now
    } else {
      Duration::ZERO
    }
  }

  /// Asks the restart record of `child` for one restart under `limit` and `window`.
  fn request_permission_for(
    &self,
    table_parent: Option<&ActorRef>,
    child: &ActorRef,
    limit: RetryLimit,
    window: Option<Duration>,
    now: Duration,
  ) -> bool {
    let owner = table_parent.unwrap_or_else(|| self.user_guardian());
    match owner.children_hub().and_then(|hub| hub.request_restart_permission(child, limit, window, now)) {
      | Some(allowed) => allowed,
      | None if table_parent.is_some_and(|parent| !self.is_user_guardian(parent)) => {
        RestartHistory::new().request_permission(limit, window, now)
      },
      | None => false,
    }
  }

  /// Records one plain restart request of `child` against its record.
  fn record_plain_for(&self, table_parent: Option<&ActorRef>, child: &ActorRef) {
    let owner = table_parent.unwrap_or_else(|| self.user_guardian());
    if let Some(hub) = owner.children_hub() {
      hub.record_plain_restart(child);
    }
  }

  /// Asks `strategy` for the directive for `child`, catching a decider panic.
  fn decide_catching(
    &self,
    strategy: SupervisorStrategy,
    supervision_context: SupervisionContext,
    child: &ActorRef,
    cause: &FailureCause,
  ) -> Result<(Directive, Option<FailureCause>), DeciderFailure> {
    let catcher = self.failure_catcher();
    let Some(catcher) = catcher else {
      return Ok(strategy.decide_for_child_with_context_recording(supervision_context, child, cause));
    };
    let mut result = (Directive::Escalate, None);
    let outcome = catcher.run(&mut || {
      result = strategy.decide_for_child_with_context_recording(supervision_context, child, cause);
    });
    match outcome {
      | RunOutcome::Completed => Ok(result),
      | RunOutcome::Failed { message, cause_type, payload } => Err((message, cause_type, payload)),
    }
  }

  /// Handles `Suspend` in the run of `cell` (Pekko's `faultSuspend`).
  fn fault_suspend(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>) {
    mailbox.suspend();
    let self_ref = cell.self_ref();
    self.send_all(SupervisionSends::suspend(self.children_of(&self_ref), &[]));
  }

  /// Handles `Resume` in the run of `cell` (Pekko's `faultResume`).
  fn fault_resume(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, cause: Option<RestartCause>) {
    if !cell.is_created() {
      self.publish_create_conversion(cell, "Resume", cause.as_ref());
      if let Some(cause) = cause {
        self.drop_cause(cell, cause);
      }
      self.fault_create(cell, mailbox);
      return;
    }
    if cell.is_failed_fatally() {
      if let Some(cause) = cause {
        self.fault_recreate(cell, mailbox, cause);
        return;
      }
    }
    let self_ref = cell.self_ref();
    mailbox.resume();
    let perpetrator = if cause.is_some() { cell.take_perpetrator() } else { None };
    self.send_all(SupervisionSends::resume(self.children_of(&self_ref), perpetrator.as_ref(), cause.as_ref()));
    // The child may hold the last reference to the error that it failed with.
    if let Some(cause) = cause {
      self.drop_cause(cell, cause);
    }
  }

  /// Retries the start of `cell`, which has no instance (Pekko's `faultCreate`).
  fn fault_create(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>) {
    let self_ref = cell.self_ref();
    self.end_incarnation(cell, &self_ref);
    if self.stop_children_and_wait(&self_ref, WaitReason::Creation) {
      return;
    }
    self.finish_create(cell, mailbox);
  }

  /// Runs the start of `cell` whose children of the failed attempt have gone.
  fn finish_create(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>) {
    let self_ref = cell.self_ref();
    cell.take_start_failure();
    mailbox.resume();
    cell.set_perpetrator(None);
    self.ensure_parent_entry(self_ref);
    self.create_now(cell, mailbox, false);
  }

  /// Runs the first half of a restart of `cell` in its own run (Pekko's `faultRecreate`).
  ///
  /// `pre_restart` sees the sender in the cell's [`FailedMessage`], or dead
  /// letters if the cell has no record. The first half clears the record and
  /// the behaviour stack before it looks at the mailbox and at the children, as
  /// Pekko's `clearActorFields` does (`dungeon/FaultHandling.scala:109-114`).
  ///
  /// A restart that reaches an actor whose mailbox is not suspended fails the
  /// actor after `pre_restart`, as Pekko's `assert(mailbox.isSuspended)`
  /// (`dungeon/FaultHandling.scala:113`) does in `systemInvoke`: the failure
  /// goes to the parent and the second half does not run. The instance stays,
  /// so the next `Recreate` runs `pre_restart` again.
  fn fault_recreate(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, cause: RestartCause) {
    if !cell.is_created() {
      self.publish_create_conversion(cell, "Recreate", Some(&cause));
      self.drop_cause(cell, cause);
      self.fault_create(cell, mailbox);
      return;
    }
    let target = cell.self_ref();
    if self.is_waiting(&target) {
      self.drop_cause(cell, cause);
      self.fault_resume(cell, mailbox, None);
      return;
    }
    if self.is_debug_lifecycle() {
      self.publish_debug(&target, "restarting");
    }
    let mut old_stack = cell.take_stack();
    let mut local = cell.take_local_state();
    let frame = cell.enter_hook_frame(self.effective_context_id());
    let hook_sender = cell.failed_sender().unwrap_or_else(|| self.dead_letters());
    let pre_restart_failed = if cell.is_failed_fatally() {
      let cancelled = self.end_timers(&target, &mut local);
      self.publish_hook_failure(&target, cancelled);
      HookOutcome::Completed
    } else {
      // It shares the errors of `cause`, which outlives it.
      let reason = Self::restart_reason(&target, &cause);
      let failed_message = cell.failed_message();
      let failed_current = cell.failed_current_message();
      let outcome = match self.end_timers(&target, &mut local) {
        | HookOutcome::Completed => {
          let mut context =
            ActorContext::with_current_message(&target, hook_sender, self, &mut old_stack, &mut local, failed_current);
          self.run_actor_hook(|| cell.pre_restart(&mut context, &reason, failed_message.as_ref()))
        },
        | failed => failed,
      };
      self.drop_values(&target, local.take_stash());
      outcome
    };
    self.drop_discarded_messages(&target, &mut local);
    cell.restore_local_state(local);
    drop(frame);
    if let HookOutcome::Failed(failure) = pre_restart_failed {
      let ActorHookFailure { message, cause_type, cause: pre_cause, .. } = *failure;
      let message_type = match cell.failed_message_type() {
        | Some(message_type) => format!("class {message_type}"),
        | None => String::from("None"),
      };
      let cause_message =
        format!("{}: exception in preRestart(class {}, {})", target.path(), cause.cause_type, message_type);
      let mut event = Error::with_cause_and_message(
        PRE_RESTART_CAUSE.to_string(),
        Some(cause_message),
        target.path().to_string(),
        ACTOR_LOG_CLASS,
        message.as_deref(),
      );
      let pre_cause = pre_cause.map(ErrorCause::from_actor_error);
      let errors = Self::errors_to_publish(pre_cause.as_ref());
      if let Some(captured) = pre_cause.clone() {
        // `PreRestartException` is an `ActorInitializationException` (Actor.scala:233-241).
        event = event.with_captured_cause_of(SupervisionFailureKind::Initialization, captured);
      }
      let link = CauseLink::thrown_with_type(FailureKind::MessageHandling, message, Some(cause_type), pre_cause);
      let event = event.with_nested_cause(Some(FailureCause::from_chain(vec![link])));
      // `faultRecreate` logs it through `ActorCell.publish`
      // (dungeon/FaultHandling.scala:105-108).
      self.publish_as_cell(event);
      self.drop_published(&target, errors);
    }
    self.release_failed_message(cell, &target);
    self.drop_behavior_stack_before(&target, old_stack, || self.recreate_cleared(cell, mailbox, cause));
  }

  /// Goes on with the restart of `cell`, whose fields are cleared: waits for the children that
  /// stop, or else runs the second half (`dungeon/FaultHandling.scala:113-114`).
  fn recreate_cleared(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, cause: RestartCause) {
    let target = cell.self_ref();
    if !mailbox.is_suspended() {
      self.drop_cause(cell, cause);
      self.fail_unsuspended_restart(cell, mailbox);
      return;
    }
    let (waits, displaced) = target
      .children_hub()
      .map(|hub| hub.wait_if_dying(WaitReason::Recreation(cause.clone())))
      .map_or((false, None), |(waits, displaced)| (waits, Some(displaced)));
    self.drop_values(&target, displaced.into_iter().flatten());
    if waits {
      self.drop_cause(cell, cause);
      #[cfg(feature = "test-support")]
      self.run_calling_thread_child_stops(cell);
    } else {
      self.finish_recreate(cell, mailbox, cause);
    }
  }

  /// Fails `cell`, whose restart reached it while its mailbox was not
  /// suspended, as the `AssertionError` of Pekko's `faultRecreate`
  /// (`dungeon/FaultHandling.scala:113`) does through `handleInvokeFailure`
  /// (`ActorCell.scala:542-543`).
  ///
  /// A system without a catcher lets the failure go to the caller, as a
  /// failed restart does there.
  fn fail_unsuspended_restart(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>) {
    let message =
      format!("assertion failed: mailbox must be suspended during restart, status={}", mailbox.current_status());
    assert!(self.has_failure_catcher(), "{message}");
    let failure = Failure {
      child: cell.self_ref(),
      kind: FailureKind::NonException,
      cause_name: ASSERTION_ERROR_CAUSE,
      message: Some(message),
      cause_type: any::type_name::<String>(),
      causes: DropBoth::new(None, None),
      original_actor: None,
      initialization_path: None,
      escalation: false,
    };
    self.handle_invoke_failure(cell, mailbox, failure, &[]);
  }

  /// Runs the second half of a restart of `cell` (Pekko's `finishRecreate`).
  ///
  /// Releases one mailbox suspension and clears the perpetrator before
  /// creating the new instance. The first half clears the [`FailedMessage`],
  /// so `post_restart` sees dead letters as its `sender()`.
  fn finish_recreate(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, cause: RestartCause) {
    let target = cell.self_ref();
    let survivors: Vec<ActorRef> = self.children_of(&target);
    self.resume_mailbox(&target);
    cell.set_perpetrator(None);
    // `newActor` empties the stack again (`ActorCell.scala:644`): the hook for a stopped child may
    // have installed a behaviour during the wait.
    let late = cell.take_stack();
    self.drop_behavior_stack_before(&target, late, || self.replace_instance(cell, mailbox, cause, survivors));
  }

  /// Builds the next instance of `cell`, whose stack is empty, and restarts `survivors` behind its
  /// `post_restart` (`dungeon/FaultHandling.scala:286-301`).
  fn replace_instance(
    &self,
    cell: &mut ActorCell,
    mailbox: &Mailbox<ActorCell>,
    cause: RestartCause,
    survivors: Vec<ActorRef>,
  ) {
    let target = cell.self_ref();
    self.end_incarnation(cell, &target);
    let mut local = cell.take_local_state();
    let mut stack = BehaviorStack::new();
    let frame = cell.enter_hook_frame(self.effective_context_id());
    let dead_letters = self.dead_letters();
    let restarted = {
      let reason = Self::restart_reason(&target, &cause);
      let mut context = ActorContext::new(&target, dead_letters, self, &mut stack, &mut local);
      self.run_actor_hook(|| cell.restart(&mut context, &reason))
    };
    self.drop_discarded_messages(&target, &mut local);
    cell.restore_local_state(local);
    drop(frame);
    cell.restore_stack(stack);
    match restarted {
      | HookOutcome::Completed => match self.start_receive_timeout(cell) {
        | Ok(()) => {
          if self.is_debug_lifecycle() {
            self.publish_debug(&target, "restarted");
          }
          for child in survivors {
            self.send_system(&child, SystemMessage::Recreate { cause: cause.clone() });
          }
        },
        | Err(message) => {
          let has_catcher = self.has_failure_catcher();
          if has_catcher {
            cell.mark_failed_fatally();
            self.release_failed_message(cell, &target);
            self.drop_behavior_stack(&target, cell.take_stack());
            let failure = Failure {
              child: target.clone(),
              kind: FailureKind::PostRestart,
              cause_name: POST_RESTART_CAUSE,
              message: Some(message),
              cause_type: any::type_name::<String>(),
              causes: DropBoth::new(None, Some(Box::new((target.path(), cause.clone())))),
              original_actor: None,
              initialization_path: None,
              escalation: false,
            };
            self.handle_invoke_failure(cell, mailbox, failure, &survivors);
          } else {
            panic!("{message}");
          }
        },
      },
      | HookOutcome::Failed(failure) => {
        let ActorHookFailure { message, cause_type, cause: restart_cause, .. } = *failure;
        cell.mark_failed_fatally();
        self.release_failed_message(cell, &target);
        let failure = Failure {
          child: target.clone(),
          kind: FailureKind::PostRestart,
          cause_name: POST_RESTART_CAUSE,
          message,
          cause_type,
          causes: DropBoth::new(
            restart_cause.map(ErrorCause::from_actor_error),
            Some(Box::new((target.path(), cause.clone()))),
          ),
          original_actor: None,
          initialization_path: None,
          escalation: false,
        };
        let stack = cell.take_stack();
        self.drop_behavior_stack_before(&target, stack, || {
          self.handle_invoke_failure(cell, mailbox, failure, &survivors);
          self.drop_cause(cell, cause);
        });
        return;
      },
    }
    // The child may hold the last references to the errors that it was restarted for.
    self.drop_cause(cell, cause);
  }

  /// Builds an `Error` event with `message` for the cause `cause_name`, whose own
  /// text is `cause_message`, raised by `target`, keeping `cause_payload` as the
  /// concrete value when the failure of `kind` has one.
  fn failure_reason(
    target: &ActorRef,
    kind: SupervisionFailureKind,
    cause_name: &str,
    cause_message: Option<String>,
    message: Option<&str>,
    cause_payload: Option<ErrorCause>,
  ) -> Error {
    let source = target.path().to_string();
    let mut event =
      Error::with_cause_and_message(cause_name.to_string(), cause_message, source, ACTOR_LOG_CLASS, message);
    if let Some(cause) = cause_payload {
      event = event.with_captured_cause_of(kind, cause);
    }
    event
  }

  /// Publishes the failure of `target` as an error event.
  ///
  /// Mirrors `FaultHandling.logFailure`: the parent logs an `Error` for a child
  /// it restarts or stops, carrying the path of the child as its source. The
  /// event is built once and published to the system's event stream, which is
  /// the destination Pekko names; an installed sink is a test-side tap that
  /// receives the same single event.
  pub(super) fn publish_child_failure(
    &self,
    target: &ActorRef,
    cause_name: &str,
    message: Option<&str>,
    cause_payload: Option<ErrorCause>,
  ) {
    let event = Self::failure_reason(
      target,
      SupervisionFailureKind::MessageHandling,
      cause_name,
      message.map(String::from),
      message,
      cause_payload,
    );
    self.publish_failure_event(event);
  }

  /// Publishes the failure of `target` the way its cell or its supervisor
  /// logs it: a failing `postStop` (dungeon/FaultHandling.scala:254-257) or
  /// `handleChildTerminated` (dungeon/FaultHandling.scala:335-339) through
  /// `ActorCell.publish`, or a guardian's failure through the `logFailure`
  /// of the strategy above it (FaultHandling.scala:404-427).
  fn publish_cell_failure(
    &self,
    target: &ActorRef,
    cause_name: &str,
    message: Option<&str>,
    cause_payload: Option<ErrorCause>,
  ) {
    let event = Self::failure_reason(
      target,
      SupervisionFailureKind::MessageHandling,
      cause_name,
      message.map(String::from),
      message,
      cause_payload,
    );
    self.publish_as_cell(event);
  }

  /// Returns whether `strategy` should publish a supervision log for `failure`
  /// under `directive`, running any custom log filter under the system's
  /// `FailureCatcher`.
  fn should_log_supervision_failure_catching(
    &self,
    strategy: &SupervisorStrategy,
    failure: &Failure,
    directive: SupervisionDirective,
  ) -> Result<bool, DeciderFailure> {
    if !directive.publishes_local_log() || !strategy.is_logging_enabled() {
      return Ok(false);
    }
    if !strategy.has_log_filter() {
      return Ok(true);
    }
    let cause = Self::failure_cause(failure);
    let catcher = self.failure_catcher();
    let Some(catcher) = catcher else {
      return Ok(strategy.should_log_failure(&cause));
    };
    let mut should_log = false;
    let outcome = catcher.run(&mut || {
      should_log = strategy.should_log_failure(&cause);
    });
    match outcome {
      | RunOutcome::Completed => Ok(should_log),
      | RunOutcome::Failed { message, cause_type, payload } => Err((message, cause_type, payload)),
    }
  }

  /// Publishes the failure a chosen `directive` answers for.
  ///
  /// Delegates local publication and log-level classification to the proved
  /// [`SupervisionDirective`] helpers: a resume publishes a warning, a restart
  /// or stop publishes an error, and an escalation publishes nothing locally.
  /// Both go through `SupervisorStrategy.publish` (FaultHandling.scala:404-427).
  fn log_supervision_failure(&self, failure: &Failure, directive: SupervisionDirective) {
    if !directive.publishes_local_log() {
      return;
    }
    if directive.is_warning_log() {
      let warning = Warning::without_cause(failure.child.path().to_string(), ACTOR_LOG_CLASS, failure.log_message());
      self.publish_as_cell(warning);
    } else if directive.is_error_log() {
      self.publish_supervision_failure(&failure.child, failure);
    }
  }

  /// Publishes the failure a parent decides for, as `handle_failed` does.
  fn publish_supervision_failure(&self, target: &ActorRef, failure: &Failure) {
    if failure.kind.to_domain().is_post_restart() {
      self.publish_post_restart_failure(target, failure);
      return;
    }
    // `logFailure` logs the message of the cause, or of the failure itself, beside
    // the failure (FaultHandling.scala:404-420).
    let message = failure.message.as_deref();
    let cause_message = match failure.initialization_origin() {
      | Some(origin) => Some(failure.initialization_wrapper().cause_message(origin, message)),
      | None => message.map(String::from),
    };
    let event = Self::failure_reason(
      target,
      failure.kind.to_domain(),
      failure.cause_name,
      cause_message,
      failure.log_message(),
      failure.logged_value(),
    );
    self.publish_as_cell(event.with_nested_cause(Self::nested_cause(failure)));
  }

  /// Publishes the failure of `target` as the wrapper Pekko builds for a
  /// failure of a restart itself, with `target` as the event's source.
  ///
  /// The cause is named `PostRestartException`, its cause message is the
  /// wrapper's text naming the original cause, and the event message is the
  /// failing recipe's or hook's own message.
  fn publish_post_restart_failure(&self, target: &ActorRef, failure: &Failure) {
    let mut event = Error::with_cause_and_message(
      POST_RESTART_CAUSE.to_string(),
      Some(Self::post_restart_cause_message(failure)),
      target.path().to_string(),
      ACTOR_LOG_CLASS,
      failure.message.as_deref(),
    );
    if let Some(cause) = failure.cause_payload().cloned() {
      event = event.with_captured_cause_of(SupervisionFailureKind::PostRestart, cause);
    }
    self.publish_as_cell(event.with_nested_cause(Self::nested_cause(failure)));
  }

  /// Returns the failure that the cause of `failure` was raised around: the
  /// failure of the hook for a wrapper, and what the value has below it
  /// otherwise.
  ///
  /// Mirrors `getCause` of the `Throwable` that `Failed` carries.
  pub(crate) fn nested_cause(failure: &Failure) -> Option<FailureCause> {
    Self::failure_cause(failure).cause().cloned()
  }

  /// Returns the cause a parent's decider receives for `failure`.
  ///
  /// The value is the one the failure carries, shared with the `Error` event
  /// the parent publishes. An initialization failure and a failed restart are
  /// the wrappers Pekko raises (`ActorInitializationException`,
  /// `PostRestartException`) around the actor's own cause; a `Kill` is an
  /// [`ActorKilledError`].
  fn failure_cause(failure: &Failure) -> FailureCause {
    let thrown = |kind| FailureCause::thrown(kind, failure.message.clone(), failure.cause_payload().cloned());
    match failure.kind {
      | FailureKind::Initialization => {
        let child = failure.child.path();
        let origin = failure.initialization_origin().or(failure.original_actor.as_ref()).unwrap_or(&child);
        FailureCause::from_chain(vec![Self::initialization_link(
          failure.initialization_wrapper(),
          origin,
          failure.message.as_deref(),
          failure.cause_payload().cloned(),
        )])
      },
      | FailureKind::PostRestart => {
        let actor_path = failure.failed_restart().map_or_else(|| failure.child.path(), |(path, _)| path.clone());
        let hook_failure = CauseLink::thrown_with_type(
          FailureKind::MessageHandling,
          failure.message.clone(),
          Some(failure.cause_type),
          failure.cause_payload().cloned(),
        );
        let mut chain = vec![CauseLink::wrapping(
          FailureKind::PostRestart,
          Self::post_restart_cause_message(failure),
          actor_path,
          FailureCause::from_chain(vec![hook_failure]),
        )];
        if let Some((path, original)) = failure.failed_restart() {
          Self::push_restart_causes(&mut chain, path, original);
        }
        FailureCause::from_chain(chain)
      },
      | FailureKind::Killed => Self::killed_cause(failure.message.as_deref(), failure.cause_payload().cloned()),
      | kind => thrown(kind),
    }
  }

  /// Returns the link for the failure `value` to initialize the actor at `origin`.
  fn initialization_link(
    wrapper: InitializationWrapper,
    origin: &ActorPath,
    message: Option<&str>,
    value: Option<ErrorCause>,
  ) -> CauseLink {
    let actor_path = (wrapper != InitializationWrapper::Nameless).then(|| origin.clone());
    CauseLink::initialization(wrapper.cause_message(origin, message), actor_path, value)
  }

  /// Appends to `chain` the cause a restart answered and, while that cause
  /// is a failed restart, the causes it wraps in turn, as
  /// `PostRestartException.originalCause` nests them.
  ///
  /// `fallback_path` names the actor of a failed restart whose own path was
  /// not recorded. The loop keeps the stack flat however long the chain is.
  fn push_restart_causes(chain: &mut Vec<CauseLink>, fallback_path: &ActorPath, cause: &RestartCause) {
    let mut current = cause;
    let mut rest = cause.caused_by();
    loop {
      let thrown = |kind| FailureCause::thrown(kind, current.message.clone(), current.cause_payload().cloned());
      let link = match current.cause_name {
        | ACTOR_INITIALIZATION_CAUSE => {
          let origin = current.origin_path().unwrap_or(fallback_path);
          Self::initialization_link(
            current.initialization_wrapper(),
            origin,
            current.message(),
            current.cause_payload().cloned(),
          )
        },
        | POST_RESTART_CAUSE => {
          let actor_path = current.origin_path().unwrap_or(fallback_path);
          let original_type = rest.first().map_or(current.cause_type, |head| {
            if head.cause_name == POST_RESTART_CAUSE {
              head.cause_name
            } else {
              head.cause_type
            }
          });
          CauseLink::wrapping(
            FailureKind::PostRestart,
            format!("{actor_path}: exception in postRestart(class {original_type})"),
            actor_path.clone(),
            thrown(FailureKind::MessageHandling),
          )
        },
        | ACTOR_KILLED_CAUSE => CauseLink::thrown(
          FailureKind::Killed,
          current.message.clone(),
          Some(Self::killed_value(current.message(), current.cause_payload().cloned())),
        ),
        | DEATH_PACT_CAUSE => {
          CauseLink::thrown(FailureKind::DeathPact, current.message.clone(), current.cause_payload().cloned())
        },
        | ASSERTION_ERROR_CAUSE => {
          CauseLink::thrown(FailureKind::NonException, current.message.clone(), current.cause_payload().cloned())
        },
        | _ => {
          CauseLink::thrown(FailureKind::MessageHandling, current.message.clone(), current.cause_payload().cloned())
        },
      };
      chain.push(link);
      match (current.cause_name, rest.split_first()) {
        | (POST_RESTART_CAUSE, Some((head, tail))) => {
          current = head;
          rest = tail;
        },
        | _ => return,
      }
    }
  }

  /// Returns the cause a restart of `target` answered, as the value Pekko's
  /// `finishRecreate` hands to `postRestart(cause)`: the same value the
  /// parent's decider saw, with the causes a failed restart wraps after it.
  fn restart_reason(target: &ActorRef, cause: &RestartCause) -> FailureCause {
    let mut chain = Vec::new();
    Self::push_restart_causes(&mut chain, &target.path(), cause);
    FailureCause::from_chain(chain)
  }

  /// Returns the cause of a `Kill`, whose value is the
  /// [`ActorKilledError`] that mirrors the exception Pekko throws for it.
  fn killed_cause(message: Option<&str>, value: Option<ErrorCause>) -> FailureCause {
    FailureCause::thrown(FailureKind::Killed, message.map(String::from), Some(Self::killed_value(message, value)))
  }

  fn killed_value(message: Option<&str>, value: Option<ErrorCause>) -> ErrorCause {
    value.unwrap_or_else(|| {
      ErrorCause::from_payload(Box::new(ActorKilledError::new(message.unwrap_or(ACTOR_KILLED_MESSAGE))))
    })
  }

  pub(crate) fn post_restart_cause_message(failure: &Failure) -> String {
    let restart = failure.failed_restart();
    let original_type = restart.map_or(failure.cause_type, |(_, cause)| {
      if cause.cause_name == POST_RESTART_CAUSE {
        cause.cause_name
      } else {
        cause.cause_type
      }
    });
    let actor_path = restart.map_or_else(|| failure.child.path(), |(path, _)| path.clone());
    format!("{actor_path}: exception in postRestart(class {original_type})")
  }

  /// Publishes the `Error` event Pekko emits before `faultCreate` when
  /// `Recreate` or `Resume` reaches a cell without an instance
  /// (`dungeon/FaultHandling.scala:94-95`, `:138-139`).
  ///
  /// The text after `after` is the cause as `Throwable.toString` prints it:
  /// an initialization failure carries the message its
  /// `ActorInitializationException` was built with.
  fn publish_create_conversion(&self, cell: &ActorCell, action: &str, cause: Option<&RestartCause>) {
    let message = match cause {
      | None => format!("changing {action} into Create after null"),
      | Some(cause) if cause.cause_name == ACTOR_INITIALIZATION_CAUSE => {
        let cell_path = cell.self_ref().path();
        let origin = cause.origin_path().unwrap_or(&cell_path);
        let cause_message = cause.initialization_wrapper().cause_message(origin, cause.message());
        format!("changing {action} into Create after {}: {cause_message}", cause.cause_name)
      },
      | Some(cause) => format!("changing {action} into Create after {cause}"),
    };
    let event = Error::new(cell.self_ref().path().to_string(), ACTOR_LOG_CLASS, &message);
    self.publish_failure_event(event);
  }

  /// Tells the end of `target` to `watched_by`, whom the caller took from its
  /// watchers: remote watchers first, then local watchers
  /// (`ActorRef.scala:918-928`).
  pub(super) fn tell_non_cell_watchers(
    &self,
    target: &ActorRef,
    watched_by: Vec<(ActorRef, ActorRef)>,
    existence_confirmed: bool,
    address_terminated: bool,
  ) {
    for (_, watcher) in watched_by.iter().filter(|(_, watcher)| !self.owns(watcher)) {
      self.send_system_message(
        watcher,
        SystemMessage::DeathWatchNotification { actor: target.clone(), existence_confirmed, address_terminated },
      );
    }
    for (_, watcher) in watched_by.iter().filter(|(_, watcher)| self.owns(watcher)) {
      self.send_system_message(
        watcher,
        SystemMessage::DeathWatchNotification { actor: target.clone(), existence_confirmed, address_terminated },
      );
    }
  }

  /// Tells the watchers of the stopping `cell` that it died: remote watchers
  /// first, then local watchers (`DeathWatch.scala:134-164`). Otherwise the end
  /// of a local watcher could shut the remoting down before a remote watcher's
  /// notice is on its way.
  fn tell_watchers_we_died(&self, cell: &mut ActorCell, parent_notified_via_dwn: bool) {
    let target = cell.self_ref();
    let parent = if parent_notified_via_dwn { cell.parent() } else { None };
    let watchers = cell.death_watch_mut().take_watchers();
    self.maintain_address_terminated(&target, cell.watching().remote_references(), &watchers);
    for local in [false, true] {
      for watcher in watchers.iter().filter(|watcher| watcher.is_local() == local && parent.as_ref() != Some(watcher)) {
        self.send_system_message(
          watcher,
          SystemMessage::DeathWatchNotification {
            actor: target.clone(),
            existence_confirmed: true,
            address_terminated: false,
          },
        );
      }
    }
  }

  /// Releases the delivery count for an accepted notice that was removed.
  pub(crate) fn account_for_removed_notice(&self, notice: Option<&TerminatedNotice>) {
    self.subtract_queued_notices(usize::from(notice.is_some_and(TerminatedNotice::is_queued)));
  }

  fn subtract_queued_notices(&self, count: usize) {
    if count != 0 {
      // The closure always gives a value, so the count is always taken off.
      match self.queued_notices.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| Some(n.saturating_sub(count))) {
        | Ok(_) | Err(_) => {},
      }
    }
  }

  /// The original and a detached reference can compare equal while addressing
  /// different delivery boundaries. Equal remote references name one actor,
  /// though each has an endpoint of its own ([`ActorRef::watch_key`]).
  pub(super) fn same_watch_target(watched: &ActorRef, target: &ActorRef) -> bool {
    watched == target && (!watched.is_local() || watched.shares_endpoint_with(target))
  }
}

impl Executor {
  /// Runs `work` on `executor`, waking any waiters on drop if the call freed
  /// the last live reservation or lowered the earliest timer floor (#1224).
  pub(crate) fn lend<R>(executor: &Executor, work: impl FnOnce(&Executor) -> R) -> R {
    let _wake = WakeWaiters { shared: executor };
    work(executor)
  }

  /// Registers `callback` to run once when the system behind `executor`
  /// terminates.
  ///
  /// The registration is refused once the callbacks have started, as Pekko's
  /// `TerminationCallbacks.add` refuses (`ActorSystem.scala:1335-1363`). A
  /// refused callback never runs, and it is dropped after the lend returns so
  /// a capture whose `Drop` calls the system back returns (#1414).
  pub(crate) fn register_on_termination<F>(executor: &Executor, callback: F) -> Result<(), RejectedExecutionError>
  where
    F: FnOnce() + Send + 'static,
  {
    Self::lend(executor, |executor| executor.register_system_termination(callback)).map_err(|(error, refused)| {
      drop(refused);
      error
    })
  }

  /// Atomically checks whether a `SystemDriver` is attached and, if so, stores
  /// `self_keep_alive` for it in one critical section of `self.inner` (design §5.3).
  ///
  /// Returns `Ok(())` when a driver was attached (or termination already closed
  /// `self_keep_alive` while the driver was attached), and `Err(extensions)`
  /// when no driver is attached. Drops no external object while holding `self.inner`.
  pub(crate) fn try_hand_over_to_driver(
    this: &Arc<Executor>,
    extensions: Arc<dyn ExtensionRegistry>,
  ) -> Result<(), Arc<dyn ExtensionRegistry>> {
    let result = this.inner.with(|s| {
      if !s.driver_attached {
        return Err(extensions);
      }
      if s.keep_alive_closed {
        return Ok(Some((None, extensions)));
      }
      s.driver_owns_keep_alive = true;
      let old = s
        .self_keep_alive
        .replace((Arc::clone(this), extensions))
        .map(|(old_executor, old_extensions)| (Some(old_executor), old_extensions));
      Ok(old)
    });
    match result {
      | Ok(to_drop) => {
        if let Some((old_executor, old_extensions)) = to_drop {
          drop(old_extensions);
          drop(old_executor);
        }
        Ok(())
      },
      | Err(extensions) => Err(extensions),
    }
  }

  /// Keeps `this` and `extensions` alive until background termination completes
  /// and `CompleteTerminationOnDrop` / `ForceReleaseOnDrop` clears them.
  pub(crate) fn keep_alive_until_terminated(this: &Arc<Executor>, extensions: Arc<dyn ExtensionRegistry>) {
    let dropped = this.inner.with(|s| {
      if s.keep_alive_closed {
        Some((None, extensions))
      } else {
        s.self_keep_alive
          .replace((Arc::clone(this), extensions))
          .map(|(old_executor, old_extensions)| (Some(old_executor), old_extensions))
      }
    });
    if let Some((old_executor, old_extensions)) = dropped {
      drop(old_extensions);
      drop(old_executor);
    }
    // A refusal can arrive between the wait timing out and the handover.
    this.release_abandoned_dead_end();
  }

  /// Drives the system with `run`, and runs the internal tasks that wait
  /// outside its permit, until neither finds more.
  pub(crate) fn drain(executor: &Executor, run: impl Fn(&Executor)) {
    loop {
      executor.drain_internal_tasks();
      Self::lend(executor, &run);
      if !executor.has_internal_tasks() {
        return;
      }
    }
  }

  /// Runs the system termination callbacks, the last registered first. One
  /// that panics under the failure catcher is reported and the rest still
  /// run, as each Pekko callback runs in its own `Future.andThen`
  /// (`ActorSystem.scala:1335-1363`). When the report panics as well, the rest
  /// still run, and the end of the system fails with that panic.
  fn run_system_termination_callbacks(
    shared: &SharedTables,
    mut callbacks: DropOneByOne<Vec<SystemTerminationCallback>>,
  ) {
    while let Some(callback) = callbacks.pop() {
      match shared.failure_catcher() {
        | Some(catcher) => {
          let mut slot = Some(callback);
          let mut body = move || {
            if let Some(callback) = slot.take() {
              callback();
            }
          };
          if let RunOutcome::Failed { message, cause_type, payload } = catcher.run(&mut body) {
            let raised = shared.report_termination_callback_failure(message, cause_type, payload, catcher);
            shared.fail_termination(raised);
          }
        },
        | None => callback(),
      }
    }
  }
}

/// Wakes the callers that wait for the end of the system when a call into it
/// ends, also when it unwinds.
struct WakeWaiters<'a> {
  shared: &'a SharedTables,
}

impl Drop for WakeWaiters<'_> {
  fn drop(&mut self) {
    let shared = self.shared;
    if shared.settle_attention.has_sleepers() && (shared.reservations.live() == 0 || shared.timer_floor.take_lowered())
    {
      shared.wake_waiters();
    }
  }
}

/// Gives the termination callback queue back when its driver unwinds, so a
/// later notice drives it again.
struct TerminationCallbackDriver<'a> {
  shared: &'a SharedTables,
  armed: bool,
}

impl Drop for TerminationCallbackDriver<'_> {
  fn drop(&mut self) {
    if self.armed {
      self.shared.inner.with(|s| {
        s.driving_termination_callbacks = false;
        s.callbacks_context = None;
      });
    }
  }
}

struct DeferredCompletionContextGuard<'a> {
  shared: &'a SharedTables,
  context: usize,
}

impl Drop for DeferredCompletionContextGuard<'_> {
  fn drop(&mut self) {
    self.shared.inner.with(|s| match s.deferred_completion_contexts.get_mut(&self.context) {
      | Some(depth) if *depth > 1 => *depth -= 1,
      | _ => {
        s.deferred_completion_contexts.remove(&self.context);
      },
    });
  }
}

/// Puts a lent termination callback back in its slot when the call returns
/// or unwinds. The slot's lock is taken only to swap the function back, and
/// the value swapped out is empty.
struct TerminationCallbackLoan<'a> {
  slot: &'a TerminationCallback,
  function: Option<TerminationFunction>,
}

impl Drop for TerminationCallbackLoan<'_> {
  fn drop(&mut self) {
    let function = &mut self.function;
    self.slot.with(|slot| mem::swap(slot, function));
  }
}

#[cfg(feature = "test-support")]
struct SyncFrameGuard<'a> {
  shared: &'a SharedTables,
  id: u64,
  finished: bool,
}

#[cfg(feature = "test-support")]
impl SyncFrameGuard<'_> {
  fn finish(mut self) -> bool {
    self.finished = true;
    self.shared.active_sync_frames.fetch_sub(1, Ordering::AcqRel);
    self.shared.inner.with(|s| {
      if let Some(position) = s.sync_frames.iter().rposition(|frame| frame.id == self.id) {
        s.sync_frames.remove(position).stopped
      } else {
        false
      }
    })
  }
}

#[cfg(feature = "test-support")]
impl Drop for SyncFrameGuard<'_> {
  fn drop(&mut self) {
    if !self.finished {
      self.shared.active_sync_frames.fetch_sub(1, Ordering::AcqRel);
      self.shared.inner.with(|s| {
        if let Some(position) = s.sync_frames.iter().rposition(|frame| frame.id == self.id) {
          s.sync_frames.remove(position);
        }
      });
    }
  }
}

/// On an uncaught panic escaping a mailbox delivery or direct receive, applies
/// `exit-on-fatal-error` if configured and triggers ordinary `begin_termination`
/// before letting the panic continue unwinding (`ActorSystem.scala:875-924`,
/// design §1.3 & §4.10).
struct FatalTerminateOnUnwind<'a> {
  shared: &'a SharedTables,
  armed: bool,
}

impl<'a> FatalTerminateOnUnwind<'a> {
  fn new(shared: &'a SharedTables) -> Self {
    Self { shared, armed: true }
  }

  fn disarm(mut self) {
    self.armed = false;
  }
}

impl Drop for FatalTerminateOnUnwind<'_> {
  fn drop(&mut self) {
    if self.armed {
      if self.shared.exit_on_fatal_error() {
        execution_host::ignore_unwind(|| self.shared.boundary.exit_on_fatal_error());
      }
      execution_host::ignore_unwind(|| self.shared.begin_termination());
    }
  }
}

/// Ensures `finish_after_termination_callbacks` runs even if a termination
/// callback panics on a catcherless host.
struct FinishTerminationOnDrop<'a> {
  shared: &'a SharedTables,
}

impl Drop for FinishTerminationOnDrop<'_> {
  fn drop(&mut self) {
    self.shared.finish_after_termination_callbacks();
  }
}

/// Stops the scheduler and the pools even if cleanup unwinds.
/// Declared inside [`CompleteTerminationOnDrop`] / [`ForceReleaseOnDrop`] so
/// that if `scheduler.close()` itself panics on a catcherless host, the outer
/// guard still completes `when_terminated` and releases `self_keep_alive`.
struct StopSchedulerOnDrop<'a> {
  shared: &'a SharedTables,
}

impl Drop for StopSchedulerOnDrop<'_> {
  fn drop(&mut self) {
    self.shared.stop_scheduler_only();
  }
}

/// Wakes a registered `SystemDriver::poll_end` waker and/or boundary driver
/// signal outside every lock and even if keep-alive teardown unwinds.
struct WakeReleaseOnDrop<'a> {
  shared: &'a SharedTables,
  waker: Option<Waker>,
  wake_driver: bool,
}

impl Drop for WakeReleaseOnDrop<'_> {
  fn drop(&mut self) {
    if let Some(waker) = self.waker.take() {
      execution_host::ignore_unwind(|| waker.wake());
    }
    if self.wake_driver {
      execution_host::ignore_unwind(|| self.shared.wake_driver());
    }
  }
}

/// Ensures `when_terminated` completion and keep-alive release run even if
/// `boundary.close()` or `scheduler.close()` unwinds.
struct CompleteTerminationOnDrop<'a> {
  shared: &'a SharedTables,
  complete_future: bool,
}

impl Drop for CompleteTerminationOnDrop<'_> {
  fn drop(&mut self) {
    let release_waker = if self.complete_future {
      let wakers = self.shared.termination.complete(Terminated::new(self.shared.root_guardian.clone(), true, true));
      for waker in wakers {
        execution_host::ignore_unwind(|| waker.wake());
      }
      if let Some(stale) = self.shared.take_driver_end_waker() {
        execution_host::ignore_unwind(|| drop(stale));
      }
      None
    } else {
      self.shared.termination.clear_driver_waker();
      self.shared.mark_released_without_completion()
    };
    let _wake = WakeReleaseOnDrop { shared: self.shared, waker: release_waker, wake_driver: !self.complete_future };
    self.shared.reservations.wake();
    self.shared.clear_self_keep_alive();
  }
}

/// Ensures reservation closure (arming `when_terminated` once the last active
/// reservation releases, unless `/` failed or the termination callbacks were
/// refused) and keep-alive release run even if
/// cleanup or `scheduler.close()` unwinds.
struct ForceReleaseOnDrop<'a> {
  shared: &'a SharedTables,
  complete_future: bool,
}

impl Drop for ForceReleaseOnDrop<'_> {
  fn drop(&mut self) {
    let completion = self
      .complete_future
      .then(|| (self.shared.termination.clone(), Terminated::new(self.shared.root_guardian.clone(), true, true)));
    self.shared.reservations.arm_completion(completion);
    let release_waker = if self.complete_future {
      if let Some(stale) = self.shared.take_driver_end_waker() {
        execution_host::ignore_unwind(|| drop(stale));
      }
      None
    } else {
      self.shared.termination.clear_driver_waker();
      self.shared.mark_released_without_completion()
    };
    let _wake = WakeReleaseOnDrop { shared: self.shared, waker: release_waker, wake_driver: true };
    self.shared.clear_self_keep_alive();
  }
}

/// Guard tracking a turn that a caller takes, such as `run_one` or a step of a
/// blocking wait, so a `SystemDriver` cannot attach during it.
pub(crate) struct ManualDriveGuard<'a> {
  shared: &'a SharedTables,
}

impl Drop for ManualDriveGuard<'_> {
  fn drop(&mut self) {
    self.shared.inner.with(|s| {
      s.manual_drive_depth = s.manual_drive_depth.saturating_sub(1);
    });
  }
}

/// Finishes the items that a stop of all actors has left when one step
/// unwinds: an open mailbox keeps the system through its executor link (#101).
/// On a normal end none is left.
struct RestOnUnwind<'a, T> {
  rest: slice::Iter<'a, T>,
  finish: fn(&T),
}

impl<'a, T> RestOnUnwind<'a, T> {
  fn new(items: &'a [T], finish: fn(&T)) -> Self {
    Self { rest: items.iter(), finish }
  }
}

impl<'a> RestOnUnwind<'a, ActorRef> {
  fn mailboxes(actors: &'a [ActorRef]) -> Self {
    Self::new(actors, |actor| drop(SharedTables::close_actor_mailbox_for_stop_all(actor)))
  }
}

impl<T> Drop for RestOnUnwind<'_, T> {
  fn drop(&mut self) {
    for item in self.rest.by_ref() {
      execution_host::ignore_unwind(|| (self.finish)(item));
    }
  }
}

/// Releases the watches of the watchers without a cell when the system ends,
/// also when a step before the release unwinds: a target of another system
/// lists its watcher until it gets the `Unwatch`.
struct WatchesOnUnwind<'a> {
  shared: &'a SharedTables,
  functions: slice::Iter<'a, ActorRef>,
  /// The watchers and their targets.
  taken: VecDeque<(ActorRef, ActorRef)>,
  released: BTreeSet<(WatchKey, WatchKey)>,
}

impl<'a> WatchesOnUnwind<'a> {
  fn new(shared: &'a SharedTables, functions: &'a [ActorRef]) -> Self {
    Self { shared, functions: functions.iter(), taken: VecDeque::new(), released: BTreeSet::new() }
  }

  /// Takes the watches of the function references, which are closed, and
  /// returns who watched them.
  fn take_from_functions(&mut self) -> Vec<(ActorRef, ActorRef)> {
    let mut watchers = Vec::new();
    for reference in self.functions.by_ref() {
      let Some((watching, outside_watching, watched_by)) =
        reference.function_ref_state().and_then(|state| state.take_on_stop())
      else {
        continue;
      };
      let watchees = outside_watching.into_iter().chain(watching);
      self.taken.extend(watchees.map(|watchee| (reference.clone(), watchee)));
      watchers.extend(watched_by);
    }
    watchers
  }

  /// Sends one `Unwatch` to each target that either watch API holds for a watcher,
  /// as a `FunctionRef` that stops does (`ActorRef.scala:899-922`).
  fn release_non_cell_watches(&mut self) {
    while let Some((watcher, watchee)) = self.taken.pop_front() {
      if self.released.insert((watcher.watch_key(), watchee.watch_key())) {
        let target = watchee.clone();
        self.shared.send_system_message(&target, SystemMessage::Unwatch { watchee, watcher });
      }
    }
  }
}

impl Drop for WatchesOnUnwind<'_> {
  fn drop(&mut self) {
    execution_host::ignore_unwind(|| drop(self.take_from_functions()));
    while !self.taken.is_empty() {
      execution_host::ignore_unwind(|| self.release_non_cell_watches());
    }
  }
}

/// Fields drop in order, even on refusal or unwind. Releasing the last share
/// wakes `ActorSystem::drop`, so the task must give up its executor first.
struct TerminationTask {
  callbacks: DropOneByOne<Vec<SystemTerminationCallback>>,
  executor: Arc<Executor>,
  _share: Option<WorkShare>,
}

impl TerminationTask {
  fn run(self) {
    self.executor.execute_termination_callbacks_and_complete(self.callbacks);
  }
}

/// Prunes `orphaned_stopping` on both normal completion and unwind once
/// `ActorNode::claim_inactive` succeeds.
struct OrphanedStoppingGuard<'a> {
  shared: &'a SharedTables,
  key: ActorKey,
}

impl Drop for OrphanedStoppingGuard<'_> {
  fn drop(&mut self) {
    self.shared.prune_orphaned_stopping(self.key);
  }
}

impl Drop for SharedTables {
  fn drop(&mut self) {
    // The panic of an actor may be what drops the tables, and the other actors may panic too.
    if !self.routes_closed.load(Ordering::Acquire) {
      execution_host::ignore_unwind(|| self.cleanup_tables_and_boundary());
    }
    if let Some(waker) = self.take_driver_end_waker() {
      execution_host::ignore_unwind(|| waker.wake());
    }
  }
}

impl MailboxCell for ActorCell {
  type Env<'a> = &'a SharedTables;

  fn invoke(&mut self, shared: &mut &SharedTables, mailbox: &Mailbox<Self>, envelope: Envelope) -> Next {
    shared.invoke(self, mailbox, envelope)
  }

  fn system_invoke(&mut self, shared: &mut &SharedTables, mailbox: &Mailbox<Self>, message: SystemMessage) {
    shared.system_invoke(self, mailbox, message);
  }

  fn is_addressed_by(&self, envelope: &Envelope) -> bool {
    envelope.recipient().is_none_or(|recipient| *recipient == self.self_ref())
  }

  fn route_closed_system_message(
    &mut self,
    shared: &mut &SharedTables,
    _mailbox: &Mailbox<Self>,
    message: SystemMessage,
  ) -> ControlFlow<()> {
    shared.drain_to_dead_letters(message, self.self_ref())
  }

  fn route_closed_messages(&mut self, mailbox: &Mailbox<Self>, rest: Vec<Envelope>) {
    let recipient = self.self_ref();
    match mailbox.executor().and_then(|executor| executor.system_tables()) {
      | Some(shared) => shared.publish_envelopes_to_dead_letters(DropOneByOne(rest), &recipient, Refusal::Closed),
      | None => mailbox.route_refused_all(Refused::Late(DropOneByOne(rest)), &recipient),
    }
  }
}
