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
use core::time::Duration;

use fraktor_actor_kernel_domain::{
  actor::{Address, SelectionAnchor},
  dispatch::{mailbox::ClosedSystemMessageRoute, ActorExecutorPlacement, DefaultDispatcherPolicy},
  executor::{
    CallingThreadLockDecision, FatalDeliveryState, PoolDrainDecision, PoolDrainInput, TerminationSettleDecision,
    TerminationSettleInput,
  },
  supervision::{RestartHistory, RetryLimit, StrategySelection, StrategySelectionInput, SupervisionDirective},
};
use fraktor_actor_port::{
  supervision::{FailureCatcher, RunOutcome},
  sync::LockFactory,
  Clock, DeadLetterTrampoline, DispatcherExecutor, DispatcherExecutorFactory, PanicPayload, Runnable,
};
#[cfg(target_has_atomic = "64")]
use portable_atomic::AtomicU64;
use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

#[cfg(feature = "blocking-api")]
use super::timing::SYSTEM_BOUND_PRUNE_MIN;
use super::{
  boundary_gate::BoundaryGate,
  cell::{AllForOneChildren, CellActivity, CellFrame, ChildRecord, ChildTable, CreationFailure, SupervisionSends},
  child_names::ChildNames,
  dispatcher_execution_context::{DispatcherExecutionContext, DISPATCHER_LOG_SOURCE},
  dispatcher_mailbox::{ConfiguredDispatcher, DefaultExecutorFallback, DispatcherInstance, DispatcherLookup},
  dispatcher_task_executor::DispatcherTaskExecutor,
  end_stage::{EndStage, SystemDown},
  executor_id::ExecutorId,
  guardian::{
    Guardian, SystemGuardianPhase, SystemLifecycle, TerminationOrder, UserGuardianSenderGeneration,
    UserGuardianWatchDelivery,
  },
  internal_task_executor::{DeferredCompletionGuard, InternalTaskExecutor},
  routing::DeferredPool,
  settle_attention::SettleAttention,
  spawn::{FailStartOnUnwind, SpawnOrigin},
  timer_floor::TimerFloor,
  timing::{
    ClockGeneration, NotInfluenceRegistry, ReceiveTimeoutBooking, ReceiveTimeoutIndex, ReceiveTimeoutIndexed,
    ScatterGatherTimeout,
  },
};
use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::next_actor_id;
use crate::kernel::actor::actor_ref::next_actor_ref;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_ref::ActorRefKind;
use crate::kernel::actor::actor_ref::SystemRoute;
use crate::kernel::actor::actor_ref::UidSelector;
use crate::kernel::actor::actor_ref_provider::BubbleWalker;
use crate::kernel::actor::actor_selection::ActorSelection;
use crate::kernel::actor::actor_selection::ActorSelectionMessage;
#[cfg(feature = "blocking-api")]
use crate::kernel::actor::actor_system::blocking::WaitDrivers;
use crate::kernel::actor::actor_system::configuration::DebugSettings;
use crate::kernel::actor::actor_system::configuration::FatalErrorSettings;
use crate::kernel::actor::actor_system::configuration::ShutdownHooksSettings;
use crate::kernel::actor::actor_system::coordinated_shutdown::CoordinatedShutdownSettings;
use crate::kernel::actor::actor_system::termination::TerminationFuture;
use crate::kernel::actor::actor_system::RejectedExecutionException;
use crate::kernel::actor::actor_system::SystemParts;
use crate::kernel::actor::actor_system::SystemPlatform;
use crate::kernel::actor::address::ActorPathExtractor;
use crate::kernel::actor::address::RelativeActorPath;
use crate::kernel::actor::dead_letter::DeadLettersShared;
use crate::kernel::actor::deploy::Deployer;
use crate::kernel::actor::dispatch_settings::CapacityLimit;
use crate::kernel::actor::dispatch_settings::DispatchSettings;
use crate::kernel::actor::error::ActorKilledException;
use crate::kernel::actor::error::IllegalStateException;
use crate::kernel::actor::logging::ActorLogClass;
use crate::kernel::actor::logging::Debug;
use crate::kernel::actor::logging::Error;
use crate::kernel::actor::logging::EventSink;
use crate::kernel::actor::logging::Warning;
use crate::kernel::actor::receive_timeout::ReceiveTimeoutState;
use crate::kernel::actor::scheduler::Cancellable;
use crate::kernel::actor::scheduler::LightArrayRevolverScheduler;
use crate::kernel::actor::scheduler::Scheduler;
use crate::kernel::actor::scheduler::SchedulerLogEvent;
use crate::kernel::actor::scheduler::SystemScheduler;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::actor::scheduler::WeakScheduler;
use crate::kernel::actor::supervision::run_actor_hook;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::supervision::ActorKind;
use crate::kernel::actor::supervision::CauseLink;
use crate::kernel::actor::supervision::DeathPactException;
use crate::kernel::actor::supervision::Directive;
use crate::kernel::actor::supervision::ErrorCause;
use crate::kernel::actor::supervision::FailureCause;
use crate::kernel::actor::supervision::FailureDescriptions;
use crate::kernel::actor::supervision::FailureKind;
use crate::kernel::actor::supervision::HookOutcome;
use crate::kernel::actor::supervision::SupervisionContext;
use crate::kernel::actor::supervision::SupervisorStrategy;
use crate::kernel::actor::system_guardian::RegisterTerminationHook;
use crate::kernel::actor::system_guardian::TerminationHook;
use crate::kernel::actor::system_guardian::TerminationHookDone;
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::fsm::SyncSetStateReply;
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::ActorControl;
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::ActorHandle;
use crate::kernel::actor::timer::TimerSchedulerImpl;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::ActorIdentity;
use crate::kernel::actor::BehaviorStack;
use crate::kernel::actor::Identify;
use crate::kernel::actor::Kill;
use crate::kernel::actor::PoisonPill;
use crate::kernel::actor::Props;
use crate::kernel::actor::SharedTrampoline;
use crate::kernel::actor::Terminated;
use crate::kernel::actor::WatchNotice;
use crate::kernel::dispatch::calling_thread::CallingThreadRunner;
use crate::kernel::dispatch::calling_thread::CountedTask;
use crate::kernel::dispatch::calling_thread::ManualExecutor;
use crate::kernel::dispatch::calling_thread::ManualTask;
use crate::kernel::dispatch::calling_thread::ReadyTask;
use crate::kernel::dispatch::calling_thread::TicketMaker;
use crate::kernel::dispatch::calling_thread::Turn;
#[cfg(feature = "test-support")]
use crate::kernel::dispatch::mailbox::AcquireCell;
use crate::kernel::dispatch::mailbox::Mailbox;
use crate::kernel::dispatch::mailbox::MailboxCell;
use crate::kernel::dispatch::mailbox::MailboxRun;
use crate::kernel::dispatch::mailbox::Next;
use crate::kernel::dispatch::mailbox::ReservationTracker;
use crate::kernel::dispatch::mailbox::RunOutcome as MailboxOutcome;
use crate::kernel::dispatch::mailbox::RunRef;
use crate::kernel::dispatch::message_queue::LoggerQueue;
use crate::kernel::dispatch::ActorInitializationException;
use crate::kernel::dispatch::CauseOrigin;
use crate::kernel::dispatch::DispatcherKind;
use crate::kernel::dispatch::Dispatchers;
use crate::kernel::dispatch::Failure;
use crate::kernel::dispatch::InitializationWrapper;
use crate::kernel::dispatch::RestartCause;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::dispatch::Throughput;
use crate::kernel::dispatch::DEFAULT_DISPATCHER_ID;
use crate::kernel::event::EventStream;
use crate::kernel::event::EventStreamBus;
use crate::kernel::event::EventStreamBusWeak;
#[cfg(feature = "blocking-api")]
use crate::kernel::executor::timing::SystemBoundDeadline;
use crate::kernel::executor::ActorCell;
use crate::kernel::executor::ActorTree;
use crate::kernel::executor::ArrivalNotice;
use crate::kernel::executor::DeathWatch;
use crate::kernel::executor::DeferredReply;
use crate::kernel::executor::FailedMessage;
use crate::kernel::executor::ScatterGatherTimeoutKey;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::executor::TerminatedNotice;
use crate::kernel::executor::WatchKey;
#[cfg(not(target_has_atomic = "64"))]
use crate::kernel::id_allocator::IdAllocator;
use crate::kernel::message::Envelope;
use crate::kernel::message::Message;
use crate::kernel::message::MessageKind;
use crate::kernel::sync::Arc;
use crate::kernel::sync::LockCell;
use crate::kernel::sync::SpinLockFactory;
use crate::kernel::sync::Weak;

#[cfg(test)]
#[path = "executor_value_test.rs"]
mod tests;

use crate::kernel::actor::actor_system::WeakActorSystem;
use crate::kernel::actor::actor_system::{ExtensionRegistry, SystemUid};
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::GuardianSupervisorStrategy;
use crate::kernel::dispatch::DispatcherPrerequisites;
use crate::kernel::event::UnsubscriberNotice;
use crate::kernel::execution_host;
use crate::kernel::execution_host::catch_unwind;
use alloc::collections::btree_map::Entry;
use alloc::format;
use alloc::vec;
use alloc::vec::IntoIter;
use core::any;
use core::any::Any;
use core::any::TypeId;
use core::cell::Cell;
use core::hint;
use core::mem;
use core::mem::ManuallyDrop;
use core::ops::Deref;

/// The cause name Pekko reports when `Kill` ends an actor.
const ACTOR_KILLED_CAUSE: &str = "ActorKilledException";

/// The cause name Pekko reports when an actor leaves `Terminated` unhandled.
const DEATH_PACT_CAUSE: &str = "DeathPactException";

/// The cause name Pekko reports when an actor fails during `preStart`.
const ACTOR_INITIALIZATION_CAUSE: &str = "ActorInitializationException";

/// The cause a pool routee's refused configuration raises.
pub(super) const CONFIGURATION_CAUSE: &str = "ConfigurationException";

/// The cause name Pekko reports when `pre_restart` throws.
const PRE_RESTART_CAUSE: &str = "PreRestartException";

/// The cause name Pekko reports when a restart itself fails.
const POST_RESTART_CAUSE: &str = "PostRestartException";

/// The cause name Pekko reports for a rejected timer delay.
pub(super) const ILLEGAL_ARGUMENT_CAUSE: &str = "IllegalArgumentException";

/// The cause name Pekko reports when one of its own `assert`s fails in an
/// actor's run.
const ASSERTION_ERROR_CAUSE: &str = "AssertionError";

/// The message a `Kill` carries into the failure of the instance it ends.
const ACTOR_KILLED_MESSAGE: &str = "Kill";

/// The log class the ported tests pass for an event an actor raises.
pub(crate) const ACTOR_LOG_CLASS: i32 = 3;

/// The cause Pekko throws when a defunct guardian is asked for a child.
///
/// Mirrors the `IllegalStateException` of `Children.attachChild`.
pub(crate) const TERMINATED_MESSAGE: &str = "cannot create children while terminating or terminated";

/// The cause name Pekko reports when the child-terminated hook fails.
///
/// Mirrors the `IllegalStateException("handleChildTerminated failed")` that
/// `FaultHandling.handleChildTerminated` logs when the hook throws while its
/// actor is terminating.
const HANDLE_CHILD_TERMINATED_FAILED_CAUSE: &str = "IllegalStateException";

/// The message Pekko attaches to the logged failure of the child-terminated
/// hook.
const HANDLE_CHILD_TERMINATED_FAILED_MESSAGE: &str = "handleChildTerminated failed";

/// The throughput of the dispatcher a test drives by hand, as Pekko's default
/// (`reference.conf:622`).
pub(super) const MANUAL_THROUGHPUT: u32 = 5;
/// The throughput of the default dispatcher when a `BootstrapSetup` gives
/// its execution context, as `pekko.actor.default-dispatcher.throughput`
/// (`reference.conf`).
pub(super) const DEFAULT_THROUGHPUT: u32 = 5;

/// How long a wait on a boundary without a wake signal polls the boundary
/// before it looks at the mailboxes again.
const POLL_SLICE: Duration = Duration::from_millis(1);
/// The longest one sleep for an arrival lasts in a system whose callers wait
/// for the permit (#256).
const SHARED_ARRIVAL_SLICE: Duration = Duration::from_millis(10);

/// The key the executor finds an actor's entry by: the identifier and the
/// generation of its handle.
pub(crate) type ActorKey = (u64, u32);

/// What the shared actor table keeps for one live actor: its handle, mailbox,
/// supervision record, restart history for a child without a parent record,
/// and routee configuration for a pool that has yet to start.
pub(super) struct ActorEntry {
  pub(super) self_ref: ActorRef,
  pub(super) mailbox: Arc<Mailbox<ActorCell>>,
  pub(super) log_class: ActorLogClass,
  pub(super) actor_kind: ActorKind,
  pub(super) tags: BTreeSet<String>,
  pub(super) supervision: Option<ParentEntry>,
  pub(super) function_ref_registration_closed: bool,
  pub(super) restart_history: RestartHistory,
  pub(super) deferred_pool: Option<DeferredPool>,
  pub(super) child_names: ChildNames,
  pub(super) dispatcher_id: Option<String>,
  pub(super) activity: Arc<CellActivity>,
}

/// What a parent waits for its dying children for (Pekko's
/// `ChildrenContainer.SuspendReason` without `UserRequest`: a child that a
/// user stops leaves nothing to go on with once it has gone).
#[derive(Clone)]
pub(super) enum WaitReason {
  /// A start that failed is tried again once the children of the failed
  /// attempt have gone (Pekko's `faultCreate`).
  Creation,
  /// The second half of a restart runs once the children that the first half
  /// stopped have gone (Pekko's `faultRecreate`).
  Recreation(RestartCause),
  /// The parent itself stops, and finishes once every child has gone
  /// (Pekko's `terminate`). An actor waiting in this reason is only
  /// suspended: it is not in the child-waiting state that sets system
  /// messages aside (state 2).
  Termination,
}

/// One parent and the facts the executor keeps on its behalf.
///
/// Mirrors the `Children` container that a Pekko `ActorCell` holds for one
/// actor: the strategy the parent applies to its children, every child from
/// its creation until the parent has handled its `ChildTerminated`, the
/// children asked to stop, and what the parent waits for them for. The
/// executor keeps this apart from the parent's cell because the cell is out of
/// the table while the parent handles a message, yet the parent may still ask
/// for a child inside that delivery.
pub(super) struct ParentEntry {
  pub(super) parent: ActorRef,
  pub(super) strategy: SupervisorStrategy,
  /// Every child, named or not, from its creation until the parent has
  /// handled its `ChildTerminated` (Pekko's `ChildrenContainer`).
  pub(super) children: ChildTable,
  /// The children asked to stop that have not ended yet, by the key of
  /// their handle (Pekko's `shallDie`, which adds to the `toDie` set of
  /// `TerminatingChildrenContainer`).
  dying: BTreeSet<ActorKey>,
  /// What the parent waits for its dying children for (Pekko's
  /// `TerminatingChildrenContainer`).
  waiting: Option<WaitReason>,
}

impl ParentEntry {
  pub(super) fn new(parent: ActorRef, strategy: SupervisorStrategy) -> Self {
    Self { parent, strategy, children: ChildTable::default(), dying: BTreeSet::new(), waiting: None }
  }

  /// Returns whether `child` is in the table, by the identifier and the
  /// generation of its handle (Pekko's `getChildByRef`).
  fn holds(&self, child: &ActorRef) -> bool {
    self.children.contains(child)
  }

  /// Returns the record of `child`, when the table holds it.
  fn child_record(&self, child: &ActorRef) -> Option<&ChildRecord> {
    self.children.get(child)
  }

  /// Returns the record of `child` to change, when the table holds it.
  fn child_record_mut(&mut self, child: &ActorRef) -> Option<&mut ChildRecord> {
    self.children.get_mut(child)
  }

  /// Returns whether the parent waits for its children, for any reason.
  pub(super) fn is_waiting(&self) -> bool {
    self.waiting.is_some()
  }

  /// Returns whether the parent stops (Pekko's `isTerminating`).
  pub(super) fn is_terminating(&self) -> bool {
    matches!(self.waiting, Some(WaitReason::Termination))
  }

  /// Returns whether the parent waits for its children (Pekko's
  /// `waitingForChildrenOrNull`, `dungeon/Children.scala:203-206`).
  /// `WaitingForChildren` is `Creation` and `Recreation` only; an actor
  /// that waits in `Termination` is only suspended
  /// (`dungeon/ChildrenContainer.scala:58-60`).
  fn waits_for_children(&self) -> bool {
    matches!(self.waiting, Some(WaitReason::Creation | WaitReason::Recreation(_)))
  }

  /// Counts `child` among the children that are to die, when the table holds
  /// it (Pekko's `Children.stop`, which calls `shallDie` for a child only).
  fn mark_dying(&mut self, child: &ActorRef) {
    if self.holds(child) {
      self.dying.insert(child.key());
    }
  }

  /// Records the stopping children and returns the previous wait reason for
  /// the caller to drop outside the executor lock.
  fn wait_for_children(&mut self, reason: WaitReason, dying: Vec<ActorRef>) -> Option<WaitReason> {
    if matches!(reason, WaitReason::Termination) || !dying.is_empty() {
      self.dying = dying.iter().map(ActorRef::key).collect();
      self.waiting.replace(reason)
    } else {
      None
    }
  }

  /// Takes `child` out of the table once it has ended (Pekko's
  /// `removeChildAndGetStateChange`). Returns `None` when the table does not
  /// hold that handle, which leaves the table as it was. Otherwise returns
  /// what the parent waited for when `child` was the last dying child: the
  /// wait ends there, except a stop, which stays marked while it finishes. The
  /// caller drops the removed child record and its strategy outside the executor
  /// lock, together with any returned wait reason.
  fn remove_child(&mut self, child: &ActorRef) -> Option<(ChildRecord, Option<WaitReason>)> {
    let record = self.children.remove(child)?;
    self.dying.remove(&child.key());
    if !self.dying.is_empty() {
      return Some((record, None));
    }
    let ended = self.waiting.take();
    if matches!(&ended, Some(WaitReason::Termination)) {
      self.waiting = Some(WaitReason::Termination);
    }
    Some((record, ended))
  }
}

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
  /// Apply this directive, which the strategy it names chose; the last
  /// field says where the strategy's all-for-one reach came from, when
  /// it has one.
  Apply(Directive, SupervisorStrategy, AllForOne),
  /// The chosen decider panicked, with the panic's message, the name of the
  /// type of the value it threw, and the value itself: the deciding actor
  /// fails with it.
  DeciderPanicked { message: Option<String>, cause_type: &'static str, payload: FailurePayload },
}

/// How a guardian took one ordinary message.
#[derive(Clone, Copy, PartialEq, Eq)]
enum GuardianReceipt {
  /// The guardian received the message and its handling returned normally.
  Completed,
  /// The guardian has no handling for the message, which is reported as
  /// unhandled.
  Unhandled,
  /// The message was consumed without a completed receive: it went to dead
  /// letters, was a stale internal delivery, or failed the guardian.
  Discarded,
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
  pending: Option<Vec<SystemTerminationCallback>>,
}

/// The message a guardian takes to stop one of its own children.
///
/// Mirrors Pekko's `private[pekko] final case class StopChild(child: ActorRef)`
/// (`ActorRefProvider.scala:297`). `ActorSystem::stop` on a top-level child
/// sends it to that child's guardian as an ordinary message, and the guardian
/// stops the child in the order its own queue holds, as
/// `ActorRefProvider.scala:328` and `:357` do. Nothing outside this module can
/// make one, and the built-in guardians take it in `handle_guardian_message`
/// before they would report the message unhandled. A guardian the system was
/// given is an ordinary cell and receives it as an ordinary message, as a
/// custom guardian does in Pekko, whose `autoReceiveMessage` has no case for
/// it (`ActorCell.scala:587-601`).
#[derive(Clone, Debug, PartialEq, Eq)]
struct StopChild {
  child: ActorRef,
}

impl SystemTerminationCallbacks {
  fn new() -> Self {
    Self { pending: Some(Vec::new()) }
  }

  /// Takes `callback` while the list accepts registrations. A closed list
  /// hands the callback back with the refusal, so the caller drops it
  /// outside the lock that guards this list.
  fn register(
    &mut self,
    callback: SystemTerminationCallback,
  ) -> Result<(), (RejectedExecutionException, SystemTerminationCallback)> {
    match &mut self.pending {
      | Some(callbacks) => {
        callbacks.push(callback);
        Ok(())
      },
      | None => Err((RejectedExecutionException::actor_system_already_terminated(), callback)),
    }
  }

  fn close_and_take(&mut self) -> Option<Vec<SystemTerminationCallback>> {
    self.pending.take()
  }
}

/// A DeathWatch registration of a watcher without a cell (a function
/// reference, a test actor, or a guardian's unsubscriber).
pub(super) struct NonCellWatch {
  pub(super) watcher: ActorRef,
  pub(super) watchee: ActorRef,
  /// The notice the user guardian asked for with `watch_with`; every
  /// other watcher without a cell receives the plain `Terminated`.
  message: Option<Message>,
}

/// Creates actors of one shard, runs their messages, and owns their state.
///
/// Mirrors the role of `org.apache.pekko.actor.ActorCell` together with a
/// dispatcher a caller drives by hand: every actor has its own mailbox, a
/// mailbox that has work waits in the [`ManualExecutor`], and a
/// `ShardBoundary` carries what has no mailbox. The executor alone owns the actors' entries; a
/// caller only holds `ActorRef` handles.
///
/// The executor also owns whether the system has been terminated. Keeping that
/// one fact here lets every entry that starts a new actor, including the ones
/// that reach the executor through a weak handle, refuse the request with the
/// same cause as Pekko.
/// The watch change a published unsubscriber debug event carries,
/// applied under a fresh borrow once the event has been published.
///
/// Whether the change still applies is read again from the bus at
/// that moment: a subscription made after the notice was delivered
/// keeps the watch its own register earned, and a registration whose
/// subscription is already gone earns no watch.
#[derive(Clone)]
pub(crate) struct UnsubscriberFollowUp {
  bus: EventStreamBus,
  unsubscriber: ActorRef,
  subscriber: ActorRef,
  register: bool,
}

/// The debug recipients a publication still owes, shared between the
/// executor's lane for the unsubscriber and the publication itself:
/// emptying it from the executor's side (the system stops) ends a
/// publication that is still being sent, without waiting for it.
type DebugRecipients = Arc<LockCell<IntoIter<ActorRef>>>;

/// One unsubscriber's debug publication in progress: the watch change
/// it ends with, the notices of the same unsubscriber that wait
/// behind it, and the recipients it still owes.
struct DebugLane {
  follow_up: UnsubscriberFollowUp,
  waiting: Vec<Envelope>,
  recipients: DebugRecipients,
}

/// The `Terminated` notices an unsubscriber, which has no cell, has not
/// been handed yet, and the subscription table whose notices they wait
/// for.
///
/// Pekko's `EventStream` tells its unsubscriber actor each Register and
/// unregister at once, so the actor takes them in the order they were
/// sent, and the death of a subscriber it watches reaches it after the
/// notices sent before that death (EventStreamUnsubscriber.scala:39-65).
/// The port posts the notices to the shard boundary instead, where they
/// wait for a driver. A `Terminated` for the unsubscriber therefore waits
/// here while a notice the stream has posted is not handled yet, or while
/// a debug publication of the unsubscriber is open, and is handed over
/// once neither holds.
struct UnsubscriberDeaths {
  unsubscriber: ActorRef,
  bus: EventStreamBusWeak,
  held: Vec<(Message, ActorRef)>,
  /// Whether a driver is handing the held deaths over. Only that driver
  /// takes them, so two drivers never hand them over out of order.
  releasing: bool,
}

/// A `watching` or `unwatching` debug event one unsubscriber is
/// publishing, recipient by recipient, outside any borrow of the
/// executor.
///
/// Publishing delivers to the stream's subscribers at once, and a
/// subscriber's handler can reach back into the same system - making
/// a function reference, for one - which borrows the executor again.
/// Sending the event outside the borrow keeps that re-entry outside
/// it, the way Pekko's unsubscriber is a separate actor whose
/// publication never runs inside the registration it answers. The
/// recipients are the ones the bus would reach, taken when the
/// notice was delivered; the dispatcher is held weakly, so a
/// publication outlives neither the system nor its own sending.
pub(crate) struct PendingUnsubscriberDebug {
  manual: Weak<ManualExecutor<ActorCell>>,
  unsubscriber: ActorRef,
  recipients: DebugRecipients,
  event: Message,
  /// Shows the publication to a caller that waits for the end of the system,
  /// from where a call takes it out of the executor's tables until it has
  /// finished or is back in the list.
  in_motion: Option<DeferredCompletionGuard>,
}

/// What a publication leaves behind when it cannot finish on the
/// spot: an unwind out of a subscriber's handler, or an executor
/// another driver holds, puts the remaining work at the head of the
/// dispatcher - the completion when every recipient was sent, the
/// unsent rest otherwise - for the next driver to take up.
struct PublicationGuard(Option<PendingUnsubscriberDebug>);

impl Drop for PublicationGuard {
  fn drop(&mut self) {
    let Some(mut work) = self.0.take() else {
      return;
    };
    // Dropped after the list has the rest, so that one of the two always
    // shows it.
    let _in_motion = work.in_motion.take();
    if let Some(manual) = work.manual.upgrade() {
      if work.recipients.with(|recipients| recipients.len() == 0) {
        manual.prepend(ManualTask::CompleteDebug(work.unsubscriber));
      } else {
        manual.prepend(ManualTask::ResumeDebug(work));
      }
    }
  }
}

/// Releases a mailbox's per-actor `CallingThreadDispatcher` lock (`ctdLock`)
/// when the calling-thread run returns or unwinds (#1224, #2224).
struct CtdLockGuard<'a> {
  mailbox: &'a Mailbox<ActorCell>,
  context: usize,
}

impl Drop for CtdLockGuard<'_> {
  fn drop(&mut self) {
    self.mailbox.ctd_lock.release(self.context);
  }
}

impl PendingUnsubscriberDebug {
  /// Sends the event to the recipients that remain, one at a time,
  /// holding no lock while a recipient's handler runs, and then
  /// finishes the publication under a fresh borrow of `executor`
  /// when it can be borrowed at once.
  ///
  /// The unsubscriber of the original publishes `watching` before it
  /// watches (EventStreamUnsubscriber.scala:40-47), and a watch on a
  /// target that has already ended tells the unsubscriber at once,
  /// whose own publications would overtake this one if the watch went
  /// first; the watch change therefore applies only after the last
  /// recipient. Returns whether the publication finished here: when
  /// another driver holds the executor, the guard above leaves the
  /// completion at the head of the dispatcher and the caller stops
  /// driving. A recipient that panics unwinds to the caller, with
  /// the unsent recipients left for the next driver.
  pub(crate) fn publish(self, executor: Option<&Executor>) -> bool {
    let mut guard = PublicationGuard(Some(self));
    if let Some(work) = guard.0.as_ref() {
      loop {
        let recipient = work.recipients.with(Iterator::next);
        let Some(recipient) = recipient else {
          break;
        };
        recipient.tell(work.event.clone(), recipient.no_sender());
      }
    }
    if let Some(executor) = executor {
      Executor::lend(executor, |lent| {
        if let Some(work) = guard.0.take() {
          lent.complete_debug(&work.unsubscriber);
        }
      });
      return true;
    }
    false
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
  pub(super) actors: BTreeMap<ActorKey, Box<ActorEntry>>,
  ref_parents: Vec<ParentEntry>,
  active_runs: usize,
  /// The frames of the active [`InRunGuard`]s in the order they entered,
  /// each with its execution context ID and the `UserGuardianFailure`
  /// completion flag of the run, so concurrent runs on different threads
  /// never steal each other's `after_run` signal (C2). A context's innermost
  /// run is its last frame. The table keeps its capacity, so a run allocates
  /// nothing in it.
  run_frames: Vec<(usize, Option<Arc<AtomicBool>>)>,
  /// Whether the end of the system has moved the runs that waited in their
  /// mailboxes into the list ([`SharedTables::gather_runs`]).
  runs_gathered: bool,
  /// The registrations of watchers without a cell: their `watching` table.
  pub(super) non_cell_watching: Vec<NonCellWatch>,
  /// The watchers of a watched actor without a cell: its `watched_by` table.
  non_cell_watched_by: Vec<(ActorRef, ActorRef)>,
  pub(super) function_refs: Vec<ActorRef>,
  pub(super) event_stream: Option<EventStream>,
  /// The frames of the user guardian's hook and of the deliveries the
  /// executor runs outside a cell's `receive`; a message a cell receives and
  /// a hook of a cell are counted in its `CellActivity` instead.
  running: Vec<ActorKey>,
  /// The frame counts of the actors a fatal end took out of the table while
  /// another context still ran one of them. That run goes on, and its actor
  /// lives until its last frame returns.
  cut_off: Vec<(ActorKey, Arc<CellActivity>)>,
  termination_callbacks: Vec<TerminationCallback>,
  termination_callback_queue: VecDeque<(ActorRef, Vec<TerminationCallback>)>,
  driving_termination_callbacks: bool,
  /// Nesting depth of active deferred system termination completion frames per
  /// execution context, so callbacks calling `terminate_and_run` never wait
  /// for their own completion.
  deferred_completion_contexts: BTreeMap<usize, usize>,
  /// Guard ensuring only one driver enters fatal `finish_termination` at a time.
  fatal_cleanup_in_progress: bool,
  system_termination_callbacks: SystemTerminationCallbacks,
  /// Callbacks taken by `stop_all` while teardown and boundary close are still
  /// in progress; only published atomically with `defer_completion` once
  /// boundary close finishes, and dropped by `mark_fatal` after any unwind is
  /// caught.
  pending_stop_callbacks: Vec<SystemTerminationCallback>,
  drained_system_callbacks: Vec<SystemTerminationCallback>,
  pub(super) dead_letter_listener: Option<ActorRef>,
  /// Parents whose `child_terminated` hook attempted to spawn a child while
  /// terminating, keyed per parent actor so concurrent hooks never interfere (C1).
  pub(super) hook_child_creation_refused: BTreeSet<ActorKey>,
  /// The generation of [`SharedTables::clock`], advanced with it in the
  /// same section, so a deadline taken under this lock is compared with a
  /// time read from the clock of the same generation.
  pub(super) clock_generation: ClockGeneration,
  pub(super) dispatch_settings: DispatchSettings,
  pub(super) deployer: Deployer,
  pub(super) scheduler_tick_duration: Duration,
  /// The warning Pekko's scheduler logs when it raised the tick, held until
  /// the event stream is installed.
  pub(super) tick_duration_warning: Option<String>,
  pub(super) function_parents: Vec<(ActorRef, ActorRef)>,
  /// The targets that a function reference watches by itself, as pairs of the
  /// reference and the target (`FunctionRef.watching`, `ActorRef.scala:889`).
  /// The reference is also in the target's table, and the target tells it.
  pub(super) function_watching: Vec<(ActorRef, ActorRef)>,
  pub(super) lifecycle: SystemLifecycle,
  pub(super) guardian_strategy: SupervisorStrategy,
  system_guardian_failure_claimed: bool,
  user_guardian_pending_watches: BTreeMap<WatchKey, (u64, Option<Message>)>,
  user_guardian_watch_serial: u64,
  user_guardian_watch_commands: VecDeque<(ActorRef, SystemMessage)>,
  draining_user_guardian_watch_commands: bool,
  /// The sender of the last failure `/user` handled or incurred. Its
  /// child-terminated hooks read it as Pekko reads `currentMessage`.
  user_guardian_last_sender: Option<ActorRef>,
  user_guardian_sender_generation: UserGuardianSenderGeneration,
  pending_unsubscriber_debug: VecDeque<PendingUnsubscriberDebug>,
  debug_lanes: Vec<DebugLane>,
  unsubscriber_deaths: Vec<UnsubscriberDeaths>,
  termination_hooks: Vec<ActorRef>,
  /// The numbers of the parents without an entry of their own: the built-in
  /// guardians, and a pool head until it is registered.
  pub(super) entryless_child_names: BTreeMap<ActorKey, ChildNames>,
  pub(super) dispatchers: Dispatchers,
  /// What has been made of each configured dispatcher.
  pub(super) dispatcher_instances: BTreeMap<String, DispatcherInstance>,
  /// How to make the executor of each actor of a pinned dispatcher (#256).
  pub(super) pinned_factories: BTreeMap<String, Arc<dyn DispatcherExecutorFactory>>,
  /// How to make a fallback executor for a configured dispatcher that has no
  /// explicit executor registration, matching `defaultDispatcherConfig` (#1753).
  pub(super) default_executor_factory: Option<DefaultExecutorFallback>,
  pub(super) self_shared: Weak<SharedTables>,
  pub(super) receive_timeouts: BTreeMap<ActorKey, ReceiveTimeoutState>,
  pub(super) receive_timeout_index: ReceiveTimeoutIndex,
  pub(super) receive_timeout_indexed: ReceiveTimeoutIndexed,
  pub(super) receive_timeout_booking: ReceiveTimeoutBooking,
  pub(super) receive_timeout_tasks: BTreeMap<ActorKey, (u64, Option<Arc<dyn Cancellable>>)>,
  pub(super) scatter_gather_timeouts: BTreeMap<(Duration, ScatterGatherTimeoutKey), ScatterGatherTimeout>,
  pub(super) scatter_gather_timeout_deadlines: BTreeMap<ScatterGatherTimeoutKey, Duration>,
  /// The deadlines that have a task of their own on the scheduler. Whoever takes
  /// one out of here ends it.
  pub(super) scheduled_router_deadlines: BTreeMap<ScatterGatherTimeoutKey, ScheduledRouterDeadline>,
  /// Lowered by every timer put in `receive_timeout_index` or
  /// `scatter_gather_timeouts`.
  pub(super) timer_floor: Arc<TimerFloor>,
  /// The keys of the scatter-gather deadlines the system's termination
  /// discarded before they were due, which never run. Cancelling one still
  /// succeeds, so that a reply or a stop can end its reply address, as Pekko's
  /// scheduler drops an ask's timeout at close and leaves its
  /// `PromiseActorRef` pending (`LightArrayRevolverScheduler.scala` L188-210).
  pub(super) discarded_scatter_gather_timeouts: BTreeSet<ScatterGatherTimeoutKey>,
  /// The deadlines outside the timer table that the system's termination
  /// ends, those of the asks to its actors.
  #[cfg(feature = "blocking-api")]
  pub(super) system_bound_deadlines: Vec<Box<dyn SystemBoundDeadline>>,
  /// The length at which registering a deadline first forgets the gone ones.
  #[cfg(feature = "blocking-api")]
  pub(super) system_bound_prune_at: usize,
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

/// What a caller that waits for the end of the system finds in
/// [`ExecutorState`].
struct EndLook {
  /// Whether the caller is inside work that goes on only after it returns.
  inside_own_work: bool,
  /// Whether some context holds the end or closes the system.
  held: bool,
  /// Whether a call that unwound left the end to the next call into the
  /// system.
  left: bool,
  /// Whether a drive may move the end on.
  due: bool,
}

#[derive(Clone, Copy)]
enum ExecutorTimer {
  ReceiveTimeout,
  ScatterGather(ScatterGatherTimeoutKey),
}

impl ExecutorState {
  /// Returns the slot of the executor of the dispatcher `id` among the pools,
  /// when it has one, and the throughput of its runs.
  pub(super) fn place_of(&self, id: &str) -> Option<(usize, Throughput)> {
    self.dispatcher_instances.get(id).and_then(|instance| instance.place)
  }

  fn can_settle_termination(&self) -> bool {
    self.active_runs == 0 && !self.driving_termination_callbacks
  }

  fn has_run_frame(&self, context: Option<usize>) -> bool {
    let key = context.unwrap_or(0);
    self.run_frames.iter().any(|(frame, _)| *frame == key)
  }

  /// Returns whether `context` is inside work of the system that goes on only
  /// after the context returns: a run, the drive of the end or of the
  /// termination callbacks, or the close of the system.
  fn is_inside_work_of(&self, context: Option<usize>) -> bool {
    self.has_run_frame(context)
      || self.deferred_completion_contexts.contains_key(&context.unwrap_or(0))
      || self.lifecycle.is_driven_by(context)
      || (self.driving_termination_callbacks && self.lifecycle.callbacks_are_driven_by(context))
  }

  /// Leaves the innermost run frame of `context`. A frame that holds a
  /// completion flag gives the flag up instead, and still counts.
  fn leave_run_frame(&mut self, context: Option<usize>) -> Option<Arc<AtomicBool>> {
    let key = context.unwrap_or(0);
    let index = self.run_frames.iter().rposition(|(frame, _)| *frame == key);
    let flag = index.and_then(|index| self.run_frames[index].1.take());
    if flag.is_none() {
      self.active_runs = self.active_runs.saturating_sub(1);
      if let Some(index) = index {
        self.run_frames.remove(index);
      }
      self.lifecycle.mark_due(context);
    }
    flag
  }

  fn termination_settle_decision(&self, start_now: bool, no_work: bool) -> TerminationSettleDecision {
    TerminationSettleDecision::decide(TerminationSettleInput {
      active_runs: self.active_runs,
      driving_callbacks: self.driving_termination_callbacks,
      is_terminating: self.lifecycle.is_terminating(),
      fatal_shutdown_requested: self.lifecycle.is_fatal_shutdown_requested(),
      finish_ready: self.lifecycle.is_finish_ready() && self.termination_callback_queue.is_empty(),
      end_requested: self.lifecycle.is_end_requested() || self.lifecycle.end().is_some(),
      reserved: self.lifecycle.is_reserved(),
      manual_empty: start_now || no_work,
    })
  }

  /// Decides a settle as [`termination_settle_decision`](Self::termination_settle_decision)
  /// does, and records one that `context` gives up only because another
  /// context drives the end, so that the driver looks again before it lets
  /// go (#2317). A settle given up only because the termination callbacks
  /// are being driven is owed to their drive, which settles once more when
  /// it ends (#2336).
  fn settle_decision_from(
    &mut self,
    context: Option<usize>,
    start_now: bool,
    no_work: bool,
  ) -> TerminationSettleDecision {
    let decision = self.termination_settle_decision(start_now, no_work);
    if decision == TerminationSettleDecision::Idle && self.active_runs == 0 {
      if self.driving_termination_callbacks {
        self.lifecycle.owe_callbacks(context);
      } else {
        self.lifecycle.owe_drive(context);
      }
    }
    decision
  }

  fn next_timer(&self) -> Option<(Duration, ExecutorTimer)> {
    [
      self.receive_timeout_index.keys().next().map(|&key| (key, ExecutorTimer::ReceiveTimeout)),
      self
        .scatter_gather_timeouts
        .keys()
        .next()
        .map(|&(deadline, key)| ((deadline, key.sequence()), ExecutorTimer::ScatterGather(key))),
    ]
    .into_iter()
    .flatten()
    .min_by_key(|&(order, _)| order)
    .map(|((deadline, _), timer)| (deadline, timer))
  }

  /// Returns the mailbox of `target` while the actor table holds it.
  fn mailbox_of(&self, target: &ActorRef) -> Option<Arc<Mailbox<ActorCell>>> {
    self.actors.get(&target.key()).map(|entry| Arc::clone(&entry.mailbox))
  }

  /// Returns whether the actor of `key` has not ended. It ends when its
  /// mailbox closes (`isTerminated`, `actor/dungeon/Dispatch.scala:71`),
  /// whatever it does until then: a run has the cell out of the mailbox also
  /// between two messages. An actor whose mailbox a fatal end closed under it
  /// lives until its last frame returns.
  fn has_live_actor(&self, key: ActorKey) -> bool {
    self.actors.get(&key).is_some_and(|entry| !entry.mailbox.is_closed()) || self.runs_frame(key)
  }

  /// Returns whether the actor of `key` runs a frame: a hook or a message
  /// delivery has its cell out of the mailbox.
  fn runs_frame(&self, key: ActorKey) -> bool {
    let activity = match self.actors.get(&key) {
      | Some(entry) => Some(&entry.activity),
      | None => self.cut_off.iter().find(|(actor, _)| *actor == key).map(|(_, activity)| activity),
    };
    self.running.contains(&key) || activity.is_some_and(|activity| activity.runs_frame())
  }

  /// Returns the next timer, setting the floor of the deadlines to its
  /// deadline in the same section.
  fn next_timer_to_floor(&mut self) -> Option<(Duration, ExecutorTimer)> {
    let next = self.next_timer();
    self.timer_floor.set(next.as_ref().map(|&(deadline, _)| deadline));
    next
  }

  fn replace_user_guardian_failure_sender(&mut self, sender: &ActorRef) -> Option<ActorRef> {
    self.user_guardian_sender_generation.advance();
    self.user_guardian_last_sender.replace(sender.clone())
  }

  pub(super) fn entry(&self, target: &ActorRef) -> Option<&ActorEntry> {
    self.actors.get(&target.key()).map(|entry| &**entry)
  }

  pub(super) fn parent_entry(&self, parent: &ActorRef) -> Option<&ParentEntry> {
    match self.actors.get(&parent.key()) {
      | Some(entry) => entry.supervision.as_ref(),
      | None => self.ref_parents.iter().find(|entry| &entry.parent == parent),
    }
  }

  pub(super) fn parent_entry_mut(&mut self, parent: &ActorRef) -> Option<&mut ParentEntry> {
    match self.actors.get_mut(&parent.key()) {
      | Some(entry) => entry.supervision.as_mut(),
      | None => self.ref_parents.iter_mut().find(|entry| &entry.parent == parent),
    }
  }

  fn restart_history_mut(&mut self, parent: Option<&ActorRef>, child: &ActorRef) -> Option<&mut RestartHistory> {
    match parent {
      | Some(parent) => self.parent_entry_mut(parent)?.child_record_mut(child).map(|record| &mut record.history),
      | None => self.actors.get_mut(&child.key()).map(|entry| &mut entry.restart_history),
    }
  }

  pub(super) fn insert_parent_entry(&mut self, record: ParentEntry) {
    match self.actors.get_mut(&record.parent.key()) {
      | Some(entry) => entry.supervision = Some(record),
      | None => self.ref_parents.push(record),
    }
  }

  /// Takes out what is kept for `parent` as a parent without an entry in the
  /// actor table, for the caller to drop outside the lock.
  fn take_ref_parents(&mut self, parent: &ActorRef) -> Vec<ParentEntry> {
    self.ref_parents.extract_if(.., |entry| &entry.parent == parent).collect()
  }

  /// Takes out every watch that `watcher`, which has no cell, holds through
  /// `ActorSystem::watch` and through `FunctionRef.watch`, for the caller to
  /// release.
  pub(super) fn take_non_cell_watches(&mut self, watcher: &ActorRef) -> (Vec<NonCellWatch>, Vec<(ActorRef, ActorRef)>) {
    let ordinary = self.non_cell_watching.extract_if(.., |entry| &entry.watcher == watcher).collect();
    let functions = self.function_watching.extract_if(.., |(held, _)| held == watcher).collect();
    (ordinary, functions)
  }

  /// Takes out who watches `target`, which has no cell, for the caller to tell.
  pub(super) fn take_non_cell_watchers(&mut self, target: &ActorRef) -> Vec<(ActorRef, ActorRef)> {
    self.non_cell_watched_by.extract_if(.., |(held, _)| SharedTables::same_watch_target(held, target)).collect()
  }
}

/// Thread-safe shared tables of one actor system, lent by shared reference to
/// [`ActorContext`] and [`MailboxCell`] so an actor run does not hold `&mut Executor`.
pub(crate) struct SharedTables {
  pub(super) id: ExecutorId,
  /// The system's uid, drawn at startup (Pekko's `provider.systemUid`).
  system_uid: SystemUid,
  pub(super) boundary: Arc<dyn ShardBoundary>,
  pub(super) manual: Arc<ManualExecutor<ActorCell>>,
  pub(super) tree: Arc<ActorTree>,
  pub(super) arrivals: Option<Arc<ArrivalNotice>>,
  pub(super) root: ActorPath,
  pub(super) event_sink: Arc<LockCell<Option<Arc<dyn EventSink>>>>,
  pub(super) control_messages: Arc<LockCell<BTreeSet<TypeId>>>,
  pub(super) dead_letters: Arc<ActorRef>,
  pub(super) dead_letters_shared: Arc<DeadLettersShared>,
  /// Where every mailbox of the system sends an envelope it turns away.
  pub(super) refused_route: Arc<dyn Fn(Envelope) + Send + Sync>,
  /// Where every mailbox of the system sends a system message it turns away.
  pub(super) refused_system_route: SystemRoute,
  pub(super) scheduler: Arc<LightArrayRevolverScheduler>,
  pub(super) custom_scheduler: Option<Arc<dyn Scheduler>>,
  pub(super) default_task_executor: Arc<dyn TaskExecutor>,
  pub(super) dispatcher_task_executor: Arc<DispatcherTaskExecutor>,
  pub(super) dispatcher_execution_context: Arc<DispatcherExecutionContext>,
  pub(super) internal_task_executor: Arc<InternalTaskExecutor>,
  pub(super) not_influence_receive_timeout: Arc<NotInfluenceRegistry>,
  timer_floor: Arc<TimerFloor>,
  /// The installed monotonic clock and its generation, under a lock of its
  /// own so that reading the time takes no executor lock. It is replaced
  /// only inside the executor's lock, together with
  /// [`ExecutorState::clock_generation`].
  clock: LockCell<(Option<Arc<dyn Clock>>, ClockGeneration)>,
  /// The failure catcher the system started with. It never changes, so a
  /// message delivery reads it without a lock (#2299).
  pub(super) catcher: Option<Arc<dyn FailureCatcher>>,
  pub(super) routes_closed: Arc<AtomicBool>,
  /// Whether a settle can find anything to do, raised by the lifecycle in
  /// the sections of `inner` that ask for the end, so the end of a run
  /// settles without the lock while nothing is asked for.
  settle_attention: Arc<SettleAttention>,
  /// Whether `pending_unsubscriber_debug` holds an event, set in the same
  /// sections of `inner` that change it.
  unsubscriber_debug_waiting: AtomicBool,
  fatal: AtomicBool,
  fatal_error_settings: FatalErrorSettings,
  platform: SystemPlatform,
  coordinated_shutdown_settings: Option<CoordinatedShutdownSettings>,
  jvm_shutdown_hooks: bool,
  /// The `pekko.actor.debug` settings.
  pub(super) debug: DebugSettings,
  failure_descriptions: FailureDescriptions,
  #[cfg(target_has_atomic = "64")]
  next_delivery: AtomicU64,
  #[cfg(not(target_has_atomic = "64"))]
  next_delivery: IdAllocator,
  /// The `Terminated` notices already queued for a local watcher, counted so
  /// the system termination can deliver them before the next branch stops.
  queued_notices: AtomicUsize,
  /// The parent of `/`, which decides whether the termination completes.
  pub(super) bubble_walker: BubbleWalker,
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
  /// Execution context ID currently between `boundary.poll()` and
  /// `manual.queue_envelope()`, serialized so concurrent `run_one` drivers
  /// preserve FIFO boundary delivery order without holding `inner`. A stage of
  /// the end holds it while it looks for work, so that no envelope is between
  /// the two then.
  boundary_poll_owner: AtomicUsize,
  termination: TerminationFuture,
  pub(super) reservations: Arc<ReservationTracker>,
  /// Makes the locks of the system's mailboxes and queues, as the setup's
  /// `DispatcherPrerequisites` names them.
  pub(super) locks: Arc<dyn LockFactory>,
  initialized: AtomicBool,
  /// Whether somebody has told the system to end (`terminating`,
  /// `ActorSystem.scala:1118`). It is set before the coordinated shutdown runs.
  told_to_end: AtomicBool,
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
    root: ActorPath,
    boundary: Arc<dyn ShardBoundary>,
    parts: SystemParts,
    failure_catcher: Option<Arc<dyn FailureCatcher>>,
    fatal_error_settings: FatalErrorSettings,
    setup: &ActorSystemSetup,
    guardian: Option<Props>,
    self_handle: Weak<Executor>,
    extensions: Option<Weak<dyn ExtensionRegistry>>,
  ) -> Self {
    let user_guardian_provided = guardian.is_some();
    let SystemParts { platform, locks, scheduler: system_scheduler, .. } = parts;
    let SystemScheduler { wheel: scheduler, custom: custom_scheduler, tick_duration_warning } = system_scheduler;
    let dead_letters_shared = Arc::new(DeadLettersShared::new());
    dead_letters_shared
      .set_dead_letter_trampoline(Arc::from(Box::new(SharedTrampoline::new()) as Box<dyn DeadLetterTrampoline>));
    let owner: Arc<spin::Once<Weak<SharedTables>>> = Arc::new(spin::Once::new());
    let dead_letters = Arc::new(SharedTables::create_dead_letters(&root, dead_letters_shared.clone(), owner.clone()));
    // The guardians are handles without cells: Pekko's guardians are
    // real actors, but this port keeps no actor behind them, so a
    // message addressed to a guardian path is reported as unhandled
    // (see `deliver` and `deliver_selection`). The top-level names
    // register in the shared `ActorTree`, apart from the parent registry,
    // whose entries belong to actors that can stop.
    let guardian_route: SystemRoute = {
      let slot = Arc::clone(&owner);
      Arc::from(Box::new(move |message, recipient| {
        if let Some(shared) = slot.get().and_then(Weak::upgrade) {
          shared.route_non_cell_system_message(&recipient, message);
        } else {
          fallback_closed_system_message(message);
        }
      }) as Box<dyn Fn(SystemMessage, ActorRef) + Send + Sync>)
    };
    // The guardians post to the boundary the system was created with, so
    // their sends pass the system's gate: once the system has terminated,
    // a send is dropped whatever the boundary's own `close` did.
    let routes_closed = Arc::new(AtomicBool::new(false));
    let settle_attention = Arc::new(SettleAttention::new());
    let termination = TerminationFuture::new();
    let gate = BoundaryGate::new(Arc::clone(&routes_closed)).with_owner(Arc::clone(&owner));
    let gate = gate.with_attention(Arc::clone(&settle_attention));
    let gate = gate.with_dead_letters(Arc::downgrade(&dead_letters));
    #[cfg(feature = "blocking-api")]
    let gate = gate.with_wait_drivers(Arc::clone(termination.wait_drivers()));
    let root_guardian = next_actor_ref(root.clone(), boundary.clone())
      .with_kind(ActorRefKind::RootGuardian)
      .with_boundary_gate(gate.clone())
      .with_system_route(Arc::clone(&guardian_route));
    let user_guardian = next_actor_ref(root.with_child("user"), boundary.clone())
      .with_kind(ActorRefKind::Child)
      .with_boundary_gate(gate.clone())
      .with_system_route(Arc::clone(&guardian_route));
    let system_guardian = next_actor_ref(root.with_child("system"), boundary.clone())
      .with_kind(ActorRefKind::Child)
      .with_boundary_gate(gate)
      .with_system_route(guardian_route);
    let signal = boundary.wake_signal();
    let key = Arc::as_ptr(&boundary) as *const () as usize;
    let manual = ManualExecutor::new(key, signal.clone(), &*locks);
    let manual = if user_guardian_provided { manual } else { manual.with_user_guardian(user_guardian.key()) };
    let manual = manual.with_owner(Arc::clone(&owner));
    let manual = manual.with_dead_letters(Arc::downgrade(&dead_letters));
    let manual = manual.with_attention(Arc::clone(&settle_attention));
    let reservations = Arc::new(ReservationTracker::new(&*locks, Arc::clone(&settle_attention)));
    let manual = manual.with_reservations(Arc::clone(&reservations));
    #[cfg(feature = "blocking-api")]
    let manual = manual.with_wait_drivers(Arc::clone(termination.wait_drivers()));
    let manual = Arc::new(manual);
    let arrivals = signal.map(|signal| Arc::new(ArrivalNotice::new(signal)));
    let function_refs = vec![dead_letters.as_ref().clone()];
    let event_sink = Arc::new(LockCell::new(locks.new_lock(), "SharedTables::event_sink", None));
    let default_pool_name = format!("{}-{DEFAULT_DISPATCHER_ID}", root.root().address().system());
    let dispatcher_scheduler = custom_scheduler
      .as_ref()
      .map(|custom| WeakScheduler::custom(Arc::downgrade(custom)))
      .unwrap_or_else(|| WeakScheduler::wheel(Arc::downgrade(&scheduler)));
    let dispatcher_execution_context = Arc::new(DispatcherExecutionContext::new(
      default_pool_name,
      Arc::downgrade(&manual),
      Arc::clone(&event_sink),
      boundary.default_dispatcher_executor_factory(),
      dispatcher_scheduler,
    ));
    let dispatcher_task_executor =
      Arc::new(DispatcherTaskExecutor::new(Arc::clone(&dispatcher_execution_context), Arc::clone(&event_sink)));
    let default_task_executor: Arc<dyn TaskExecutor> =
      Arc::from(Box::new(Arc::clone(&dispatcher_task_executor)) as Box<dyn TaskExecutor>);
    let internal_task_executor = InternalTaskExecutor::new(
      self_handle.clone(),
      Arc::clone(&boundary),
      Arc::downgrade(&manual),
      Arc::downgrade(&dispatcher_task_executor),
      Arc::clone(&reservations),
      &*locks,
    );
    let timer_floor = Arc::new(TimerFloor::new());
    // Pekko creates `/system` with its strategy (`ActorRefProvider.scala:539`,
    // `:598`), so no child that starts below it decides that (#2606).
    let system_parent = ParentEntry::new(system_guardian.clone(), SupervisorStrategy::default_strategy());
    let state = ExecutorState {
      actors: BTreeMap::new(),
      ref_parents: vec![system_parent],
      active_runs: 0,
      run_frames: Vec::new(),
      runs_gathered: false,
      non_cell_watching: Vec::new(),
      non_cell_watched_by: Vec::new(),
      function_refs,
      event_stream: None,
      running: Vec::new(),
      cut_off: Vec::new(),
      termination_callbacks: Vec::new(),
      termination_callback_queue: VecDeque::new(),
      driving_termination_callbacks: false,
      deferred_completion_contexts: BTreeMap::new(),
      fatal_cleanup_in_progress: false,
      system_termination_callbacks: SystemTerminationCallbacks::new(),
      pending_stop_callbacks: Vec::new(),
      drained_system_callbacks: Vec::new(),
      dead_letter_listener: None,
      hook_child_creation_refused: BTreeSet::new(),
      clock_generation: ClockGeneration::initial(),
      dispatch_settings: DispatchSettings::default(),
      deployer: Deployer::default(),
      scheduler_tick_duration: scheduler.tick_duration(),
      tick_duration_warning,
      function_parents: Vec::new(),
      function_watching: Vec::new(),
      lifecycle: SystemLifecycle::new(Arc::clone(&settle_attention)),
      guardian_strategy: SupervisorStrategy::default_strategy(),
      system_guardian_failure_claimed: false,
      user_guardian_pending_watches: BTreeMap::new(),
      user_guardian_watch_serial: 0,
      user_guardian_watch_commands: VecDeque::new(),
      draining_user_guardian_watch_commands: false,
      user_guardian_last_sender: None,
      user_guardian_sender_generation: UserGuardianSenderGeneration::initial(),
      pending_unsubscriber_debug: VecDeque::new(),
      debug_lanes: Vec::new(),
      unsubscriber_deaths: Vec::new(),
      termination_hooks: Vec::new(),
      entryless_child_names: BTreeMap::new(),
      dispatchers: Dispatchers::with_defaults(),
      dispatcher_instances: BTreeMap::new(),
      pinned_factories: BTreeMap::new(),
      default_executor_factory: None,
      self_shared: Weak::new(),
      receive_timeouts: BTreeMap::new(),
      receive_timeout_index: BTreeMap::new(),
      receive_timeout_indexed: BTreeMap::new(),
      receive_timeout_booking: ReceiveTimeoutBooking::default(),
      receive_timeout_tasks: BTreeMap::new(),
      scatter_gather_timeouts: BTreeMap::new(),
      scatter_gather_timeout_deadlines: BTreeMap::new(),
      scheduled_router_deadlines: BTreeMap::new(),
      timer_floor: Arc::clone(&timer_floor),
      discarded_scatter_gather_timeouts: BTreeSet::new(),
      #[cfg(feature = "blocking-api")]
      system_bound_deadlines: Vec::new(),
      #[cfg(feature = "blocking-api")]
      system_bound_prune_at: SYSTEM_BOUND_PRUNE_MIN,
      timer_seq: 0,
      #[cfg(feature = "test-support")]
      sync_frame_seq: 0,
      #[cfg(feature = "test-support")]
      sync_frames: Vec::new(),
      #[cfg(feature = "test-support")]
      ids_drawn_ahead: Vec::new(),
    };
    let tree = Arc::new(ActorTree::new(&*locks));
    tree.insert_cell(root_guardian.clone());
    if !user_guardian_provided {
      tree.insert_cell(user_guardian.clone());
    }
    tree.insert_cell(system_guardian.clone());
    tree.insert_function_ref(dead_letters.as_ref().clone());
    let runner = self_handle.clone();
    manual
      .install_calling_thread(CallingThreadRunner::new(move |run| SharedTables::run_on_calling_thread(&runner, run)));
    let waits = setup.get::<DispatcherPrerequisites>().is_some();
    let coordinated_shutdown_settings = setup.get::<CoordinatedShutdownSettings>().cloned();
    let jvm_shutdown_hooks = setup.get::<ShutdownHooksSettings>().copied().unwrap_or_default().jvm_shutdown_hooks();
    let shared = Arc::new_cyclic(|weak_shared| {
      owner.call_once(|| weak_shared.clone());
      let log_owner = weak_shared.clone();
      scheduler.set_timer_task_log(Arc::from(Box::new(move |event| {
        if let Some(shared) = log_owner.upgrade() {
          shared.publish_scheduler_event(event);
        }
      }) as Box<dyn Fn(SchedulerLogEvent) + Send + Sync>));
      let mut state = state;
      state.self_shared = weak_shared.clone();
      let bubble_walker = BubbleWalker::new(&root, weak_shared.clone(), &*locks);
      let mut shared = SharedTables {
        id: ExecutorId::next(),
        system_uid: SystemUid::draw(),
        boundary,
        manual,
        tree,
        arrivals,
        boundary_poll_owner: AtomicUsize::new(0),
        root,
        event_sink,
        control_messages: Arc::new(LockCell::new(locks.new_lock(), "SharedTables::control_messages", BTreeSet::new())),
        refused_route: SharedTables::dead_letter_route(Arc::clone(&dead_letters_shared), dead_letters.as_ref().clone()),
        refused_system_route: SharedTables::closed_mailbox_route(weak_shared.clone()),
        dead_letters,
        dead_letters_shared,
        scheduler,
        custom_scheduler,
        default_task_executor,
        dispatcher_task_executor,
        dispatcher_execution_context,
        internal_task_executor,
        not_influence_receive_timeout: Arc::new(NotInfluenceRegistry::new()),
        timer_floor,
        clock: LockCell::new(SpinLockFactory.new_lock(), "SharedTables::clock", (None, ClockGeneration::initial())),
        catcher: failure_catcher,
        routes_closed,
        settle_attention,
        unsubscriber_debug_waiting: AtomicBool::new(false),
        fatal: AtomicBool::new(false),
        fatal_error_settings,
        platform,
        coordinated_shutdown_settings,
        jvm_shutdown_hooks,
        debug: setup.get::<DebugSettings>().copied().unwrap_or_else(DebugSettings::defaults),
        failure_descriptions: setup.get::<FailureDescriptions>().cloned().unwrap_or_default(),
        #[cfg(target_has_atomic = "64")]
        next_delivery: AtomicU64::new(0),
        #[cfg(not(target_has_atomic = "64"))]
        next_delivery: IdAllocator::new(0),
        queued_notices: AtomicUsize::new(0),
        root_guardian_parent: bubble_walker.reference(),
        bubble_walker,
        root_guardian,
        user_guardian,
        system_guardian,
        self_handle,
        extensions,
        termination,
        reservations,
        inner: LockCell::new(locks.new_lock(), "SharedTables::inner", state),
        initialized: AtomicBool::new(false),
        told_to_end: AtomicBool::new(false),
        locks,
      };
      if let Some(settings) = setup.get::<DispatchSettings>() {
        shared.set_dispatch_settings(settings.clone());
      }
      if let Some(guardian_strategy) = setup.get::<GuardianSupervisorStrategy>() {
        shared.set_guardian_strategy(guardian_strategy.create());
      }
      if let Some(deployer) = setup.get::<Deployer>() {
        shared.set_deployer(deployer.clone());
      }
      shared.apply_dispatch_setup(setup, waits);
      if let Some(guardian) = guardian {
        shared.install_user_guardian(guardian);
      }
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

  /// Returns whether the default dispatcher runs on a thread pool rather than
  /// the caller-driven manual list.
  #[cfg(feature = "blocking-api")]
  pub(crate) fn has_default_pool(&self) -> bool {
    self.shared.dispatcher_execution_context.has_default_pool()
  }

  /// Notes that the system has been told to end, as `terminate()` does first
  /// (`ActorSystem.scala:1121`).
  pub(crate) fn mark_told_to_end(&self) {
    self.shared.told_to_end.store(true, Ordering::Release);
  }

  /// Returns whether the system has been told to end.
  pub(crate) fn is_told_to_end(&self) -> bool {
    self.shared.told_to_end.load(Ordering::Acquire)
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

  pub(crate) fn run_by_actor_system_terminate(&self) -> bool {
    self.coordinated_shutdown_settings.as_ref().is_none_or(CoordinatedShutdownSettings::run_by_actor_system_terminate)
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

  /// Returns whether `/user` is a guardian the system was given, a cell of its
  /// own, rather than the built-in guardian without a cell.
  pub(crate) fn has_provided_user_guardian(&self) -> bool {
    self.user_guardian().mailbox_endpoint().is_some()
  }

  /// Returns a cloned weak handle to `SharedTables` from its weak self slot.
  pub(super) fn self_shared(&self) -> Weak<SharedTables> {
    self.inner.with(|s| s.self_shared.clone())
  }

  /// Returns whether `target` currently has an entry in the actor table.
  fn has_entry(&self, target: &ActorRef) -> bool {
    self.inner.with(|s| s.actors.contains_key(&target.key()))
  }

  /// Returns the mailbox of `target`, while the actor has not stopped.
  pub(super) fn mailbox_of(&self, target: &ActorRef) -> Option<Arc<Mailbox<ActorCell>>> {
    self.inner.with(|s| s.mailbox_of(target))
  }

  /// Returns every child in the table of `parent`, by name, from its
  /// creation until `parent` has handled its `ChildTerminated` (Pekko's
  /// `children`, which walks a `TreeMap` keyed by name).
  pub(crate) fn children_of(&self, parent: &ActorRef) -> Vec<ActorRef> {
    self.tree.children_of(&parent.path())
  }

  /// Returns whether `child` is in the table of `parent`, by the identifier
  /// and the generation of its handle (Pekko's `getChildByRef`).
  fn is_child_in_table(&self, parent: &ActorRef, child: &ActorRef) -> bool {
    self.inner.with(|s| s.parent_entry(parent).is_some_and(|entry| entry.holds(child)))
  }

  /// Returns whether `parent` is stopping: it has handled its `Terminate`
  /// (Pekko's `isTerminating`). It refuses every new child.
  pub(super) fn is_terminating(&self, parent: &ActorRef) -> bool {
    self.inner.with(|s| s.parent_entry(parent).is_some_and(ParentEntry::is_terminating))
  }

  /// Returns whether `target` waits for its children, for any reason.
  fn is_waiting(&self, target: &ActorRef) -> bool {
    self.inner.with(|s| s.parent_entry(target).is_some_and(ParentEntry::is_waiting))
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
    if let SystemMessage::Supervise { child } = &message {
      self.abort_unstarted_child(child.key());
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
      | (_, SystemMessage::DeathWatchNotification { actor, existence_confirmed, address_terminated }) => {
        // A notice for a watcher that has already stopped is published as
        // the `Terminated` itself, which the dead letter rules suppress: the
        // internal system message never surfaces as a dead letter's payload.
        let notice = Terminated::new(actor, existence_confirmed, address_terminated);
        self.route_undeliverable(Message::new(notice), recipient.clone(), recipient);
      },
      | (_, other) => {
        let dead_letters = self.dead_letters.as_ref().clone();
        self.dead_letters_shared.route_system_undeliverable(other, recipient, &dead_letters);
      },
    }
  }

  /// Routes a system message that had been enqueued in a local mailbox before
  /// the mailbox closed, releasing its pending DeathWatch count if it was a
  /// `DeathWatchNotification`.
  fn route_drained_system_message(&self, message: SystemMessage, recipient: ActorRef) {
    if matches!(&message, SystemMessage::DeathWatchNotification { .. }) {
      self.manual.dec_pending_dwms();
    }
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
    enum AddOutcome {
      Done,
      AnswerTerminated,
      WarnExternal,
      ErrorIllegal,
    }
    let outcome = self.inner.with(|s| {
      let live_function = s.function_refs.contains(target);
      let untold_guardian = (self.builtin_user_guardian() == Some(target) && !s.lifecycle.is_told(Guardian::User))
        || (target == &self.system_guardian && !s.lifecycle.is_told(Guardian::System))
        || (target == &self.root_guardian && !s.lifecycle.is_told(Guardian::Root));
      if live_function && target.is_function_ref() {
        let watchee_self = &watchee == target;
        let watcher_self = &watcher == target;
        if watchee_self && !watcher_self {
          if !s
            .non_cell_watched_by
            .iter()
            .any(|(held, held_watcher)| Self::same_watch_target(held, &watchee) && held_watcher == &watcher)
          {
            s.non_cell_watched_by.push((watchee.clone(), watcher.clone()));
          }
          AddOutcome::Done
        } else if !watchee_self && watcher_self {
          AddOutcome::WarnExternal
        } else {
          AddOutcome::ErrorIllegal
        }
      } else if live_function || untold_guardian {
        if watchee != watcher
          && !s
            .non_cell_watched_by
            .iter()
            .any(|(held, held_watcher)| Self::same_watch_target(held, &watchee) && held_watcher == &watcher)
        {
          s.non_cell_watched_by.push((watchee.clone(), watcher.clone()));
        }
        AddOutcome::Done
      } else if watcher != *self.dead_letters {
        AddOutcome::AnswerTerminated
      } else {
        AddOutcome::Done
      }
    });
    match outcome {
      | AddOutcome::Done => {},
      | AddOutcome::WarnExternal => {
        let message = format!("externally triggered watch from {watcher} to {watchee} is illegal on FunctionRef");
        self.publish_warning(target, &message);
      },
      | AddOutcome::ErrorIllegal => {
        let message = format!("BUG: illegal Watch({watchee},{watcher}) for {target}");
        self.publish_error(target, &message);
      },
      | AddOutcome::AnswerTerminated => {
        let existence_confirmed = target.is_function_ref();
        let actor = if target.is_function_ref() { target.clone() } else { watchee };
        self.send_system_message(
          &watcher,
          SystemMessage::DeathWatchNotification { actor, existence_confirmed, address_terminated: false },
        );
      },
    }
  }

  /// Handles an `Unwatch` for a target without a local mailbox: only a live
  /// function reference or an untold guardian holds a table to change, and
  /// every other target ignores the message (`ActorRef.scala:1001-1026`).
  fn non_cell_rem_watcher(&self, target: &ActorRef, watchee: ActorRef, watcher: ActorRef) {
    enum RemOutcome {
      Done,
      WarnExternal,
      ErrorIllegal,
    }
    let (removed, outcome): (Vec<(ActorRef, ActorRef)>, RemOutcome) = self.inner.with(|s| {
      let live_function = s.function_refs.contains(target);
      let untold_guardian = (self.builtin_user_guardian() == Some(target) && !s.lifecycle.is_told(Guardian::User))
        || (target == &self.system_guardian && !s.lifecycle.is_told(Guardian::System))
        || (target == &self.root_guardian && !s.lifecycle.is_told(Guardian::Root));
      if live_function && target.is_function_ref() {
        let watchee_self = &watchee == target;
        let watcher_self = &watcher == target;
        if watchee_self && !watcher_self {
          let mut kept = Vec::with_capacity(s.non_cell_watched_by.len());
          let mut dropped = Vec::new();
          for pair in mem::take(&mut s.non_cell_watched_by) {
            if Self::same_watch_target(&pair.0, &watchee) && pair.1 == watcher {
              dropped.push(pair);
            } else {
              kept.push(pair);
            }
          }
          s.non_cell_watched_by = kept;
          (dropped, RemOutcome::Done)
        } else if !watchee_self && watcher_self {
          (Vec::new(), RemOutcome::WarnExternal)
        } else {
          (Vec::new(), RemOutcome::ErrorIllegal)
        }
      } else if live_function || untold_guardian {
        let mut kept = Vec::with_capacity(s.non_cell_watched_by.len());
        let mut dropped = Vec::new();
        for pair in mem::take(&mut s.non_cell_watched_by) {
          if Self::same_watch_target(&pair.0, &watchee) && pair.1 == watcher {
            dropped.push(pair);
          } else {
            kept.push(pair);
          }
        }
        s.non_cell_watched_by = kept;
        (dropped, RemOutcome::Done)
      } else {
        (Vec::new(), RemOutcome::Done)
      }
    });
    drop(removed);
    match outcome {
      | RemOutcome::Done => {},
      | RemOutcome::WarnExternal => {
        let message = format!("externally triggered unwatch from {watcher} to {watchee} is illegal on FunctionRef");
        self.publish_warning(target, &message);
      },
      | RemOutcome::ErrorIllegal => {
        let message = format!("BUG: illegal Unwatch({watchee},{watcher}) for {target}");
        self.publish_error(target, &message);
      },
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
    if self.is_user_guardian(target) {
      let notice = Terminated::new(actor.clone(), existence_confirmed, address_terminated);
      if let Some(delivery) = self.prepare_user_guardian_watch_delivery(notice) {
        self.post_user_guardian_watch_delivery(delivery);
      }
      return;
    }
    let (is_live_function, through_function_table, registration) = self.inner.with(|s| {
      let is_live_function = s.function_refs.contains(target);
      let through_function_table =
        s.function_watching.iter().any(|(held, watched)| held == target && Self::same_watch_target(watched, actor));
      let position = s
        .non_cell_watching
        .iter()
        .position(|entry| &entry.watcher == target && Self::same_watch_target(&entry.watchee, actor));
      let registration = position.map(|index| s.non_cell_watching.remove(index));
      (is_live_function, through_function_table, registration)
    });
    let (existence_confirmed, address_terminated) = if registration.is_some() && !through_function_table {
      // `ActorSystem::watch` alone set the watch, so `target` stands in for an actor.
      (existence_confirmed, address_terminated)
    } else if through_function_table || is_live_function || target.is_function_ref() {
      // Pekko's `FunctionRef` hands every notice on with these flags, also one
      // that it no longer waits for, and goes on watching (`ActorRef.scala:879-880`).
      (true, false)
    } else {
      return;
    };
    let message = Message::new(Terminated::new(actor.clone(), existence_confirmed, address_terminated));
    self.send_terminated_to_non_cell(target, message, actor.clone());
  }

  /// Identifies the built-in /user handle by its identity and delivery
  /// endpoint. A provided guardian is an ordinary cell, so no handle is the
  /// built-in guardian then.
  pub(crate) fn is_user_guardian(&self, actor: &ActorRef) -> bool {
    !self.has_provided_user_guardian() && Self::same_watch_target(actor, self.user_guardian())
  }

  /// Holds the watch beyond this invocation of the guardian's hook.
  ///
  /// # Errors
  ///
  /// Returns what Pekko's `checkWatchingSame` throws when the guardian
  /// already watches `target` with a different notice. The comparison runs
  /// the message type's own `PartialEq`, so it runs after the lock is
  /// released; the decision is then taken only if the registration it read
  /// is still the one in the table, and otherwise the registration is read
  /// again.
  pub(crate) fn watch_as_user_guardian(
    &self,
    target: &ActorRef,
    mut notice: Option<WatchNotice>,
  ) -> Result<(), IllegalStateException> {
    if self.is_user_guardian(target) {
      return Ok(());
    }
    loop {
      let Some(previous) = self.register_as_user_guardian(target, &mut notice) else {
        break;
      };
      let same = WatchNotice::check_watching_same(self.user_guardian(), target, previous.as_ref(), notice.as_ref());
      if self.user_guardian_registration_is(target, previous.as_ref()) {
        same?;
        break;
      }
    }
    self.drain_user_guardian_watch_commands();
    Ok(())
  }

  /// Registers the guardian's watch of `target` with `notice`, or returns
  /// the notice of the registration it already has.
  fn register_as_user_guardian(&self, target: &ActorRef, notice: &mut Option<WatchNotice>) -> Option<Option<Message>> {
    self.inner.with(|s| {
      if s.lifecycle.is_down(Guardian::User) {
        return None;
      }
      if let Some(previous) = self.user_guardian_registration(s, target) {
        return Some(previous.message.clone());
      }
      let watcher = self.user_guardian().clone();
      s.non_cell_watching.push(NonCellWatch {
        watcher: watcher.clone(),
        watchee: target.clone(),
        message: notice.take().map(WatchNotice::into_message),
      });
      s.user_guardian_watch_commands
        .push_back((target.clone(), SystemMessage::Watch { watchee: target.clone(), watcher }));
      None
    })
  }

  /// Returns whether the guardian still watches `target` with the very
  /// notice `expected`.
  fn user_guardian_registration_is(&self, target: &ActorRef, expected: Option<&Message>) -> bool {
    self.inner.with(|s| {
      self.user_guardian_registration(s, target).is_some_and(|entry| match (entry.message.as_ref(), expected) {
        | (None, None) => true,
        | (Some(registered), Some(expected)) => registered.is_same_instance(expected),
        | _ => false,
      })
    })
  }

  /// Returns whether the built-in user guardian watches `target`.
  pub(crate) fn user_guardian_is_watching(&self, target: &ActorRef) -> bool {
    self.inner.with(|s| self.user_guardian_registration(s, target).is_some())
  }

  fn user_guardian_registration<'a>(&self, s: &'a ExecutorState, target: &ActorRef) -> Option<&'a NonCellWatch> {
    s.non_cell_watching
      .iter()
      .find(|entry| self.is_user_guardian(&entry.watcher) && Self::same_watch_target(&entry.watchee, target))
  }

  pub(crate) fn unwatch_as_user_guardian(&self, target: &ActorRef) {
    let detached = self.inner.with(|s| {
      let pending = s.user_guardian_pending_watches.remove(&target.watch_key());
      let position = s
        .non_cell_watching
        .iter()
        .position(|entry| self.is_user_guardian(&entry.watcher) && Self::same_watch_target(&entry.watchee, target));
      let registration = position.map(|index| s.non_cell_watching.remove(index));
      if registration.is_some() {
        self.queue_user_guardian_unwatch(s, target);
      }
      (pending, registration)
    });
    drop(detached);
    self.drain_user_guardian_watch_commands();
  }

  fn queue_user_guardian_unwatch(&self, state: &mut ExecutorState, watchee: &ActorRef) {
    state.user_guardian_watch_commands.push_back((
      watchee.clone(),
      SystemMessage::Unwatch { watchee: watchee.clone(), watcher: self.user_guardian().clone() },
    ));
  }

  /// Serializes the target-side sends even when a removed custom value or an
  /// immediate DWN reenters the guardian's DeathWatch path.
  fn drain_user_guardian_watch_commands(&self) {
    let already_draining = self.inner.with(|s| mem::replace(&mut s.draining_user_guardian_watch_commands, true));
    if already_draining {
      return;
    }
    while let Some((target, message)) = self.inner.with(|s| {
      let next = s.user_guardian_watch_commands.pop_front();
      if next.is_none() {
        s.draining_user_guardian_watch_commands = false;
      }
      next
    }) {
      self.send_system_message(&target, message);
    }
  }

  fn prepare_user_guardian_watch_delivery(&self, notice: Terminated) -> Option<UserGuardianWatchDelivery> {
    let target = notice.target();
    let key = target.watch_key();
    let (serial, detached) = self.inner.with(|s| {
      if s.lifecycle.is_down(Guardian::User) {
        return (None, None);
      }
      let position = s
        .non_cell_watching
        .iter()
        .position(|entry| self.is_user_guardian(&entry.watcher) && Self::same_watch_target(&entry.watchee, target));
      let Some(mut registration) = position.map(|index| s.non_cell_watching.remove(index)) else {
        return (None, None);
      };
      let entry = s.user_guardian_pending_watches.entry(key);
      let Entry::Vacant(entry) = entry else {
        return (None, Some(registration));
      };
      s.user_guardian_watch_serial += 1;
      let serial = s.user_guardian_watch_serial;
      entry.insert((serial, registration.message.take()));
      (Some(serial), Some(registration))
    });
    drop(detached);
    serial.map(|serial| UserGuardianWatchDelivery { notice, serial })
  }

  fn post_user_guardian_watch_delivery(&self, delivery: UserGuardianWatchDelivery) {
    let sender = delivery.notice.target().clone();
    self.user_guardian().send_message(Message::new(delivery), sender);
  }

  fn receive_user_guardian_watch_delivery(&self, delivery: &UserGuardianWatchDelivery, sender: ActorRef) -> bool {
    let key = delivery.notice.target().watch_key();
    let pending = self.inner.with(|s| {
      let serial_matches =
        s.user_guardian_pending_watches.get(&key).is_some_and(|(serial, _)| *serial == delivery.serial);
      if serial_matches {
        s.user_guardian_pending_watches.remove(&key)
      } else {
        None
      }
    });
    match pending {
      | Some((_, Some(custom))) => self.publish_unhandled(custom, sender, self.user_guardian().clone()),
      | Some((_, None)) => self.guardian_stopped(self.user_guardian()),
      | None => return false,
    }
    true
  }

  /// Closes the outgoing watches without removing any watcher of /user.
  fn close_user_guardian_watch(&self) {
    let detached = self.inner.with(|s| {
      s.lifecycle.mark_down(Guardian::User);
      let watches: Vec<_> = s.non_cell_watching.extract_if(.., |entry| self.is_user_guardian(&entry.watcher)).collect();
      for watch in &watches {
        self.queue_user_guardian_unwatch(s, &watch.watchee);
      }
      (watches, mem::take(&mut s.user_guardian_pending_watches))
    });
    drop(detached);
    self.drain_user_guardian_watch_commands();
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
  /// this executor, or it posts to this system's boundary.
  fn is_local(&self, target: &ActorRef) -> bool {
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
    self.inner.with(|s| s.termination_callbacks.push(wrapped));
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
  ) -> Result<(), (RejectedExecutionException, SystemTerminationCallback)>
  where
    F: FnOnce() + Send + 'static,
  {
    self.inner.with(|s| s.system_termination_callbacks.register(Box::new(callback)))
  }

  /// Returns the parent of `actor`, when one is registered in the tree.
  pub(crate) fn parent_of(&self, actor: &ActorRef) -> Option<ActorRef> {
    self.tree.parent_of(actor)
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
            let ctd_guard = CtdLockGuard { mailbox: &mailbox, context };
            let slot = Cell::new(pending_run.take());
            let publication = Executor::lend(&executor, |executor| {
              if let Some(run) = slot.take() {
                executor.drain_calling_thread(run);
              }
              executor.take_unsubscriber_debug()
            });
            drop(ctd_guard);
            if let Some(publication) = publication {
              publication.publish(Some(&executor));
            }
            return None;
          }
          hint::spin_loop();
        },
        | CallingThreadLockDecision::WaitAndRetry => {
          hint::spin_loop();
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
      let fatal = FatalOnUnwind::delivery(self);
      let Some(in_run) = InRunGuard::try_enter(self) else {
        drop(run);
        fatal.disarm();
        return;
      };
      let mut env = self;
      let report = run.run(&mut env, None);
      if let MailboxOutcome::Again(again) = report.outcome {
        next = Some(again);
      }
      self.finish_run();
      let run_ready = in_run.finish();
      self.settle_after_run();
      if run_ready && !self.is_terminated() {
        self.manual.notify();
      }
      fatal.disarm();
    }
  }

  /// Returns the uid the system drew at startup.
  pub(crate) fn system_uid(&self) -> i64 {
    self.system_uid.value()
  }

  /// Returns a non-owning handle to the system this executor runs.
  pub(crate) fn weak_system(&self) -> WeakActorSystem {
    WeakActorSystem::new(
      self.root.root().name().to_string(),
      self.self_handle.clone(),
      Arc::downgrade(&self.boundary),
      self.dead_letters_weak(),
      self.scheduler_weak(),
      self.default_task_executor_weak(),
    )
    .with_custom_scheduler(self.custom_scheduler.as_ref().map(Arc::downgrade))
  }

  /// Routes an envelope that the terminated system turned away or still held
  /// through the dead letter rules on this thread, as a mailbox that has
  /// closed sends what it holds to dead letters. A selection resolves to an empty
  /// reference, and anything else is a dead letter addressed to its recipient
  /// (#2017). The notices the event stream posts to its
  /// unsubscriber are the system's own bookkeeping and end with it.
  pub(crate) fn route_to_dead_letters(&self, envelope: Envelope) {
    let (recipient, message, sender) = envelope.into_parts();
    if message.downcast_ref::<UnsubscriberNotice>().is_some() {
      return;
    }
    if let Some(selection) = message.downcast_ref::<ActorSelectionMessage>() {
      self.deliver_selection(selection.clone());
      return;
    }
    if let Some(recipient) = recipient {
      self.route_undeliverable(message, sender, recipient);
    }
  }

  /// Hands `envelope` to the default dispatcher's executor, whose thread
  /// delivers it, or returns it when that dispatcher has none and a caller
  /// drives the system.
  ///
  /// The sender's thread only puts the envelope in the list and hands over a
  /// ticket, as a send to a mailbox does. The list keeps the order of the
  /// sends and gives each envelope to one thread. A list that has closed for
  /// the end refuses the envelope, which then goes to dead letters, as what is
  /// sent to a guardian that has stopped does (`Mailbox.scala:355-373`).
  pub(crate) fn deliver_on_pool(&self, envelope: Envelope) -> Option<Envelope> {
    if !self.delivers_on_pool() {
      return Some(envelope);
    }
    if let Err(ManualTask::Envelope(refused)) = self.manual.submit_envelope(envelope) {
      self.route_to_dead_letters(refused);
    }
    None
  }

  /// Returns whether an executor runs the work of no mailbox.
  fn delivers_on_pool(&self) -> bool {
    self.manual.pool().is_some_and(|pool| pool.default_slot().is_some())
  }

  /// Creates a selection for `path` on this shard.
  ///
  /// The selection captures the gate of the system and the dead letters handle
  /// (which carries envelopes addressed to it), so it never borrows the
  /// executor when it sends.
  pub(crate) fn actor_selection(&self, path: ActorPath) -> ActorSelection {
    let anchor = self.resolve_selection_anchor(
      SelectionAnchor::for_address_match(path.root().address() == self.root.root().address()),
      &self.root_guardian,
    );
    self.anchored_selection(anchor, path.elements())
  }

  /// Starts the guardian the system was given as the cell of `/user`, as
  /// `LocalActorRefProvider.guardian` creates it from `guardianProps`
  /// (`ActorRefProvider.scala:565-591`): directly, without a deployment or a
  /// router, below the root guardian, whose strategy stops it on any failure
  /// (`ActorRefProvider.scala:525-529`). The system calls this once while its
  /// tables are built, before anything reaches `/user`. Nobody can run the
  /// guardian until these tables are complete, so
  /// [`start_user_guardian`](Self::start_user_guardian) starts it right after.
  fn install_user_guardian(&mut self, props: Props) {
    let props = Self::resolve_guardian_props(props);
    let path = self.root.with_child("user");
    // `LocalActorRefProvider.guardian` looks the guardian's mailbox up with
    // `mailboxes.lookup(props.mailbox)` (`ActorRefProvider.scala:578-585`),
    // which throws for a mailbox that is not configured, so the system is not
    // created. The guardian is built directly, never as a router, so nothing
    // else of an actor's creation is checked.
    let mailbox = props.mailbox();
    assert!(
      self.inner.with(|s| Self::has_mailbox_in(s, mailbox)),
      "Mailbox Type [{}] not configured",
      mailbox.unwrap_or_default()
    );
    let mailbox = match self.build_mailbox(self.plan_mailbox_of(&props), true, false) {
      | Ok(built) => built,
      | Err(payload) => execution_host::resume_panic(payload),
    };
    let guardian = ActorRef::for_mailbox(next_actor_id(), path, Arc::clone(&mailbox.1))
      .with_kind(ActorRefKind::Child)
      .with_parent(&self.root_guardian);
    self.user_guardian = guardian.clone();
    let root_strategy = SupervisorStrategy::default_strategy().with_decider(|_, _| Directive::Stop);
    let root = self.root_guardian.clone();
    self.install_system_actor(guardian, mailbox, root, root_strategy, SpawnOrigin::External, props);
  }

  /// Starts the guardian the system was given, as the last step of its creation
  /// in Pekko (`ref.start()`, `ActorRefProvider.scala:589`). From here on it
  /// handles what it is sent, so it can also be stopped if the rest of the start
  /// fails. Does nothing for the built-in guardian.
  ///
  /// It is a `LocalActorRef` (`ActorRefProvider.scala:565-591`), so it has started
  /// even when its dispatcher fails to register or to run it, and can be stopped.
  /// An executor of the pools runs the guardian at once. One that only callers
  /// run stays unstarted until [`offer_user_guardian`](Self::offer_user_guardian)
  /// so a message sent during startup cannot schedule the guardian inside the
  /// constructor's `run_until_idle()` drain.
  pub(crate) fn start_user_guardian(&self) {
    if let Some(mailbox) = self.provided_guardian_mailbox().filter(|mailbox| mailbox.pool_slot().is_some()) {
      Self::start_provided_guardian(&mailbox);
    }
  }

  /// Gives the guardian to the callers that drive the system, if no executor runs
  /// it. The caller that builds the system drives it too, for its loggers, and
  /// would not come back from a guardian that always has work. So the guardian
  /// gets its first turn when the system has been built (or when startup fails
  /// and stops it).
  pub(crate) fn offer_user_guardian(&self) {
    if let Some(mailbox) = self.provided_guardian_mailbox().filter(|mailbox| mailbox.pool_slot().is_none()) {
      Self::start_provided_guardian(&mailbox);
    }
  }

  fn start_provided_guardian(mailbox: &Arc<Mailbox<ActorCell>>) {
    if mailbox.point() {
      mailbox.observer.notify_registered();
      FailStartOnUnwind::guard(mailbox, Mailbox::attach);
    }
  }

  fn provided_guardian_mailbox(&self) -> Option<Arc<Mailbox<ActorCell>>> {
    self.has_provided_user_guardian().then(|| self.mailbox_of(self.user_guardian())).flatten()
  }
  /// Returns the failure catcher the system started with.
  pub(crate) fn failure_catcher(&self) -> Option<&dyn FailureCatcher> {
    self.catcher.as_deref()
  }

  /// Returns whether the system has a failure catcher.
  pub(super) fn has_failure_catcher(&self) -> bool {
    self.catcher.is_some()
  }

  /// Installs the monotonic clock that a time-windowed strategy reads.
  ///
  /// The clocks are read outside the executor's lock, because an installed
  /// clock is code from outside. Another switch may come in between, and then
  /// the time read does not belong to the installed clock any more. The switch
  /// changes nothing in that case and reads the clocks again (#2301).
  pub(crate) fn set_clock(&self, clock: Arc<dyn Clock>) {
    let retired = loop {
      let (previous, read_generation) = self.clock_sample();
      let previous_now = self.clock_now(previous.as_deref());
      let installed_now = clock.monotonic();
      let switched = self.inner.with(|s| {
        if s.clock_generation != read_generation {
          return None;
        }
        let old_scheduler_clock =
          self.scheduler.replace_clock(Arc::clone(&clock), previous_now.unwrap_or(Duration::ZERO), installed_now);
        s.clock_generation.advance();
        let installed = (Some(Arc::clone(&clock)), s.clock_generation);
        let (old_clock, _) = self.clock.with(|slot| mem::replace(slot, installed));
        if let Some(previous_now) = previous_now.filter(|_| self.custom_scheduler.is_none()) {
          s.rebase_receive_timeouts(previous_now, installed_now);
          s.rebase_scatter_gather_timeouts(previous_now, installed_now);
        }
        Some((old_clock, old_scheduler_clock))
      });
      if let Some(retired) = switched {
        break retired;
      }
    };
    drop(retired);
    self.scheduler.take_over_from_thread();
  }

  pub(super) fn require_restart_clock(&self, strategy: &SupervisorStrategy) {
    if let Some((limit, Some(_))) = strategy.restart_permission() {
      if !limit.forbids_restart() {
        assert!(self.now_opt().is_some(), "a finite restart window needs a monotonic clock");
      }
    }
  }

  /// Returns the monotonic time of the installed clock, or of the
  /// boundary when no clock is installed, or `None` when neither exists.
  pub(crate) fn now_opt(&self) -> Option<Duration> {
    self.now_with_generation().map(|(now, _)| now)
  }

  /// Returns the installed clock and its generation, taking no executor
  /// lock.
  pub(super) fn clock_sample(&self) -> (Option<Arc<dyn Clock>>, ClockGeneration) {
    self.clock.with(|slot| slot.clone())
  }

  /// Returns [`now_opt`](Self::now_opt) with the generation of the clock it
  /// was read from, taking no executor lock.
  pub(super) fn now_with_generation(&self) -> Option<(Duration, ClockGeneration)> {
    let (clock, generation) = self.clock_sample();
    self.clock_now(clock.as_deref()).map(|now| (now, generation))
  }

  pub(super) fn clock_now(&self, clock: Option<&dyn Clock>) -> Option<Duration> {
    clock.map(Clock::monotonic).or_else(|| self.boundary.monotonic_time())
  }

  /// Registers a payload type prioritized by control-aware mailboxes.
  pub(crate) fn register_control_message(&self, id: TypeId) {
    self.control_messages.with(|table| table.insert(id));
  }

  fn earliest_timer_deadline(&self) -> Option<Duration> {
    self.inner.with(|state| state.next_timer().map(|(deadline, _)| deadline))
  }

  /// Returns how long it is until the first timer is due.
  ///
  /// This sets the floor of the deadlines to that timer, also when an earlier
  /// one has gone. So whoever sets a timer that comes before it lowers the
  /// floor, and a caller that sleeps until then hears of it.
  pub(crate) fn time_until_next_timer(&self) -> Option<Duration> {
    let (deadline, _) = self.inner.with(ExecutorState::next_timer_to_floor)?;
    self.now_opt().map(|now| deadline.saturating_sub(now))
  }

  /// Fires the actor and scatter-gather timers that are due.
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
    self.fire_timers_due_by(&|now| (self.manual.pool().is_some() || !self.scheduler.needs_drive()).then_some(now));
  }

  /// [`fire_due_timers`](Self::fire_due_timers), but up to the moment `latest`
  /// answers for the time that was read. `latest` is asked only when a timer
  /// may be due by that time.
  pub(super) fn fire_timers_due_by(&self, latest: &dyn Fn(Duration) -> Option<Duration>) {
    if self.timer_floor.is_empty() {
      return;
    }
    'sample: loop {
      let Some((now, generation)) = self.now_with_generation() else {
        return;
      };
      let may_be_due = |moment: &Duration| self.timer_floor.may_be_due(*moment);
      let Some(latest) = Some(now).filter(may_be_due).and_then(latest).filter(may_be_due) else {
        return;
      };
      loop {
        let next = self.inner.with(|state| (state.clock_generation == generation).then(|| state.next_timer_to_floor()));
        let Some(next) = next else {
          continue 'sample;
        };
        let Some((deadline, kind)) = next else {
          return;
        };
        if deadline > latest {
          return;
        }
        match kind {
          | ExecutorTimer::ReceiveTimeout => {
            self.fire_one_receive_timeout(latest, generation);
          },
          | ExecutorTimer::ScatterGather(key) => {
            let expire = self.inner.with(|state| state.remove_scatter_gather_timeout((deadline, key)));
            if let Some(expire) = expire {
              expire();
            }
          },
        }
      }
    }
  }

  /// Reports what a termination callback that panicked under `catcher`
  /// raised, as Pekko reports a termination callback that throws: the
  /// callback runs in `Future.andThen` on the system dispatcher, which hands
  /// the exception to `reportFailure` instead of to the caller
  /// (`ActorSystem.scala:1351`, `AbstractDispatcher.scala:220-224`). The
  /// report runs under `catcher`, so a subscriber that panics does not cut the
  /// remaining callbacks short either.
  fn report_termination_callback_failure(
    &self,
    message: Option<String>,
    cause_type: &'static str,
    payload: FailurePayload,
    catcher: &dyn FailureCatcher,
  ) {
    let error = Error::with_cause_and_message(
      String::from(cause_type),
      message.clone(),
      String::from(DISPATCHER_LOG_SOURCE),
      ACTOR_LOG_CLASS,
      message.as_deref(),
    );
    self.report_caught_failure(error, payload, catcher);
  }

  /// Reports `error`, whose cause is the caught `payload`, under `catcher`.
  ///
  /// The report publishes a clone, and this frame keeps the event that owns
  /// the caught payload until the publication has returned or unwound. An
  /// unwinding subscriber then never drops the last owner, so a payload whose
  /// `Drop` panics cannot panic during that unwind; the kept owner is dropped
  /// afterwards under `catcher` as well.
  pub(super) fn report_caught_failure(&self, mut error: Error, payload: FailurePayload, catcher: &dyn FailureCatcher) {
    if let Some(payload) = payload {
      error = error.with_captured_cause(ErrorCause::from_payload(payload));
    }
    let mut owner = Some(error);
    let published = catcher.run(&mut || {
      if let Some(error) = owner.as_ref() {
        self.report_dispatch_failure(error.clone());
      }
    });
    if let RunOutcome::Failed { payload: Some(payload), .. } = published {
      Self::drop_caught(payload, catcher);
    }
    let released = catcher.run(&mut || drop(owner.take()));
    if let RunOutcome::Failed { payload: Some(payload), .. } = released {
      Self::drop_caught(payload, catcher);
    }
  }

  /// Returns the tags of the actor `source` names, while it has an entry.
  pub(crate) fn actor_tags(&self, source: &ActorRef) -> BTreeSet<String> {
    self.inner.with(|s| s.actors.get(&source.key()).map(|entry| entry.tags.clone()).unwrap_or_default())
  }

  /// Returns the live child of `parent` named `name`, if any.
  pub(crate) fn child_of(&self, parent: &ActorRef, name: &str) -> Option<ActorRef> {
    self.tree.child_of(&parent.path(), name)
  }

  /// Returns the default address of this executor's root path.
  pub(crate) fn root_address(&self) -> Address {
    self.root.root().address().clone()
  }

  /// Resolves `path` to a handle, as `ActorRefProvider.resolveActorRef` does.
  pub(crate) fn resolve_actor_ref(&self, path: &ActorPath) -> ActorRef {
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
    let listener = self.inner.with(|s| s.dead_letter_listener.clone());
    if let Some(listener) =
      listener.filter(|listener| listener.has_path(path) && self.is_live(listener) && uid_matches(listener))
    {
      return listener;
    }
    if let Some(reference) = self.tree.resolve_path(path, UidSelector::from_raw(expected_uid)) {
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
    self.empty_ref(path.clone()).with_uid(expected_uid)
  }

  /// Creates the reference of a `path` that names no actor, as Pekko's
  /// `EmptyLocalActorRef`.
  pub(crate) fn empty_ref(&self, path: ActorPath) -> ActorRef {
    next_actor_ref(path, self.boundary.clone()).with_boundary_gate(self.boundary_gate()).with_kind(ActorRefKind::Empty)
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

  /// Installs the deployments that override the dispatcher and mailbox
  /// of a creation, from the system's [`Deployer`] setup.
  pub(crate) fn set_deployer(&self, deployer: Deployer) {
    let previous = self.inner.with(|s| mem::replace(&mut s.deployer, deployer));
    drop(previous);
  }

  /// Installs the dispatcher and mailbox definitions that spawn-time
  /// resolution reads, from the system's [`DispatchSettings`] setup.
  pub(crate) fn set_dispatch_settings(&self, settings: DispatchSettings) {
    let previous = self.inner.with(|s| mem::replace(&mut s.dispatch_settings, settings));
    drop(previous);
  }

  /// Returns the scheduler tick duration the timers are measured against.
  #[cfg(feature = "test-support")]
  pub(crate) fn scheduler_tick_duration(&self) -> Duration {
    self.inner.with(|s| s.scheduler_tick_duration)
  }

  /// Returns the system's scheduler trait object.
  pub(crate) fn scheduler(&self) -> Arc<dyn Scheduler> {
    self.custom_scheduler.clone().unwrap_or_else(|| LightArrayRevolverScheduler::as_scheduler_arc(&self.scheduler))
  }

  /// Returns the custom scheduler when it differs from the driven wheel.
  pub(crate) fn custom_scheduler(&self) -> Option<Arc<dyn Scheduler>> {
    self.custom_scheduler.clone()
  }

  /// Returns the system's concrete revolving-wheel scheduler.
  pub(crate) fn revolver_scheduler(&self) -> Arc<LightArrayRevolverScheduler> {
    Arc::clone(&self.scheduler)
  }

  /// Returns a weak handle to the system's scheduler.
  pub(crate) fn scheduler_weak(&self) -> Weak<LightArrayRevolverScheduler> {
    Arc::downgrade(&self.scheduler)
  }

  /// Returns a weak handle to the active scheduler (custom when installed,
  /// otherwise the revolving wheel).
  pub(crate) fn active_scheduler_weak(&self) -> WeakScheduler {
    match &self.custom_scheduler {
      | Some(custom) => WeakScheduler::custom(Arc::downgrade(custom)),
      | None => WeakScheduler::wheel(Arc::downgrade(&self.scheduler)),
    }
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
  /// passes it by. An envelope goes from the boundary through the hands of
  /// the context that polls into the list, where it counts as live work, and
  /// a piece of work that has ended meanwhile has marked the end due inside
  /// `inner`, or has moved the epoch of the internal tasks, which come last.
  pub(crate) fn pool_drain_decision(&self, observed_epoch: u64) -> PoolDrainDecision {
    let context = self.effective_context_id();
    let listed = self.manual.has_any_runnable() || self.has_unsubscriber_debug();
    let posted = !self.is_terminated() && self.boundary.has_pending();
    let poller = self.boundary_poll_owner.load(Ordering::Acquire);
    let polls_itself = poller == self.boundary_poller_key();
    let live_work = self.reservations.live();
    let over = self.end_is_over();
    let end = self.inner.with(|s| self.look_at_end(s, context, live_work == 0, over));
    let internal = self.internal_task_executor.look();
    PoolDrainDecision::decide(PoolDrainInput {
      work_waits: listed || (posted && !polls_itself) || internal.queued,
      inside_own_work: polls_itself || end.inside_own_work || internal.own_deferred,
      live_work,
      in_flight_workers: internal.in_flight,
      // What another context does outside the tables cannot move an end on
      // that is over, so a subscriber it still calls holds nobody up.
      deferred_completions: if over { 0 } else { internal.deferred },
      end_held: poller != 0 || end.held,
      end_left: end.left,
      end_due: end.due,
      completed_since_drive: internal.completed_epoch != observed_epoch,
    })
  }

  /// Returns whether nothing more comes of the end: the termination is
  /// complete, or the system has closed after a failure of `/`, so that the
  /// termination never completes.
  fn end_is_over(&self) -> bool {
    self.termination.is_completed() || (self.bubble_walker.has_failed() && self.reservations.is_closed())
  }

  /// Reads what the tables tell a caller in `context` about the end.
  /// `over` is whether the end was over before this look.
  fn look_at_end(&self, s: &ExecutorState, context: Option<usize>, no_work: bool, over: bool) -> EndLook {
    let closed = self.is_terminated();
    EndLook {
      inside_own_work: s.is_inside_work_of(context),
      held: s.active_runs > 0
        || s.driving_termination_callbacks
        || s.lifecycle.is_terminating()
        || s.fatal_cleanup_in_progress
        || (closed && !over),
      left: s.lifecycle.has_deferred_completion()
        || !s.drained_system_callbacks.is_empty()
        || (self.fatal.load(Ordering::Acquire) && s.active_runs == 0 && !s.fatal_cleanup_in_progress),
      due: !closed
        && match s.termination_settle_decision(false, no_work) {
          | TerminationSettleDecision::DriveFatalShutdown | TerminationSettleDecision::FinishSystem => true,
          | TerminationSettleDecision::AdvanceEnd => s.lifecycle.is_due(),
          | TerminationSettleDecision::Idle => false,
        },
    }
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

  /// Installs the strategy the user guardian applies to the top-level actors.
  pub(crate) fn set_guardian_strategy(&self, strategy: SupervisorStrategy) {
    let previous = self.inner.with(|s| mem::replace(&mut s.guardian_strategy, strategy));
    drop(previous);
  }

  pub(super) fn guardian_is_down(&self, guardian: &ActorRef) -> bool {
    self.inner.with(|s| {
      if guardian == &self.root_guardian {
        s.lifecycle.is_down(Guardian::Root)
      } else if guardian == &self.system_guardian {
        s.lifecycle.is_down(Guardian::System)
      } else {
        s.lifecycle.is_down(Guardian::User)
      }
    })
  }

  /// Returns whether `guardian` is `/system` or `/` and has failed or stops.
  fn is_suspended_guardian(&self, guardian: &ActorRef) -> bool {
    if guardian == &self.root_guardian {
      return self.bubble_walker.has_failed() || self.guardian_is_down(guardian);
    }
    guardian == &self.system_guardian
      && self.inner.with(|s| s.system_guardian_failure_claimed || s.lifecycle.is_down(Guardian::System))
  }

  /// Returns every top-level actor, in name order, from the unified
  /// [`ActorTree`].
  fn top_level_actors(&self) -> Vec<ActorRef> {
    self.tree.children_of(&self.user_guardian().path())
  }

  /// Stops the user guardian: every top-level actor is asked to stop the
  /// ordinary way, and the end of the system is reserved when none is left.
  ///
  /// A guardian of the user is an actor, so `/` asks it alone
  /// (`dungeon/FaultHandling.scala:188`). It stops its children and then itself.
  fn stop_user_guardian(&self) {
    let already = self.inner.with(|s| !s.lifecycle.begin_stopping_user_guardian());
    if already {
      return;
    }
    self.close_user_guardian_watch();
    let guardian = self.user_guardian();
    if self.has_provided_user_guardian() && self.is_live(guardian) {
      self.offer_user_guardian();
      self.stop(guardian);
      return;
    }
    let actors = self.top_level_actors();
    if actors.is_empty() {
      self.reserve_termination();
      return;
    }
    for actor in &actors {
      self.stop(actor);
    }
  }

  /// Marks the end of the guardian branches at the point one of them has
  /// finished: `/system` hands the stop to `/user` once its branch is
  /// complete, and the end of the system is reserved once the user branch
  /// is empty. Nothing is decided while the ordinary termination already
  /// drives the branches itself.
  fn check_guardian_branch_progress(&self) {
    let (ending, system_ready, user_stopping) = self.inner.with(|s| {
      (
        s.lifecycle.end().is_some(),
        s.lifecycle.is_system_guardian_stopping() && !s.lifecycle.is_told(Guardian::System),
        s.lifecycle.is_user_guardian_stopping(),
      )
    });
    if ending {
      return;
    }
    if system_ready && self.branch_complete(&self.system_guardian) {
      self.system_guardian_ended();
      return;
    }
    if user_stopping && !self.tree.has_cell_children(&self.user_guardian().path()) {
      self.reserve_termination();
    }
  }

  /// Marks `guardian` and the guardians that go down with it, following
  /// the suspends of the original: the root takes both others with it, and
  /// each of the other two goes down alone, so the branch of the other one
  /// keeps running until it is asked to stop. When the system guardian
  /// itself is going down, any registered termination hooks are dropped
  /// and unwatched so shutdown never stalls waiting on replies that a down
  /// guardian would route to dead letters.
  fn mark_guardian_down(&self, guardian: &ActorRef) {
    let abandoned_hooks = self.inner.with(|s| {
      if guardian == &self.root_guardian {
        s.lifecycle.mark_down(Guardian::Root);
        s.lifecycle.mark_down(Guardian::System);
        mem::take(&mut s.termination_hooks)
      } else if guardian == &self.system_guardian {
        s.lifecycle.mark_down(Guardian::System);
        mem::take(&mut s.termination_hooks)
      } else {
        Vec::new()
      }
    });
    if guardian == &self.root_guardian || self.is_user_guardian(guardian) {
      self.close_user_guardian_watch();
    }
    if !abandoned_hooks.is_empty() {
      let system = self.system_guardian.clone();
      for hook in &abandoned_hooks {
        self.unwatch(&system, hook);
      }
    }
  }

  /// Stops the branch below the guardian that failed or stopped, in the
  /// order the original uses: a failure or stop of `/user` keeps the
  /// ordinary order even after `/user` has started to go down, and any
  /// other guardian stops the system branch first.
  fn stop_guardian(&self, guardian: &ActorRef) {
    let user_already_stopping =
      self.inner.with(|s| s.lifecycle.is_user_guardian_stopping() || s.lifecycle.is_told(Guardian::User));
    if guardian == self.user_guardian() || user_already_stopping {
      self.stop_user_guardian();
    } else {
      self.inner.with(|s| s.lifecycle.order_system_first());
      self.stop_system_guardian();
    }
  }

  /// Stops the system guardian: every actor and function reference below
  /// `/system` is asked to stop, and the user guardian follows once the
  /// branch has finished. A second call does nothing.
  fn stop_system_guardian(&self) {
    let already = self.inner.with(|s| !s.lifecycle.begin_stopping_system_guardian());
    if already {
      return;
    }
    let system = self.system_guardian.clone();
    self.stop_branch(&system);
    if self.branch_complete(&system) {
      self.system_guardian_ended();
    }
  }

  /// Goes on once everything below `/system` has stopped. `/` watches `/system`,
  /// so it stops too and asks `/user` to stop (`ActorRefProvider.scala:327`,
  /// `:625`). Whoever is told of the end of `/system` finds `/` stopping.
  fn system_guardian_ended(&self) {
    self.inner.with(|s| s.lifecycle.mark_down(Guardian::Root));
    self.tell_guardian(&self.system_guardian);
    self.stop_user_guardian();
  }

  /// Claims a failure of `/system` before publishing to reentrant sinks, and
  /// returns whether `guardian`, which is `/user` or `/system`, may fail now.
  /// Down flags and termination hooks still change after notification.
  fn claim_guardian_failure(&self, guardian: &ActorRef) -> bool {
    let system = Self::same_watch_target(guardian, &self.system_guardian);
    self.inner.with(|s| {
      if system {
        !s.lifecycle.is_down(Guardian::System) && !mem::replace(&mut s.system_guardian_failure_claimed, true)
      } else {
        !s.lifecycle.is_down(Guardian::User)
      }
    })
  }

  /// Reports the `failure` of `/` to its parent, the bubble walker, as every
  /// failing actor reports to its parent (`dungeon/FaultHandling.scala:227-232`).
  /// The walker logs it and stops `/`. While `/` stops, it reports nothing.
  fn root_guardian_failed(&self, failure: Failure) {
    if !self.guardian_is_down(&self.root_guardian) {
      self.send_system_message(&self.root_guardian_parent, SystemMessage::Failed(Box::new(failure)));
    }
  }

  /// Lets the system close and complete its termination, once the bubble
  /// walker has heard that `/` has ended. A system that closes by force already
  /// goes on with that.
  pub(crate) fn root_guardian_ended(&self) {
    self.inner.with(|s| self.let_close(s));
  }

  /// Lets the system close, unless it closes already.
  fn let_close(&self, state: &mut ExecutorState) {
    if !self.is_terminated() {
      state.lifecycle.ready_to_finish();
    }
  }

  /// Tells the bubble walker that `/` has ended
  /// (`dungeon/FaultHandling.scala:258-260`).
  fn tell_parent_of_root(&self) {
    let actor = self.root_guardian.clone();
    self.send_system_message(
      &self.root_guardian_parent,
      SystemMessage::DeathWatchNotification { actor, existence_confirmed: true, address_terminated: false },
    );
  }

  /// Records that nobody can use the system any more, because its last handle
  /// is dropped.
  ///
  /// After a failure of `/` the termination never completes, and the scheduler
  /// and the dispatchers go on, as in Pekko, where they live as long as the
  /// process. A value in Rust frees what it owns when it is dropped, so such a
  /// system closes once every actor has ended and nobody can use it. Its
  /// termination callbacks are dropped without running, and
  /// [`termination_future`](Self::termination_future) stays open.
  pub(crate) fn abandon(&self) {
    self.inner.with(|s| {
      s.lifecycle.abandon();
      self.close_if_abandoned(s);
    });
  }

  /// Lets a system close whose last handle is dropped, whose `/` has failed, and
  /// whose end has nothing left to stop. The last of the three asks for it.
  fn close_if_abandoned(&self, state: &mut ExecutorState) {
    let at_rest = state.lifecycle.end().is_some_and(|end| end.stage == EndStage::Finish);
    if at_rest && state.lifecycle.is_abandoned() && self.bubble_walker.has_failed() {
      self.let_close(state);
    }
  }

  /// Fails `guardian` with `cause_name` and `message`, publishing the
  /// events the original publishes, and stops the guardian.
  pub(super) fn guardian_failed(
    &self,
    guardian: &ActorRef,
    cause_name: &'static str,
    message: Option<&str>,
    cause_payload: Option<ErrorCause>,
  ) {
    if guardian == &self.root_guardian {
      self.root_guardian_failed(Failure {
        child: guardian.clone(),
        original_actor: None,
        kind: if cause_name == ACTOR_KILLED_CAUSE { FailureKind::Killed } else { FailureKind::MessageHandling },
        cause_name,
        message: message.map(String::from),
        cause_type: cause_name,
        cause_payload,
        initialization_path: None,
        restart_cause: None,
        escalation: false,
      });
      return;
    }
    if !self.claim_guardian_failure(guardian) {
      return;
    }
    self.publish_guardian_failure(guardian, cause_name, message, cause_payload, None);
    self.mark_guardian_down(guardian);
    self.stop_guardian(guardian);
  }

  /// Fails `guardian` with the cause of `failure`, keeping the wrapper a
  /// failure of a restart itself carries, and stops the guardian.
  ///
  /// A guardian whose strategy escalates passes the child's original cause
  /// to the root supervisor, or to the provider for a failure of the root itself.
  fn guardian_failed_with_failure(&self, guardian: &ActorRef, failure: &Failure) {
    if guardian == &self.root_guardian {
      let original_actor = Some(failure.original_actor.clone().unwrap_or_else(|| failure.child.path()));
      self.root_guardian_failed(Failure { child: guardian.clone(), original_actor, ..failure.clone() });
      return;
    }
    if !self.claim_guardian_failure(guardian) {
      return;
    }
    self.publish_guardian_failure(
      guardian,
      failure.cause_name,
      failure.message.as_deref(),
      failure.cause_payload.clone(),
      Some(failure),
    );
    self.mark_guardian_down(guardian);
    self.stop_guardian(guardian);
  }

  /// Publishes the events a failing `guardian`, `/user` or `/system`, raises:
  /// the shutdown notice of the provider, and the guardian's own failure.
  ///
  /// When a child failure was escalated, the second event keeps the
  /// exception wrapper of that failure.
  fn publish_guardian_failure(
    &self,
    guardian: &ActorRef,
    cause_name: &str,
    message: Option<&str>,
    cause_payload: Option<ErrorCause>,
    failure: Option<&Failure>,
  ) {
    let mut first = Error::with_cause_name(
      cause_name,
      "LocalActorRefProvider".to_string(),
      ACTOR_LOG_CLASS,
      "guardian failed, shutting down system",
    );
    if let Some(cause) = cause_payload.clone() {
      first = first.with_captured_cause(cause);
    }
    self.publish_failure_event(first);
    // The root guardian's strategy logs `guardian failed` through its
    // LoggingAdapter and then the `Stop` through `logFailure`
    // (ActorRefProvider.scala:525-529, FaultHandling.scala:404-427).
    match failure {
      | Some(failure) => self.publish_supervision_failure(guardian, failure),
      | None => self.publish_cell_failure(guardian, cause_name, message, cause_payload),
    }
  }

  /// Stops `guardian` without an event, as a `PoisonPill` does.
  fn guardian_stopped(&self, guardian: &ActorRef) {
    if self.guardian_is_down(guardian) {
      return;
    }
    self.mark_guardian_down(guardian);
    self.stop_guardian(guardian);
  }

  /// Handles one message addressed to `guardian` and says how it was
  /// taken: a message for a guardian that is going down goes to dead
  /// letters, a `Kill` fails the guardian, and a `PoisonPill` stops it. A
  /// message for the system guardian is handed to its own phases: hooks
  /// register while the user guardian runs, and the guardian waits for
  /// them while terminating.
  fn handle_guardian_message(
    &self,
    guardian: &ActorRef,
    message: Message,
    sender: ActorRef,
    started_with: Option<UserGuardianSenderGeneration>,
  ) -> GuardianReceipt {
    if let Some(delivery) =
      message.downcast_ref::<UserGuardianWatchDelivery>().filter(|_| self.is_user_guardian(guardian))
    {
      // The notice a watch of /user carries is logged as it arrives, before
      // a custom message replaces it, as for an actor with a cell.
      if !self.guardian_is_down(guardian) && self.debug_settings().autoreceive() {
        self.publish_auto_receive_from(|| ((), guardian.clone()), &Message::new(delivery.notice.clone()), &sender);
      }
      if self.receive_user_guardian_watch_delivery(delivery, sender) {
        return GuardianReceipt::Completed;
      }
      return GuardianReceipt::Discarded;
    }
    if guardian == &self.system_guardian
      && message.downcast_ref::<Terminated>().is_some_and(|terminated| terminated.target() == self.user_guardian())
    {
      // Also when `/system` is down itself, because the end waits until it has taken this message.
      drop(self.inner.with(|s| s.lifecycle.keep_user_end(None)));
    }
    if self.guardian_is_down(guardian) {
      self.route_undeliverable(message, sender, guardian.clone());
      return GuardianReceipt::Discarded;
    }
    // The guardian is an actor in Pekko, whose cell logs what it receives
    // itself; the port's guardian has no cell, so it logs here.
    if message.is_auto_received() {
      self.publish_auto_receive_from(|| ((), guardian.clone()), &message, &sender);
    }
    if message.is::<Kill>() {
      self.record_user_guardian_receive_failure(started_with, &sender);
      self.guardian_failed(guardian, ACTOR_KILLED_CAUSE, Some(ACTOR_KILLED_MESSAGE), None);
      return GuardianReceipt::Discarded;
    }
    if message.is::<PoisonPill>() {
      self.guardian_stopped(guardian);
      return GuardianReceipt::Completed;
    }
    if let Some(stop_child) = message.downcast_ref::<StopChild>().filter(|_| guardian == self.user_guardian()) {
      self.stop_from_context(guardian, &stop_child.child);
      return GuardianReceipt::Completed;
    }
    if let Some(identify) = message.downcast_ref::<Identify>() {
      let mut identity =
        Some(Message::new(ActorIdentity::from_message(identify.message_id().clone(), Some(guardian.clone()))));
      let catcher = self.failure_catcher();
      let outcome = match catcher {
        | Some(catcher) => catcher.run(&mut || {
          if let Some(identity) = identity.take() {
            sender.send_message(identity, guardian.clone());
          }
        }),
        | None => {
          if let Some(identity) = identity.take() {
            sender.send_message(identity, guardian.clone());
          }
          RunOutcome::Completed
        },
      };
      if let RunOutcome::Failed { message, cause_type, payload } = outcome {
        self.record_user_guardian_receive_failure(started_with, &sender);
        self.guardian_failed(guardian, cause_type, message.as_deref(), payload.map(ErrorCause::from_payload));
        return GuardianReceipt::Discarded;
      }
      return GuardianReceipt::Completed;
    }
    if guardian == &self.system_guardian && self.handle_system_guardian_message(message, sender) {
      return GuardianReceipt::Completed;
    }
    GuardianReceipt::Unhandled
  }

  /// Reads which failure sender `/user` holds as it starts a receive.
  fn user_guardian_sender_generation(&self) -> UserGuardianSenderGeneration {
    self.inner.with(|s| s.user_guardian_sender_generation)
  }

  /// Keeps the failed receive's sender unless the receive recorded a newer failure.
  fn record_user_guardian_receive_failure(
    &self,
    started_with: Option<UserGuardianSenderGeneration>,
    sender: &ActorRef,
  ) {
    let Some(started_with) = started_with else {
      return;
    };
    let previous_sender = self.inner.with(|s| {
      if s.user_guardian_sender_generation.matches(started_with) {
        s.replace_user_guardian_failure_sender(sender)
      } else {
        None
      }
    });
    drop(previous_sender);
  }

  /// Ends the failure sender `/user` held when a receive started, as Pekko
  /// clears `currentMessage` once an ordinary receive returns. A failure
  /// recorded during the receive, even for the same child, is kept.
  fn complete_user_guardian_receive(&self, started_with: UserGuardianSenderGeneration) {
    let finished = self.inner.with(|s| {
      let unchanged = s.user_guardian_sender_generation.matches(started_with);
      s.user_guardian_last_sender.take_if(|_| unchanged)
    });
    drop(finished);
  }

  /// Handles one message the system guardian receives, as Pekko's
  /// `SystemGuardian.receive` and `SystemGuardian.terminating` do: a hook
  /// registers while the user guardian runs, a hook that dies is forgotten,
  /// and the terminating guardian waits until every registered hook has
  /// answered or has stopped.
  fn handle_system_guardian_message(&self, message: Message, sender: ActorRef) -> bool {
    let phase = self.inner.with(|s| s.lifecycle.system_guardian_phase());
    match phase {
      | SystemGuardianPhase::Active => {
        if let Some(stop_child) = message.downcast_ref::<StopChild>() {
          self.stop_from_context(&self.system_guardian, &stop_child.child);
          return true;
        }
        if message.is::<RegisterTerminationHook>() {
          if sender.is_dead_letters() {
            return false;
          }
          if !self.can_register_termination_hook(&sender) {
            return true;
          }
          self.inner.with(|s| {
            if !s.termination_hooks.contains(&sender) {
              s.termination_hooks.push(sender.clone());
            }
          });
          let guardian = self.system_guardian.clone();
          self.watch(&guardian, &sender);
          return true;
        }
        if let Some(terminated) = message.downcast_ref::<Terminated>() {
          let target = terminated.target().clone();
          self.remove_termination_hook(&target);
          return true;
        }
        false
      },
      | SystemGuardianPhase::Terminating => {
        if message.is::<TerminationHookDone>() {
          self.remove_termination_hook(&sender);
          return true;
        }
        if let Some(terminated) = message.downcast_ref::<Terminated>() {
          let target = terminated.target().clone();
          self.remove_termination_hook(&target);
          return true;
        }
        // A function reference below `/system` stops at once from
        // `WeakActorSystem::stop` in every phase, so the `StopChild` that
        // `WeakActorSystem::stop_through_guardian` sends for one stops it
        // here too. It stands for a test actor that Pekko stops from its own
        // mailbox while the hooks run (#1191); an actor keeps waiting (#634).
        if let Some(stop_child) = message.downcast_ref::<StopChild>() {
          if self.inner.with(|s| s.function_refs.contains(&stop_child.child)) {
            self.stop(&stop_child.child);
            return true;
          }
        }
        false
      },
      | SystemGuardianPhase::Stopped => false,
    }
  }

  /// Returns whether `sender` is a live actor that can still answer a
  /// `TerminationHook` or emit a `Terminated` notice.
  fn can_register_termination_hook(&self, sender: &ActorRef) -> bool {
    if sender == &self.system_guardian {
      return false;
    }
    if let Some(mailbox) = sender.mailbox_endpoint() {
      if mailbox.is_closed() {
        return false;
      }
    }
    if self.is_local(sender) {
      return self.is_live(sender) || self.is_untold_guardian(sender);
    }
    !sender.is_detached()
  }

  /// Forgets `hook`, whether it answered or died, and stops watching it.
  fn remove_termination_hook(&self, hook: &ActorRef) {
    self.inner.with(|s| s.termination_hooks.retain(|registered| registered != hook));
    let guardian = self.system_guardian.clone();
    self.unwatch(&guardian, hook);
  }

  /// Enters the terminating phase once the user branch has ended, notifying
  /// every registered hook. With no hook registered or with the system
  /// guardian already going down, the phase becomes stopped at once, as
  /// Pekko's `stopWhenAllTerminationHooksDone` does.
  fn begin_system_guardian_terminating(&self) {
    let hooks = self.inner.with(|s| {
      if s.lifecycle.is_down(Guardian::System) || s.termination_hooks.is_empty() {
        s.lifecycle.set_system_guardian_phase(SystemGuardianPhase::Stopped);
        s.termination_hooks.clear();
        return Vec::new();
      }
      s.lifecycle.set_system_guardian_phase(SystemGuardianPhase::Terminating);
      s.termination_hooks.clone()
    });
    let guardian = self.system_guardian.clone();
    for hook in hooks {
      hook.send_message(Message::new(TerminationHook), guardian.clone());
    }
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
      | Some((address, elements)) => {
        let anchor = SelectionAnchor::for_address_match(&address == self.root.root().address());
        self.anchored_selection(self.resolve_selection_anchor(anchor, lookup_root), elements)
      },
      | None => {
        let anchor = SelectionAnchor::for_unparseable();
        self.anchored_selection(self.resolve_selection_anchor(anchor, lookup_root), Vec::new())
      },
    }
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
  pub(super) fn default_place(&self) -> Option<(usize, Throughput, bool)> {
    let (pool_slot, pinned) = self.inner.with(|s| match Self::lookup_dispatcher_in(s, None) {
      | DispatcherLookup::Configured(ConfiguredDispatcher { id: terminal, .. }) => {
        let pool_slot = s.place_of(terminal).map(|(slot, throughput)| (slot, throughput, false));
        let kind = s.dispatchers.kind_of(terminal);
        let pinned = pool_slot
          .is_none()
          .then(|| {
            s.pinned_factories
              .get(terminal)
              .cloned()
              .or_else(|| {
                (kind == Some(DispatcherKind::Pinned))
                  .then(|| {
                    s.default_executor_factory.as_ref().and_then(|(_, _, pinned_factory)| pinned_factory.clone())
                  })
                  .flatten()
              })
              .map(|factory| (terminal.to_string(), factory))
          })
          .flatten();
        (pool_slot, pinned)
      },
      | _ => (None, None),
    });
    match DefaultDispatcherPolicy::actor_placement(pool_slot.is_some(), pinned.is_some()) {
      | ActorExecutorPlacement::SharedPoolSlot => pool_slot,
      | ActorExecutorPlacement::DedicatedPinnedExecutor => {
        let (Some((id, factory)), Some(pool)) = (pinned, self.manual.pool()) else {
          return None;
        };
        let system = self.root.root().address().system().to_string();
        let executor: Arc<dyn DispatcherExecutor> = Arc::from(factory.create_pinned(&format!("{system}-{id}")));
        let slot = pool.add(executor);
        Some((slot, Throughput::new(u32::MAX), true))
      },
      | ActorExecutorPlacement::Manual => None,
    }
  }

  /// Runs `target`'s behaviour once with `message`, outside its mailbox.
  #[cfg(feature = "test-support")]
  pub(crate) fn receive_directly(&self, target: &ActorRef, message: Message, sender: ActorRef) -> RunOutcome {
    let Some(in_run) = InRunGuard::try_enter(self) else {
      panic!("underlying actor is terminated");
    };
    let outcome = self.receive_directly_in_run(target, message, sender);
    let ready = in_run.finish();
    self.settle_after_run();
    if ready && !self.is_terminated() {
      self.manual.notify();
    }
    outcome
  }

  /// Hands `message` to the actor of `target` on the calling thread, counted
  /// as a run so that a run nested in its `receive` leaves the end of the
  /// system to this call.
  #[cfg(feature = "test-support")]
  fn receive_directly_in_run(&self, target: &ActorRef, message: Message, sender: ActorRef) -> RunOutcome {
    assert!(!self.is_actor_terminated(target), "underlying actor is terminated");
    let mailbox = self.mailbox_of(target);
    let Some(AcquireCell::Acquired(cell)) = mailbox.as_ref().map(|mailbox| mailbox.acquire_cell_for_run()) else {
      panic!("cannot receive directly while the actor cell is outside its mailbox");
    };
    self.receive_taken(target, mailbox, cell, message, sender)
  }

  /// Takes an existing instance while its mailbox is suspended. This includes
  /// a stop or restart waiting for children. The normal mailbox turn keeps
  /// ownership of a cell that cannot take a direct call.
  #[cfg(feature = "test-support")]
  fn take_suspended_cell(&self, target: &ActorRef) -> Option<(Arc<Mailbox<ActorCell>>, Box<ActorCell>)> {
    let mailbox = self.mailbox_of(target)?;
    if !mailbox.is_suspended() || mailbox.cell_is_created() != Some(true) {
      return None;
    }
    let AcquireCell::Acquired(cell) = mailbox.acquire_cell_for_run() else {
      return None;
    };
    if mailbox.is_suspended() && cell.is_created() {
      return Some((mailbox, cell));
    }
    drop(mailbox.release_cell(cell));
    None
  }

  /// Runs the behaviour of the taken `cell` once with `message` and puts
  /// the cell back. A failure is returned instead of reaching the
  /// supervisor.
  #[cfg(feature = "test-support")]
  fn receive_taken(
    &self,
    target: &ActorRef,
    mailbox: Option<Arc<Mailbox<ActorCell>>>,
    mut cell: Box<ActorCell>,
    message: Message,
    sender: ActorRef,
  ) -> RunOutcome {
    let fatal = FatalOnUnwind::new(self);
    if !cell.is_created() {
      if let Some(mailbox) = &mailbox {
        self.handle_create(&mut cell, mailbox);
      }
      if !cell.is_created() {
        if let Some(mailbox) = &mailbox {
          drop(mailbox.release_cell(cell));
        }
        fatal.disarm();
        self.finish_run();
        return RunOutcome::Failed {
          message: Some("the actor failed to start".to_string()),
          cause_type: any::type_name::<ActorInitializationException>(),
          payload: None,
        };
      }
    }
    let catcher = self.failure_catcher();
    let frame = self.enter_frame(target);
    let (outcome, death_pact, _) = cell.receive(self, message, None, sender, catcher);
    let outcome = match (outcome, death_pact) {
      | (HookOutcome::Failed { .. }, Some(exception)) => RunOutcome::Failed {
        message: Some(String::from(exception.message())),
        cause_type: any::type_name::<DeathPactException>(),
        payload: Some(Box::new(exception)),
      },
      | (outcome, _) => outcome.into_run_outcome(),
    };
    drop(frame);
    if let Some(mailbox) = &mailbox {
      // A direct call on a suspended instance leaves supervision and
      // child termination messages queued for the actor's mailbox turn.
      let kind = cell.handle().and_then(ActorHandle::dispatcher_kind);
      let run_calling_thread =
        kind == Some(DispatcherKind::CallingThread) && !mailbox.is_suspended() && !self.is_waiting(target);
      if run_calling_thread {
        let mut env = self;
        mailbox.process_all_system_messages(&mut cell, &mut env);
      }
      drop(mailbox.release_cell(cell));
      if run_calling_thread {
        Mailbox::schedule(mailbox);
      }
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
    // The gate is read again on the taken cell: a run may have handled
    // the decision between the two locks.
    let AcquireCell::Acquired(cell) = mailbox.acquire_cell_for_run() else {
      return false;
    };
    let held = mailbox.awaits_failure_decision(&cell) || (cell.is_created() && parent_held());
    let Some(handle) = cell.handle().filter(|_| held) else {
      drop(mailbox.release_cell(cell));
      return false;
    };
    let fatal = FatalOnUnwind::new(self);
    let snapshot = self.caught_probe_snapshot(&cell);
    handle.note_read(snapshot, self.receive_timeout_setting(target.key()));
    drop(mailbox.release_cell(cell));
    fatal.disarm();
    true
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
    let outcome = self.receive_directly(target, message, sender);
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
    let Some((mailbox, cell)) = self.take_suspended_cell(target) else {
      return Err(message);
    };
    let sender = self.dead_letters();
    let sync_frame = self.enter_sync_frame(target.key());
    let outcome = self.receive_taken(target, Some(mailbox), cell, message, sender);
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
    if let RunOutcome::Failed { message, .. } = outcome {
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
      id
    });
    SyncFrameGuard { shared: self, id, finished: false }
  }

  /// Marks the start of one actor execution frame.
  fn enter_frame(&self, target: &ActorRef) -> FrameGuard<'_> {
    let key = target.key();
    self.inner.with(|s| s.running.push(key));
    FrameGuard { shared: self, key }
  }

  /// Marks the end of one actor execution frame for `key`.
  fn exit_frame(&self, key: ActorKey) {
    self.inner.with(|s| {
      if let Some(position) = s.running.iter().rposition(|&held| held == key) {
        s.running.remove(position);
      }
    });
  }

  /// Returns whether `target` runs a frame: its cell is out of its mailbox
  /// while it handles a message or runs a hook.
  #[cfg(feature = "test-support")]
  pub(super) fn is_running(&self, target: &ActorRef) -> bool {
    let key = target.key();
    self.inner.with(|s| s.runs_frame(key))
  }

  /// Handles a system message in the run of `cell` (Pekko's
  /// `ActorCell.systemInvoke`).
  fn system_invoke(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, message: SystemMessage) {
    let mut next = Some(message);
    let mut queue: VecDeque<SystemMessage> = VecDeque::new();
    while let Some(message) = next.take().or_else(|| queue.pop_front()) {
      if self.should_stash(cell, mailbox, &message) {
        cell.push_system_stash(message);
        continue;
      }
      // Only this loop sets messages aside for `cell`, so a cell that has
      // none before a message has none after it.
      let before = cell.has_system_stash().then(|| self.stash_state(cell, mailbox));
      self.handle_system(cell, mailbox, message);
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
      if before.is_some_and(|before| self.stash_state(cell, mailbox) < before) {
        let stashed = cell.drain_system_stash();
        for message in stashed.into_iter().rev() {
          queue.push_front(message);
        }
      }
    }
  }

  /// Sends every remaining system message of a terminated actor's local
  /// replay queue to dead letters in the order they came (Pekko's
  /// `ActorCell.sendAllToDeadLetters`, `ActorCell.scala:506-513`). Pekko
  /// has no sender in scope there, so each message reaches the dead letters
  /// handle as both sender and recipient.
  fn send_all_system_to_dead_letters(&self, mut messages: VecDeque<SystemMessage>) {
    let dead_letters = self.dead_letters.as_ref().clone();
    while let Some(message) = messages.pop_front() {
      self.route_drained_system_message(message, dead_letters.clone());
    }
  }

  /// Returns how much of its system queue `cell` must set aside.
  fn stash_state(&self, cell: &ActorCell, mailbox: &Mailbox<ActorCell>) -> u8 {
    let waits = self.inner.with(|s| s.parent_entry(&cell.self_ref()).is_some_and(ParentEntry::waits_for_children));
    if waits {
      2
    } else if mailbox.suspend_count() > 0 {
      1
    } else {
      0
    }
  }

  /// Returns whether `message` is set aside in the state `cell` is in.
  ///
  /// `Watch`, `Unwatch`, and `DeathWatchNotification` are never set aside:
  /// Pekko's versions implement neither `StashWhenFailed` nor
  /// `StashWhenWaitingForChildren`, so a suspended actor still takes them.
  fn should_stash(&self, cell: &ActorCell, mailbox: &Mailbox<ActorCell>, message: &SystemMessage) -> bool {
    let set_aside_from = match message {
      | SystemMessage::Failed(_) => 1,
      | SystemMessage::Suspend | SystemMessage::Resume { .. } | SystemMessage::Recreate { .. } => 2,
      | _ => return false,
    };
    self.stash_state(cell, mailbox) >= set_aside_from
  }

  /// Handles one system message that the run of `cell` takes.
  fn handle_system(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, message: SystemMessage) {
    match message {
      | SystemMessage::Create => self.handle_create(cell, mailbox),
      | SystemMessage::Suspend => self.fault_suspend(cell, mailbox),
      | SystemMessage::Resume { cause } => self.fault_resume(cell, mailbox, cause),
      | SystemMessage::Recreate { cause } => self.fault_recreate(cell, mailbox, cause),
      | SystemMessage::Failed(failure) => self.handle_failed(cell, mailbox, *failure),
      | SystemMessage::Terminate => self.handle_terminate(cell, mailbox),
      | SystemMessage::Supervise { child } => self.handle_supervise(cell, mailbox, &child),
      | SystemMessage::Watch { watchee, watcher } => self.add_watcher(cell, mailbox, watchee, watcher),
      | SystemMessage::Unwatch { watchee, watcher } => self.rem_watcher(cell, watchee, watcher),
      | SystemMessage::DeathWatchNotification { actor, existence_confirmed, address_terminated } => {
        self.watched_actor_terminated(cell, mailbox, actor, existence_confirmed, address_terminated);
      },
    }
  }

  /// Releases a child that never starts: its parent has stopped, or its start
  /// panicked under a guardian without a cell.
  pub(super) fn abort_unstarted_child(&self, child: ActorKey) {
    let entry = self.inner.with(|s| {
      s.actors.get(&child).filter(|entry| !entry.mailbox.is_started())?;
      s.actors.remove(&child)
    });
    let Some(mut entry) = entry else {
      return;
    };
    if let Some(pool) = entry.deferred_pool.take() {
      pool.abandon();
    }
    let child = &entry.self_ref;
    // Nobody can register one any more, because the child has left the table.
    self.close_and_stop_function_refs_of(child);
    let mut drain = entry.mailbox.close();
    let parent = drain.cell.as_ref().and_then(|cell| cell.parent());
    if let Some(parent) = parent {
      let removed = self.inner.with(|s| s.parent_entry_mut(&parent).and_then(|entry| entry.remove_child(child)));
      drop(removed);
    }
    self.tree.remove_cell(child);
    child.clear_routed_routees();
    if let Some(mut cell) = drain.cell.take() {
      self.unwatch_watched_actors(&mut cell);
    }
    // A router whose start panicked had started its routees. Upstream nobody stops
    // them any more. Here they would hold up the end of the system.
    let children = entry.supervision.iter().flat_map(|family| family.children.iter()).map(|record| &record.child);
    for routee in children.filter(|child| Self::has_started(child)) {
      self.stop(routee);
    }
    // A start that panicked has left its `Create`, which nobody has sent.
    for message in drain.system.into_iter().filter(|message| !matches!(message, SystemMessage::Create)) {
      self.route_drained_system_message(message, child.clone());
    }
    self.leave_to_dead_letters(drain.messages, child);
    Self::wake_teammate(&entry.mailbox);
    self.run_termination_callbacks(child);
    self.check_guardian_branch_progress();
  }

  /// Hands over an idle actor of the balancing team of `mailbox`, when the
  /// team has a message left that `mailbox` does not take. Returns `false`
  /// when the executor refused that run twice ([`Mailbox::hand_over`]).
  fn wake_teammate(mailbox: &Mailbox<ActorCell>) -> bool {
    mailbox.reserve_teammate().is_none_or(|run| mailbox.hand_over(ManualTask::Run(run)))
  }

  /// Handles `Watch` in the run of `cell` (Pekko's `DeathWatch.addWatcher`).
  fn add_watcher(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, watchee: ActorRef, watcher: ActorRef) {
    let self_ref = cell.self_ref();
    let watchee_self = watchee == self_ref;
    let watcher_self = watcher == self_ref;
    if watchee_self && !watcher_self {
      let previous = cell.death_watch_mut().insert_watched_by(watcher.watch_key(), watcher.clone());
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
      if removed.is_some() && self.is_debug_lifecycle() {
        self.publish_debug(&self_ref, &format!("no longer watched by {watcher}"));
      }
    } else if !watchee_self && watcher_self {
      self.cell_unwatch(cell, &watchee);
    }
  }

  /// Registers `cell` as a watcher of `watchee` and sends the `Watch`.
  ///
  /// Fails `cell` when it already watches `watchee` with a message of its
  /// own: what Pekko's `checkWatchingSame` throws fails the actor that handles
  /// the `Watch` (`ActorCell.scala:542-543`).
  fn cell_watch(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, watchee: &ActorRef) {
    let self_ref = cell.self_ref();
    let key = watchee.watch_key();
    let Some((_, previous)) = cell.death_watch_mut().watching_entry(&key) else {
      cell.death_watch_mut().insert_watching(key, watchee.clone(), None);
      self.send_system_message(watchee, SystemMessage::Watch { watchee: watchee.clone(), watcher: self_ref });
      return;
    };
    let Err(error) = WatchNotice::check_watching_same(&self_ref, watchee, previous.as_ref(), None) else {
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
      cause_payload: Some(ErrorCause::from_actor_error(error)),
      original_actor: None,
      initialization_path: None,
      restart_cause: None,
      escalation: false,
    };
    self.handle_invoke_failure(cell, mailbox, failure, &[]);
  }

  /// Removes `cell`'s watch on `watchee` and sends the `Unwatch`.
  fn cell_unwatch(&self, cell: &mut ActorCell, watchee: &ActorRef) {
    let self_ref = cell.self_ref();
    let key = watchee.watch_key();
    let watching = (watchee != &self_ref).then(|| cell.death_watch_mut().remove_watching(&key)).flatten();
    let notice = cell.death_watch_mut().take_terminated(&key);
    self.account_for_removed_notice(notice.as_ref());
    if watching.is_some() {
      self.send_system_message(watchee, SystemMessage::Unwatch { watchee: watchee.clone(), watcher: self_ref });
    }
  }

  /// Records that `mailbox` took the notice for `key`, which the end of the
  /// system then waits for.
  ///
  /// It does not wait for one on the queue of a team. Any member may take that
  /// notice, and one that does not watch the actor drops it
  /// (`DeathWatch.scala:82-95`), so the watcher may never see it.
  fn record_queued_notice(
    &self,
    death_watch: &mut DeathWatch,
    mailbox: &Mailbox<ActorCell>,
    key: WatchKey,
    custom: &mut Option<Message>,
  ) {
    if mailbox.has_team() {
      death_watch.retain_uncounted(key, custom);
    } else if death_watch.queue_terminated(key, custom) {
      self.queued_notices.fetch_add(1, Ordering::Relaxed);
    }
  }

  /// Handles `DeathWatchNotification` while the caller owns the cell.
  /// The current mailbox run can deliver accepted notices. A CallingThread
  /// direct receive schedules them after returning the cell.
  fn watched_actor_terminated(
    &self,
    cell: &mut ActorCell,
    mailbox: &Mailbox<ActorCell>,
    actor: ActorRef,
    existence_confirmed: bool,
    address_terminated: bool,
  ) {
    let self_ref = cell.self_ref();
    self.manual.dec_pending_dwms();
    let key = actor.watch_key();
    if let Some((_, mut custom)) = cell.death_watch_mut().remove_watching(&key) {
      if !self.is_terminating(&self_ref) {
        let notice = Terminated::new(actor.clone(), existence_confirmed, address_terminated);
        let envelope = Envelope::without_recipient(Message::new(notice), actor.clone());
        let mut queued = false;
        self_ref.catch_send(mailbox, || {
          mailbox.observer.dispatch(&self_ref);
          match mailbox.enqueue(envelope) {
            | Ok(()) => queued = true,
            | Err(refused) => mailbox.route_refused(refused.with_recipient(self_ref.clone())),
          }
        });
        if queued {
          self.record_queued_notice(cell.death_watch_mut(), mailbox, key, &mut custom);
          self_ref.catch_send(mailbox, || self_ref.report_unless(Self::wake_teammate(mailbox), mailbox));
        } else if !mailbox.is_closed() {
          cell.death_watch_mut().retain_uncounted(key, &mut custom);
        }
      }
    }
    self.handle_child_terminated(cell, mailbox, &actor);
  }

  /// Handles `Create` (Pekko's `ActorCell.create`).
  fn handle_create(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>) {
    if cell.is_created() || cell.has_failed_start() {
      return;
    }
    if let Some(entry_is_new) = self.open_parent_entry(cell.self_ref()) {
      self.create_now(cell, mailbox, entry_is_new);
    }
  }

  /// Builds the instance of `cell` and runs its `pre_start` under the catcher.
  /// `entry_is_new` says that the parent table entry of the actor was made for
  /// this start, so it still has the default strategy.
  fn create_now(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, entry_is_new: bool) {
    let self_ref = cell.self_ref();
    let catcher = self.failure_catcher();
    let mut stack = cell.take_stack();
    let mut local = cell.take_local_state();
    local.reset_incarnation();
    let frame = cell.enter_hook_frame();
    let dead_letters = self.dead_letters();
    let creation_failure = cell.take_creation_failure();
    let wrapper = creation_failure.as_ref().map_or(InitializationWrapper::Creation, CreationFailure::wrapper);
    let outcome = {
      let mut context = ActorContext::new(&self_ref, dead_letters, self, &mut stack, &mut local);
      run_actor_hook(catcher, false, || match creation_failure {
        | Some(failure) => failure.raise(),
        | None => cell.create(&mut context, entry_is_new),
      })
    };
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
            cell.local.reset_incarnation();
            self.clear_receive_timeout(cell);
            cell.record_start_failure();
            let failure = Failure {
              child: self_ref.clone(),
              kind: FailureKind::Initialization,
              cause_name: ACTOR_INITIALIZATION_CAUSE,
              message: Some(message),
              cause_type: any::type_name::<ActorInitializationException>(),
              cause_payload: None,
              original_actor: None,
              initialization_path: Some(Arc::new(CauseOrigin::new(self_ref.path(), wrapper))),
              restart_cause: None,
              escalation: false,
            };
            self.handle_invoke_failure(cell, mailbox, failure, &[]);
          } else {
            cell.local.reset_incarnation();
            panic!("{message}");
          }
        },
      },
      | HookOutcome::Failed { message, cause, .. } => {
        cell.local.reset_incarnation();
        self.clear_receive_timeout(cell);
        cell.record_start_failure();
        let failure = Failure {
          child: self_ref.clone(),
          kind: FailureKind::Initialization,
          cause_name: ACTOR_INITIALIZATION_CAUSE,
          message,
          cause_type: any::type_name::<ActorInitializationException>(),
          cause_payload: cause,
          original_actor: None,
          initialization_path: Some(Arc::new(CauseOrigin::new(self_ref.path(), wrapper))),
          restart_cause: None,
          escalation: false,
        };
        self.handle_invoke_failure(cell, mailbox, failure, &[]);
      },
    }
  }

  /// Asks every child of `parent` to stop and records the wait for started children.
  ///
  /// Nobody waits for a child that has not started, or whose start panicked
  /// (`dungeon/Children.scala:132-146`). When `parent` ends, such a child never
  /// starts any more. Upstream it goes with its parent; here it leaves the table
  /// of all actors, too.
  pub(super) fn stop_children_and_wait(&self, parent: &ActorRef, reason: WaitReason) -> bool {
    let parent_ends = matches!(reason, WaitReason::Termination);
    let (started, unstarted, displaced) = self.inner.with(|s| {
      let Some(entry) = s.parent_entry(parent) else {
        return (Vec::new(), Vec::new(), None);
      };
      let children = entry.children.iter().map(|record| record.child.clone());
      let (started, unstarted): (Vec<_>, Vec<_>) = children.partition(Self::has_started);
      let dying = started.clone();
      let displaced = s.parent_entry_mut(parent).and_then(|entry| entry.wait_for_children(reason, dying));
      (started, unstarted, displaced)
    });
    drop(displaced);
    for child in &started {
      self.stop(child);
    }
    for child in &unstarted {
      if parent_ends {
        self.abort_unstarted_child(child.key());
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
    let children: Vec<_> = self.inner.with(|s| {
      s.parent_entry(&target)
        .map(|entry| {
          entry.children.iter().map(|record| record.child.key()).filter(|key| entry.dying.contains(key)).collect()
        })
        .unwrap_or_default()
    });
    let mut env = self;
    for child_key in children {
      let Some(mailbox) = self.inner.with(|s| s.actors.get(&child_key).map(|entry| Arc::clone(&entry.mailbox))) else {
        continue;
      };
      let kind = mailbox.cell_dispatcher_kind();
      if kind != Some(DispatcherKind::CallingThread) {
        continue;
      }
      if let AcquireCell::Acquired(mut cell) = mailbox.acquire_cell_for_run() {
        mailbox.process_all_system_messages(&mut cell, &mut env);
        mailbox.put_back_cell(cell);
      }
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
    self.inner.with(|s| {
      let key = target.key();
      for frame in &mut s.sync_frames {
        if frame.target == key {
          frame.stopped = true;
        }
      }
    });
    if target.is_temporary_reply() {
      self.send_system_message(target, SystemMessage::Terminate);
      return;
    }
    let (function_ref, mailbox) = self
      .inner
      .with(|s| (s.function_refs.iter().find(|reference| *reference == target).cloned(), s.mailbox_of(target)));
    if let Some(reference) = function_ref {
      self.stop_function_ref(&reference);
      return;
    }
    if self.is_guardian(target) {
      if !self.is_terminated() {
        self.guardian_stopped(target);
      }
      return;
    }
    let Some(mailbox) = mailbox else {
      if self.is_local(target) && target.mailbox_is_closed() {
        self.route_closed_system_message(SystemMessage::Terminate, target.clone());
      }
      return;
    };
    target.catch_send(&mailbox, || match Mailbox::system_send(&mailbox, SystemMessage::Terminate) {
      | Ok(dispatched) => target.report_unless(dispatched, &mailbox),
      | Err(message) => self.route_closed_system_message(message, target.clone()),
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
    if self.inner.with(|s| s.function_refs.contains(target)) {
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
      let message = Message::new(StopChild { child: target.clone() });
      // A guardian that has stopped takes the message as a `DeadLetter` the
      // way a closed mailbox does, at the send, so the stop is reported even
      // when the system ends before the boundary is polled again.
      if self.guardian_is_down(&guardian) {
        self.route_undeliverable(message, sender, guardian);
        return;
      }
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
  /// boundary, so the caller does not need the permit. A guardian that has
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
    guardian.send_message(Message::new(StopChild { child: target.clone() }), self.dead_letters());
    true
  }

  /// Asks `target` to stop on behalf of `owner`, marking a started child in
  /// `owner`'s table first.
  pub(crate) fn stop_from_context(&self, owner: &ActorRef, target: &ActorRef) {
    if Self::has_started(target) {
      self.inner.with(|s| {
        if let Some(entry) = s.parent_entry_mut(owner) {
          entry.mark_dying(target);
        }
      });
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
    self.finish_terminate(cell);
  }

  /// Finishes the stop of `cell` (Pekko's `finishTerminate`).
  fn finish_terminate(&self, cell: &mut ActorCell) {
    let target = cell.self_ref();
    let sender = cell.failed_sender();
    let parent = cell.parent();
    // Every actor without a parent in this port is a top-level actor, so
    // its parent is the user guardian; the children spawned under the
    // guardian handle itself are top-level actors too. Both are the
    // children Pekko's `/user` cell sees in its own table.
    let under_user_guardian = parent.as_ref().is_none_or(|parent| self.builtin_user_guardian() == Some(parent));
    self.run_post_stop(cell, sender);
    target.clear_routed_routees();
    self.close_and_stop_function_refs_of(&target);
    self.queued_to_dead_letters(cell);
    let parent_notified_via_dwn = match parent {
      | Some(parent) => {
        if self.has_entry(&parent) {
          self.send_system_message(
            &parent,
            SystemMessage::DeathWatchNotification {
              actor: target.clone(),
              existence_confirmed: true,
              address_terminated: false,
            },
          );
          true
        } else {
          self.child_ended_under(&parent, &target);
          false
        }
      },
      | None => {
        self.tree.remove_cell(&target);
        false
      },
    };
    let cleared_listener = self.inner.with(|s| {
      if s.dead_letter_listener.as_ref() == Some(&target) {
        s.dead_letter_listener.take()
      } else {
        None
      }
    });
    drop(cleared_listener);
    // The table has freed the name first, as `removeChildAndGetStateChange`
    // does, so the guardian's hook sees the remaining siblings without this
    // child and can start a successor under the freed name. The hook runs
    // before the watchers are told of the end, as `finishTerminate` orders
    // the parent's `ChildTerminated` before `tellWatchersWeDied`.
    if under_user_guardian {
      let delivery = self.prepare_user_guardian_watch_delivery(Terminated::new(target.clone(), true, false));
      self.run_user_guardian_child_terminated_hook(&target);
      if let Some(delivery) = delivery {
        self.post_user_guardian_watch_delivery(delivery);
      }
    }
    #[cfg(feature = "test-support")]
    if let Some(handle) = cell.handle() {
      handle.mark_terminated();
    }
    self.tell_watchers_we_died(cell, parent_notified_via_dwn, under_user_guardian);
    self.unwatch_watched_actors(cell);
    if self.is_debug_lifecycle() {
      self.publish_debug(&target, "stopped");
    }
    self.run_termination_callbacks(&target);
    Self::flush_deferred_replies(cell);
    self.clear_receive_timeout(cell);
    let (removed_entry, removed_parents) = self.inner.with(|s| {
      s.hook_child_creation_refused.remove(&target.key());
      (s.actors.remove(&target.key()), s.take_ref_parents(&target))
    });
    drop(removed_entry);
    drop(removed_parents);
    // A provided guardian is watched by `/system` in the original, which
    // starts the end of the system once `/user` has terminated
    // (`ActorRefProvider.scala:346-357`).
    if self.has_provided_user_guardian() && &target == self.user_guardian() {
      self.guardian_stopped(&target);
    }
    self.check_guardian_branch_progress();
  }

  /// Frees the name of `child` under `parent`.
  pub(super) fn child_ended_under(&self, parent: &ActorRef, child: &ActorRef) {
    let removed = self.inner.with(|s| s.parent_entry_mut(parent).and_then(|entry| entry.remove_child(child)));
    self.tree.remove_cell(child);
    drop(removed);
  }

  /// Handles the `DeathWatchNotification` of `child` when the table of the
  /// parent `cell` holds it.
  fn handle_child_terminated(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, child: &ActorRef) {
    let self_ref = cell.self_ref();
    // The hook does not run for a parent that never finished starting, as
    // Pekko's `if (actor != null)` guard decides.
    let is_created = cell.is_created();
    let Some((record, next, hook)) = self.inner.with(|s| {
      let entry = s.parent_entry_mut(&self_ref)?;
      let (record, next) = entry.remove_child(child)?;
      let has_hook = is_created && entry.strategy.has_child_terminated();
      Some((record, next, has_hook.then(|| entry.strategy.clone())))
    }) else {
      return;
    };
    self.tree.remove_cell(child);
    drop(record);
    let failed = hook.and_then(|strategy| self.run_child_terminated_hook(cell, child, &strategy));
    if let Some((cause_name, cause_type, message, cause_payload)) = failed {
      // The hook's failure is reported here once, and then fails the
      // parent in this run with the failure the hook itself raised, so
      // the decision above the parent reports that failure, and not
      // this report, a second time.
      let cause_payload = cause_payload.map(ErrorCause::from_payload);
      self.publish_cell_failure(
        &self_ref,
        HANDLE_CHILD_TERMINATED_FAILED_CAUSE,
        Some(HANDLE_CHILD_TERMINATED_FAILED_MESSAGE),
        cause_payload.clone(),
      );
      let failure = Failure {
        child: self_ref,
        kind: FailureKind::MessageHandling,
        cause_name,
        message,
        cause_type,
        cause_payload,
        original_actor: None,
        initialization_path: None,
        restart_cause: None,
        escalation: false,
      };
      self.handle_invoke_failure(cell, mailbox, failure, &[]);
    }
    match next {
      | Some(WaitReason::Termination) => self.finish_terminate(cell),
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
    let parent_key = parent.key();
    // An outer hook on the same parent (a calling-thread actor stopped from its
    // hook ends here, #259) keeps what it recorded: its record is put back.
    let outer_refused = self.inner.with(|s| s.hook_child_creation_refused.remove(&parent_key));
    let catcher = self.failure_catcher();
    let frame = cell.enter_hook_frame();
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
    cell.restore_local_state(local);
    drop(frame);
    cell.restore_stack(stack);
    let refused = self.inner.with(|s| {
      let refused = s.hook_child_creation_refused.remove(&parent_key);
      if outer_refused {
        s.hook_child_creation_refused.insert(parent_key);
      }
      refused
    });
    match outcome {
      | RunOutcome::Failed { message, cause_type, payload } => Some((cause_type, cause_type, message, payload)),
      | RunOutcome::Completed if refused => Some((
        HANDLE_CHILD_TERMINATED_FAILED_CAUSE,
        any::type_name::<IllegalStateException>(),
        Some(TERMINATED_MESSAGE.to_string()),
        None,
      )),
      | RunOutcome::Completed => None,
    }
  }

  /// Runs the user guardian's child-terminated hook for `child`.
  ///
  /// Mirrors `FaultHandling.handleChildTerminated` for Pekko's `/user`
  /// guardian, whose strategy is user-configurable. The child's name has
  /// already left both top-level tables, so the hook sees the remaining
  /// top-level actors as its siblings and may start a successor under the
  /// freed name. Its `sender()` reads the failure sender the guardian holds
  /// without clearing it, or uses dead letters when the guardian holds none.
  /// A hook that throws, or that tries to start a child while the guardian
  /// is stopping, publishes `handleChildTerminated failed` and fails the
  /// guardian, which shuts the system down through the guardian failure
  /// path unless the guardian is already down.
  fn run_user_guardian_child_terminated_hook(&self, child: &ActorRef) {
    let user = self.user_guardian().clone();
    let user_key = user.key();
    // An outer hook on the user guardian keeps what it recorded, as in
    // `run_child_terminated_hook`.
    let (outer_refused, recorded_sender, strategy) = self.inner.with(|s| {
      if !s.guardian_strategy.has_child_terminated() {
        return (false, None, None);
      }
      let outer_refused = s.hook_child_creation_refused.remove(&user_key);
      (outer_refused, s.user_guardian_last_sender.clone(), Some(s.guardian_strategy.clone()))
    });
    let Some(strategy) = strategy else {
      return;
    };
    let catcher = self.failure_catcher();
    let siblings = self.top_level_actors();
    let mut stack = BehaviorStack::new();
    let mut local = super::actor_cell::CellLocalState::new((CapacityLimit::Unlimited, CapacityLimit::Unlimited));
    let frame = self.enter_frame(&user);
    let hook_sender = recorded_sender.unwrap_or_else(|| self.dead_letters());
    let outcome = {
      let mut context = ActorContext::new(&user, hook_sender, self, &mut stack, &mut local);
      match catcher {
        | Some(catcher) => catcher.run(&mut || strategy.handle_child_terminated(&mut context, child, &siblings)),
        | None => {
          strategy.handle_child_terminated(&mut context, child, &siblings);
          RunOutcome::Completed
        },
      }
    };
    drop(frame);
    let refused = self.inner.with(|s| {
      let refused = s.hook_child_creation_refused.remove(&user_key);
      if outer_refused {
        s.hook_child_creation_refused.insert(user_key);
      }
      refused
    });
    let (cause_name, message, cause_payload) = match outcome {
      | RunOutcome::Failed { message, cause_type, payload } => {
        (cause_type, message, payload.map(ErrorCause::from_payload))
      },
      | RunOutcome::Completed if refused => {
        (HANDLE_CHILD_TERMINATED_FAILED_CAUSE, Some(TERMINATED_MESSAGE.to_string()), None)
      },
      | RunOutcome::Completed => return,
    };
    self.publish_cell_failure(
      &user,
      HANDLE_CHILD_TERMINATED_FAILED_CAUSE,
      Some(HANDLE_CHILD_TERMINATED_FAILED_MESSAGE),
      cause_payload.clone(),
    );
    self.guardian_failed(&user, cause_name, message.as_deref(), cause_payload);
  }

  /// Runs `postStop` on the behaviour of `cell`, publishing an error when it
  /// throws.
  fn run_post_stop(&self, cell: &mut ActorCell, sender: Option<ActorRef>) {
    let self_ref = cell.self_ref();
    let hook_sender = sender.unwrap_or_else(|| self.dead_letters());
    let mut stack = BehaviorStack::new();
    let mut local = cell.take_local_state();
    local.cancel_all_timers();
    let frame = cell.enter_hook_frame();
    let catcher = self.failure_catcher();
    let ran = {
      let mut context = ActorContext::new(&self_ref, hook_sender, self, &mut stack, &mut local);
      run_actor_hook(catcher, false, || cell.post_stop_with_context(&mut context))
    };
    if let HookOutcome::Failed { message, cause_type, cause, .. } = ran {
      self.publish_cell_failure(&self_ref, cause_type, message.as_deref(), cause);
    }
    local.reset_incarnation();
    cell.restore_local_state(local);
    drop(frame);
  }

  /// Returns a number that tells one delivery apart from every other.
  pub(crate) fn next_delivery_id(&self) -> u64 {
    #[cfg(target_has_atomic = "64")]
    {
      self.next_delivery.fetch_add(1, Ordering::Relaxed) + 1
    }
    #[cfg(not(target_has_atomic = "64"))]
    {
      self.next_delivery.next() + 1
    }
  }

  /// Publishes every envelope in `envelopes` as a dead letter for
  /// `recipient`, preserving each envelope's original sender.
  fn publish_envelopes_to_dead_letters(&self, envelopes: impl IntoIterator<Item = Envelope>, recipient: &ActorRef) {
    for envelope in envelopes {
      let (message, sender) = envelope.into_message();
      self.publish_dead_letter(message, sender, recipient);
    }
  }

  /// Publishes what the stopped `recipient` leaves, as
  /// [`publish_envelopes_to_dead_letters`](Self::publish_envelopes_to_dead_letters)
  /// does, and goes on after a panic.
  ///
  /// The dead letters ask an envelope for its type, and a user's may panic.
  /// Pekko's type test cannot throw (`ActorRef.scala:681-692`), so the letters
  /// behind it always arrive, and the stop always tells the parent and the
  /// watchers (`FaultHandling.scala:247-273`). Here only the envelope that
  /// panicked is lost, and the system logs it. Without a failure catcher the
  /// panic unwinds.
  fn leave_to_dead_letters(&self, envelopes: impl IntoIterator<Item = Envelope>, recipient: &ActorRef) {
    let Some(catcher) = self.failure_catcher() else {
      return self.publish_envelopes_to_dead_letters(envelopes, recipient);
    };
    for envelope in envelopes {
      let mut envelope = Some(envelope);
      let outcome = catcher.run(&mut || self.publish_envelopes_to_dead_letters(envelope.take(), recipient));
      self.report_uncaught_error(outcome, catcher);
    }
  }

  /// Applies `mailbox_capacity` to a returning stash against `queued_backlog`.
  fn split_stash_overflow(
    capacities: (CapacityLimit, CapacityLimit),
    stash: Vec<(u64, Envelope)>,
    queued_backlog: usize,
  ) -> (Vec<Envelope>, Vec<Envelope>) {
    let (mailbox_capacity, _) = capacities;
    let room = mailbox_capacity.bound().map(|bound| bound.saturating_sub(queued_backlog)).unwrap_or(usize::MAX);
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
      return;
    };
    let backlog = mailbox.number_of_messages();
    let stash = cell.take_stash();
    let (overflow, remaining) = Self::split_stash_overflow(cell.capacities(), stash, backlog);
    self.leave_to_dead_letters(overflow, &target);
    // The stash goes back to the queue before the actor leaves it, as
    // `Stash.postStop` does (`Stash.scala:99-101`). The queue of a balancing
    // team keeps it for the others; any other queue ends as dead letters here.
    let remaining =
      if mailbox.has_team() { Mailbox::send_first(&mailbox, remaining).err().unwrap_or_default() } else { remaining };
    let drain = mailbox.close();
    let runs = self.manual.take_runs_of(&mailbox);
    drop(runs);
    drop(drain.cell);
    for message in drain.system {
      self.route_drained_system_message(message, target.clone());
    }
    self.leave_to_dead_letters(remaining, &target);
    if mailbox.is_logger_queue() {
      let log_level = self.inner.with(|s| s.event_stream.clone()).and_then(|stream| stream.log_level());
      let sink = self.event_sink();
      LoggerQueue::flush_envelopes(drain.messages, log_level, sink.as_deref());
    } else {
      self.leave_to_dead_letters(drain.messages, &target);
    }
    Self::wake_teammate(&mailbox);
  }

  /// Returns `stash` to the front of `owner`'s mailbox queue.
  pub(crate) fn unstash_envelopes(
    &self,
    owner: &ActorRef,
    death_watch: &mut DeathWatch,
    capacities: (CapacityLimit, CapacityLimit),
    stash: Vec<(u64, Envelope)>,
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
    let (overflow, remaining) = Self::split_stash_overflow(capacities, stash, backlog);
    count_refusals(&overflow);
    self.publish_envelopes_to_dead_letters(overflow, owner);
    let refused = match &mailbox {
      | Some(mailbox) => Mailbox::send_first(mailbox, remaining).err().unwrap_or_default(),
      | None => remaining,
    };
    count_refusals(&refused);
    self.publish_envelopes_to_dead_letters(refused, owner);

    let Some(mailbox) = mailbox.filter(|mailbox| !mailbox.is_closed()) else {
      return;
    };
    // Pekko's StashSupport.enqueueFirst calls terminatedQueuedFor even after an overflow.
    for (key, count) in queued_terminations {
      if count == 0 {
        if mailbox.has_bounded_deque() {
          death_watch.retain_uncounted(key, &mut None);
        }
      } else {
        self.record_queued_notice(death_watch, &mailbox, key, &mut None);
      }
    }
  }

  /// Returns `cell`'s stash to the front of its mailbox queue.
  fn unstash_cell(&self, cell: &mut ActorCell) {
    let owner = cell.self_ref();
    let capacities = cell.capacities();
    let stash = cell.take_stash();
    self.unstash_envelopes(&owner, cell.death_watch_mut(), capacities, stash);
  }

  /// Sends the replies that `cell` deferred when it stopped.
  fn flush_deferred_replies(cell: &mut ActorCell) {
    let ready = cell.take_deferred_replies();
    // The reply mirrors `future pipeTo replyTo` inside the actor, whose
    // sender is the actor's implicit `self` (`actor/Actor.scala` L518,
    // `pattern/PipeToSupport.scala` L31): the recipient sees the stopped
    // actor as `sender()`.
    let sender = cell.self_ref();
    for DeferredReply { reply_to, message } in ready {
      reply_to.send_message(message, sender.clone());
    }
  }

  /// Clears every watch the cell `cell` holds as a watcher.
  fn unwatch_watched_actors(&self, cell: &mut ActorCell) {
    let watcher = cell.self_ref();
    let notices = cell.death_watch_mut().take_terminated_notices();
    self.subtract_queued_notices(notices.values().filter(|notice| notice.is_queued()).count());
    for (watchee, _) in cell.death_watch_mut().take_watching() {
      let target_ref = watchee.clone();
      self.send_system_message(&target_ref, SystemMessage::Unwatch { watchee, watcher: watcher.clone() });
    }
    drop(notices);
  }

  /// Sends one `Unwatch` to each target that either watch API holds for a watcher,
  /// as a `FunctionRef` that stops does (`ActorRef.scala:899-922`).
  pub(super) fn release_non_cell_watches(&self, ordinary: Vec<NonCellWatch>, functions: Vec<(ActorRef, ActorRef)>) {
    let mut released = BTreeSet::new();
    let ordinary = ordinary.into_iter().map(|watch| (watch.watcher, watch.watchee));
    for (watcher, watchee) in ordinary.chain(functions) {
      if released.insert((watcher.watch_key(), watchee.watch_key())) {
        let target = watchee.clone();
        self.send_system_message(&target, SystemMessage::Unwatch { watchee, watcher });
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
      s.lifecycle.begin_callbacks(context);
      true
    });
    if !owns_queue {
      return;
    }
    let _wake = WakeWaiters { shared: self };
    let mut owed = false;
    let outcome = execution_host::catch_unwind(|| {
      let mut driver = TerminationCallbackDriver { shared: self, owed: &mut owed, armed: true };
      let catcher = self.failure_catcher();
      while let Some((target, callbacks)) = self.inner.with(|s| {
        let next = s.termination_callback_queue.pop_front();
        if next.is_none() {
          s.driving_termination_callbacks = false;
          *driver.owed |= s.lifecycle.finish_callbacks();
        }
        next
      }) {
        for callback in &callbacks {
          let Some(function) = callback.with(Option::take) else {
            continue;
          };
          let loan = TerminationCallbackLoan { slot: callback, function: Some(function) };
          let Some(function) = loan.function.as_ref() else {
            continue;
          };
          match catcher {
            | Some(catcher) => {
              if let RunOutcome::Failed { message, cause_type, payload } = catcher.run(&mut || function(&target)) {
                self.report_termination_callback_failure(message, cause_type, payload, catcher);
              }
            },
            | None => function(&target),
          }
        }
      }
      driver.armed = false;
    });
    match outcome {
      | Ok(()) => {
        // A settle another context gave up while the callbacks ran may follow
        // the change that lets the end move on; nobody else settles for it
        // (#2336).
        if owed {
          self.settle_after_run();
        }
      },
      | Err(payload) => {
        // The first unwind has been caught by the execution host; settle any
        // owed end outside `Drop` and suppress any panic it throws so the
        // caller still receives the first panic without a double-panic abort
        // (#2336).
        if owed {
          execution_host::ignore_unwind(|| self.settle_after_run());
        }
        execution_host::resume_panic(payload);
      },
    }
  }

  /// Returns the effective execution context ID, preferring the execution host
  /// and falling back to the shard boundary's reentry context ID (matching
  /// `GatedExecutor::declared_context`).
  pub(crate) fn effective_context_id(&self) -> Option<usize> {
    execution_host::context_id().or_else(|| self.boundary_reentry_context_id()).filter(|context| *context != usize::MAX)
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
    let catcher = self.failure_catcher();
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
    if self.is_user_guardian(watcher) {
      if let Err(error) = self.watch_as_user_guardian(target, None) {
        let error = ActorError::from(error);
        let message = error.to_string();
        self.guardian_failed(watcher, error.cause_type(), Some(&message), Some(ErrorCause::from_actor_error(error)));
      }
      return;
    }
    let registered = self.inner.with(|s| {
      if self.is_stopped_own_function(s, watcher)
        || s
          .non_cell_watching
          .iter()
          .any(|entry| &entry.watcher == watcher && Self::same_watch_target(&entry.watchee, target))
      {
        return false;
      }
      s.non_cell_watching.push(NonCellWatch { watcher: watcher.clone(), watchee: target.clone(), message: None });
      true
    });
    if registered {
      self.send_system_message(target, SystemMessage::Watch { watchee: target.clone(), watcher: watcher.clone() });
    }
  }

  /// Returns whether `target` is one of this executor's three guardians and
  /// its watchers have not been told yet.
  pub(super) fn is_untold_guardian(&self, target: &ActorRef) -> bool {
    self.inner.with(|s| {
      [
        (self.user_guardian(), s.lifecycle.is_told(Guardian::User) || self.has_provided_user_guardian()),
        (&self.system_guardian, s.lifecycle.is_told(Guardian::System)),
        (&self.root_guardian, s.lifecycle.is_told(Guardian::Root)),
      ]
      .iter()
      .any(|(guardian, told)| !*told && Self::same_watch_target(target, guardian))
    })
  }

  /// Tells `guardian` to its watchers at the point its branch has finished.
  /// The first call tells the watchers and a later one does nothing.
  fn tell_guardian(&self, guardian: &ActorRef) {
    let already_told = self.inner.with(|s| {
      let told = if guardian == self.user_guardian() {
        Some(Guardian::User)
      } else if guardian == &self.system_guardian {
        Some(Guardian::System)
      } else if guardian == &self.root_guardian {
        Some(Guardian::Root)
      } else {
        None
      };
      told.is_some_and(|guardian| s.lifecycle.mark_told(guardian))
    });
    // A provided guardian is a cell, which told its watchers as it ended.
    if already_told || (self.has_provided_user_guardian() && guardian == self.user_guardian()) {
      return;
    }
    self.notify_non_cell_watchers(guardian, true, false);
    self.run_termination_callbacks(guardian);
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
    if self.is_user_guardian(watcher) {
      self.unwatch_as_user_guardian(target);
      return;
    }
    let (dropped, still_watched) = self.inner.with(|s| {
      let mut kept = Vec::with_capacity(s.non_cell_watching.len());
      let mut dropped = Vec::new();
      for entry in mem::take(&mut s.non_cell_watching) {
        if &entry.watcher == watcher && Self::same_watch_target(&entry.watchee, target) {
          dropped.push(entry);
        } else {
          kept.push(entry);
        }
      }
      s.non_cell_watching = kept;
      let still_watched =
        s.function_watching.iter().any(|(held, watched)| held == watcher && Self::same_watch_target(watched, target));
      (dropped, still_watched)
    });
    drop(dropped);
    if !still_watched {
      self.send_system_message(target, SystemMessage::Unwatch { watchee: target.clone(), watcher: watcher.clone() });
    }
  }

  /// Runs every mailbox that has work, and delivers every envelope that is
  /// waiting at the boundary, until nothing is left or a task of the wheel has
  /// come due, which the caller runs without the system's permit.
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
    pop: impl Fn(&Arc<ManualExecutor<ActorCell>>) -> Option<ReadyTask<ActorCell>>,
    stops: impl Fn() -> bool,
  ) {
    while !stops() {
      let polled = self.take_one_from_boundary();
      // With no work left, the end of the system moves on; a stage it
      // starts can give the drive more work.
      let next = pop(&self.manual).or_else(|| {
        self.advance_termination();
        pop(&self.manual)
      });
      let Some(task) = next else {
        if polled {
          continue;
        }
        return;
      };
      self.run_task(task, None);
      if self.has_unsubscriber_debug() {
        return;
      }
    }
  }

  /// Takes the next unsubscriber debug event waiting to be published, if one is waiting.
  pub(crate) fn take_unsubscriber_debug(&self) -> Option<PendingUnsubscriberDebug> {
    if !self.has_unsubscriber_debug() {
      return None;
    }
    let in_motion = self.enter_deferred_completion();
    let next = self.inner.with(|s| {
      let next = s.pending_unsubscriber_debug.pop_front();
      self.unsubscriber_debug_waiting.store(!s.pending_unsubscriber_debug.is_empty(), Ordering::Release);
      next
    });
    next.map(|pending| PendingUnsubscriberDebug { in_motion: Some(in_motion), ..pending })
  }

  /// Returns whether an unsubscriber debug event waits to be published.
  fn has_unsubscriber_debug(&self) -> bool {
    self.unsubscriber_debug_waiting.load(Ordering::Acquire)
  }

  /// Completes the debug publication of `unsubscriber`.
  fn complete_debug(&self, unsubscriber: &ActorRef) {
    // The lane stays open while the watch change is decided, so a death that
    // arrives meanwhile is held rather than handed over before the change.
    let follow_up = self.inner.with(|s| {
      s.debug_lanes.iter().find(|lane| &lane.follow_up.unsubscriber == unsubscriber).map(|lane| lane.follow_up.clone())
    });
    let Some(follow_up) = follow_up else {
      return;
    };
    if !self.is_terminated() {
      let subscribed = follow_up.bus.has_subscriptions(&follow_up.subscriber);
      if follow_up.register {
        if subscribed && !self.holds_death_of(&follow_up.unsubscriber, &follow_up.subscriber) {
          self.watch(&follow_up.unsubscriber, &follow_up.subscriber);
        }
      } else if !subscribed {
        self.unwatch(&follow_up.unsubscriber, &follow_up.subscriber);
      }
    }
    drop(follow_up);
    let lane = self.inner.with(|s| {
      s.debug_lanes
        .iter()
        .position(|lane| &lane.follow_up.unsubscriber == unsubscriber)
        .map(|pos| s.debug_lanes.remove(pos))
    });
    let Some(lane) = lane else {
      return;
    };
    let unsubscriber = lane.follow_up.unsubscriber.clone();
    for envelope in lane.waiting.into_iter().rev() {
      self.manual.prepend(ManualTask::Envelope(envelope));
    }
    self.release_deaths_when_idle(&unsubscriber);
  }

  /// Records the subscription table whose notices `unsubscriber` takes.
  ///
  /// The stream records its own unsubscriber when it creates it, before any
  /// watch exists; an unsubscriber handed to `init_unsubscriber` is recorded
  /// when the executor takes its first notice.
  pub(crate) fn record_unsubscriber(&self, unsubscriber: &ActorRef, bus: &EventStreamBusWeak) {
    self.inner.with(|s| {
      if !s.unsubscriber_deaths.iter().any(|deaths| &deaths.unsubscriber == unsubscriber) {
        s.unsubscriber_deaths.push(UnsubscriberDeaths {
          unsubscriber: unsubscriber.clone(),
          bus: bus.clone(),
          held: Vec::new(),
          releasing: false,
        });
      }
    });
  }

  /// Returns whether `unsubscriber` has a `Terminated` of `subscriber` waiting.
  fn holds_death_of(&self, unsubscriber: &ActorRef, subscriber: &ActorRef) -> bool {
    self.inner.with(|s| {
      s.unsubscriber_deaths.iter().filter(|deaths| &deaths.unsubscriber == unsubscriber).any(|deaths| {
        deaths.held.iter().any(|(message, _)| {
          message.downcast_ref::<Terminated>().is_some_and(|terminated| terminated.target() == subscriber)
        })
      })
    })
  }

  /// Returns whether the unsubscriber of `deaths` is busy with notices sent
  /// before now: a debug publication of it is open, or its stream has posted
  /// a notice the executor has not handled yet.
  ///
  /// Read under the executor's state lock, so a death from another system's
  /// executor, which holds no permit of this one, is held or handed over in
  /// the same step as this decision, never between it and a release. The
  /// table's own lock is a leaf: nothing takes the executor's lock under it.
  fn busy_in(lanes: &[DebugLane], deaths: &UnsubscriberDeaths) -> (bool, Option<EventStreamBus>) {
    let lane_open = lanes.iter().any(|lane| lane.follow_up.unsubscriber == deaths.unsubscriber);
    let bus = deaths.bus.upgrade();
    let in_flight = bus.as_ref().map_or(0, EventStreamBus::notices_in_flight);
    (lane_open || in_flight > 0, bus)
  }

  /// Sends a `Terminated` to a watcher without a cell, unless the watcher is
  /// an unsubscriber still busy with notices sent before the death: then the
  /// notice waits until they are handled. A second death of the same target
  /// held behind the first is dropped, as an actor is told of a death once.
  pub(super) fn send_terminated_to_non_cell(&self, watcher: &ActorRef, message: Message, sender: ActorRef) {
    let death = (message, sender);
    // The death that is not kept and the table are returned and dropped
    // after the lock is released.
    let (unheld, repeated, bus) = self.inner.with(|s| {
      let lanes = &s.debug_lanes;
      let Some(deaths) = s.unsubscriber_deaths.iter_mut().find(|deaths| &deaths.unsubscriber == watcher) else {
        return (Some(death), None, None);
      };
      let (busy, bus) = Self::busy_in(lanes, deaths);
      // Deaths held, or one a release is handing over now, go first.
      if !busy && deaths.held.is_empty() && !deaths.releasing {
        return (Some(death), None, bus);
      }
      let target = death.0.downcast_ref::<Terminated>().map(Terminated::target);
      let repeated =
        deaths.held.iter().any(|(held, _)| held.downcast_ref::<Terminated>().map(Terminated::target) == target);
      if repeated {
        return (None, Some(death), bus);
      }
      deaths.held.push(death);
      (None, None, bus)
    });
    drop((repeated, bus));
    match unheld {
      | Some((message, sender)) => watcher.send_message(message, sender),
      | None => self.release_deaths_when_idle(watcher),
    }
  }

  /// Hands the held `Terminated` notices of `unsubscriber` over, in the order
  /// they arrived, once it is busy with no earlier notice. They go to the
  /// unsubscriber at once, so no death waits between the hold and its handler
  /// where a later Register could watch the stopped subscriber again.
  ///
  /// One driver at a time hands them over: a driver that finds another one
  /// releasing leaves the deaths to it. Each death leaves the table only as
  /// it is handed over, and when a handler unwinds, the rest stay held and
  /// the next driver hands them over.
  fn release_deaths_when_idle(&self, unsubscriber: &ActorRef) {
    let mut resume: Option<DeathReleaseGuard<'_>> = None;
    loop {
      let owns = resume.is_some();
      let (next, bus) = self.inner.with(|s| {
        let lanes = &s.debug_lanes;
        let Some(deaths) = s.unsubscriber_deaths.iter_mut().find(|deaths| &deaths.unsubscriber == unsubscriber) else {
          return (None, None);
        };
        if deaths.releasing && !owns {
          return (None, None);
        }
        let (busy, bus) = Self::busy_in(lanes, deaths);
        if busy || deaths.held.is_empty() {
          deaths.releasing = false;
          return (None, bus);
        }
        deaths.releasing = true;
        (Some(deaths.held.remove(0)), bus)
      });
      drop(bus);
      let Some((message, sender)) = next else {
        break;
      };
      resume.get_or_insert_with(|| DeathReleaseGuard { shared: self, unsubscriber: Some(unsubscriber.clone()) });
      unsubscriber.send_message(message, sender);
    }
    if let Some(mut resume) = resume {
      resume.unsubscriber = None;
    }
  }

  /// Hands at most one normal message to an actor, or delivers at most one
  /// envelope from the boundary, and returns whether it did.
  pub(crate) fn run_one(&self) -> bool {
    self.fire_due_timers();
    self.take_one_from_boundary();
    self.run_one_ready()
  }

  /// Tries the work that is already waiting without firing timers or polling.
  pub(crate) fn run_one_without_poll(&self) -> bool {
    self.run_one_ready()
  }

  fn run_one_ready(&self) -> bool {
    while let Some(task) = ManualExecutor::pop(&self.manual) {
      if self.run_task(task, Some(Throughput::new(1))) {
        return true;
      }
      if self.has_unsubscriber_debug() {
        return false;
      }
    }
    false
  }

  /// Moves the next envelope from the boundary into the list of work, and
  /// returns whether there was one.
  ///
  /// The callers do this one at a time, so that the envelopes enter the list
  /// in the order in which they left the boundary. Each waits for its turn
  /// without a limit, so a turn ends before anything outside the system is
  /// called. The executor that is offered the ticket, the subscribers that
  /// hear of its refusal, the signal that wakes a waiting caller and the `Drop`
  /// of an envelope the closed list refuses may each wait for a thread that
  /// waits for its turn (#2628).
  fn take_one_from_boundary(&self) -> bool {
    let queued = {
      let _turn = self.await_boundary_turn();
      self.boundary.poll().map(|envelope| self.manual.queue_envelope(envelope))
    };
    let Some(queued) = queued else {
      return false;
    };
    drop(self.manual.follow_up(queued, None));
    true
  }

  /// Waits until no other context reads the boundary.
  fn await_boundary_turn(&self) -> BoundaryPollGuard<'_> {
    loop {
      if let Some(turn) = self.try_boundary_turn() {
        return turn;
      }
      hint::spin_loop();
    }
  }

  /// Names the calling context in `boundary_poll_owner`, where 0 is nobody.
  fn boundary_poller_key(&self) -> usize {
    self.effective_context_key().saturating_add(1)
  }

  /// Lets this context alone take envelopes from the boundary until it drops the
  /// guard. Returns `None` while another context does. A context that already
  /// has its turn goes on with it, or it would wait for itself.
  fn try_boundary_turn(&self) -> Option<BoundaryPollGuard<'_>> {
    let owner = self.boundary_poller_key();
    match self.boundary_poll_owner.compare_exchange(0, owner, Ordering::Acquire, Ordering::Relaxed) {
      | Err(current) if current != owner => None,
      | entered => Some(BoundaryPollGuard { owner: &self.boundary_poll_owner, outermost: entered.is_ok() }),
    }
  }

  /// Hands the envelopes waiting at the boundary to the pool once the end
  /// of the system has been requested, so a pool thread delivers them.
  ///
  /// What the library sends to a guardian or a subscription goes to the pool
  /// at once (`deliver_on_pool`, #2395), as does the `TerminationHookDone` a
  /// hook answers to `/system`. Only an
  /// envelope that a caller's own transport posts straight to the boundary
  /// waits there on a system with a pool, and the end may still wait for it,
  /// while Pekko's dispatcher threads complete `terminate`
  /// (`ActorSystem.scala:1120-1148`, #2337). A pool thread hands such an
  /// envelope over where a run or a drain of the internal tasks returns, so
  /// one posted while the pool has nothing to run waits for the next such
  /// return or for a caller's drive. A default executor that runs the
  /// work on the thread that hands it over leaves the boundary to the
  /// caller's drive, as it leaves the internal tasks (#1229).
  ///
  /// Every ticket comes here, so it reads the attention first and takes no
  /// lock while nobody has asked for the end (#94). A request made after that
  /// read hands the boundary over itself, where the internal task it hands
  /// the pool has been drained (`run_end_attention.qnt`).
  fn hand_boundary_to_pool(&self) {
    if !self.settle_attention.needs_settle() {
      return;
    }
    let Some(pool) = self.manual.pool() else {
      return;
    };
    if pool.is_default_handing_on_current_context() {
      return;
    }
    let ending = self.inner.with(|s| s.lifecycle.is_end_requested() || s.lifecycle.end().is_some());
    if !ending {
      return;
    }
    const BOUNDARY_HANDOFF_BATCH: usize = 64;
    let mut handed = 0usize;
    let mut empty_polls = 0usize;
    while handed < BOUNDARY_HANDOFF_BATCH && empty_polls < BOUNDARY_HANDOFF_BATCH && self.boundary.has_pending() {
      if self.take_one_from_boundary() {
        handed += 1;
        empty_polls = 0;
      } else {
        empty_polls += 1;
        hint::spin_loop();
      }
    }
    // Yield the worker after one finite batch so a 1-worker pool can run the
    // submitted tickets, scheduling a follow-up ticket if more envelopes wait.
    if self.boundary.has_pending() {
      self.internal_task_executor.execute(Box::new(|| {}));
    }
  }

  /// Lets a thread of the pool drive the end of the system, as Pekko's
  /// dispatcher threads complete `terminate`: no further run or call into the
  /// system has to follow (#2317, #2543). An executor that runs the task
  /// inline leaves it to the caller's drive (#1229), and without a pool that
  /// drive is all there is.
  fn hand_end_to_pool(&self) {
    if self.manual.pool().is_some() {
      self.internal_task_executor.execute(Box::new(|| {}));
    }
  }

  /// Lets the end of the system go on, once a place in the count of the live work
  /// that a stage of it may have waited for has been given back outside every run.
  ///
  /// A run goes on with the end where it returns, and whoever drives the end
  /// looks again by itself. Any other context leaves an empty internal task.
  /// Behind that, a thread of the pool goes on with the end, or the caller that
  /// drives the system by hand.
  pub(crate) fn hand_end_on(&self) {
    if self.is_terminated() || !self.settle_attention.needs_settle() {
      return;
    }
    let context = self.effective_context_id();
    let goes_on_itself = self.inner.with(|s| s.has_run_frame(context) || s.lifecycle.is_driven_by(context));
    if !goes_on_itself {
      self.internal_task_executor.execute(Box::new(|| {}));
    }
  }

  /// Runs one piece of work and returns whether it handed a normal message to
  /// an actor or delivered an envelope.
  pub(super) fn run_task(&self, taken: ReadyTask<ActorCell>, budget: Option<Throughput>) -> bool {
    let fatal = FatalOnUnwind::delivery(self);
    let (task, turn) = taken;
    let (share, task) = task.into_parts();
    let Some(mut in_run) = InRunGuard::try_enter(self) else {
      drop(share);
      // The system has closed, and its close did not find the task in the list.
      match task {
        | ManualTask::Envelope(envelope) if self.delivers_on_pool() => self.route_to_dead_letters(envelope),
        | task => drop(task),
      }
      fatal.disarm();
      return false;
    };
    let delivered = self.run_in_frame(task, budget);
    let turn_ready = turn.is_some_and(Turn::finish);
    let run_ready = in_run.leave();
    // The work is done, and the settles below decide by what is left.
    drop(share);
    self.finish_requested_fatal_shutdown();
    fatal.disarm();
    // The end moves on outside the delivery's guard: a panic in a stage's
    // own work, such as a watcher a guardian tells, is not a delivery that
    // escaped, and the stage's guard marks it as the drive of the end does.
    self.settle_termination();
    if (turn_ready || run_ready) && !self.is_terminated() {
      self.manual.notify();
    }
    delivered
  }

  /// Runs the piece of work a ticket of the pool took, in the run frame
  /// `in_run` the ticket has entered, and leaves the frame.
  ///
  /// The ticket settles once this returns
  /// ([`Executor::run_pooled_ticket`]), so the work does not settle by
  /// itself as [`run_task`](Self::run_task) does. A delivery that unwinds,
  /// or the hand-over of a failure that waited for this run, marks the
  /// system fatal while the frame still counts, so no other context closes
  /// the system before the mark is complete.
  pub(super) fn run_ticket_task(&self, mut in_run: InRunGuard<'_>, (task, turn): ReadyTask<ActorCell>) {
    let (share, task) = task.into_parts();
    let fatal = FatalOnUnwind::delivery(self);
    self.run_in_frame(task, None);
    let turn_ready = turn.is_some_and(Turn::finish);
    let run_ready = in_run.leave();
    drop(share);
    fatal.disarm();
    if (turn_ready || run_ready) && !self.is_terminated() {
      self.manual.notify();
    }
  }

  /// Runs `task` in the run frame the caller has entered, and returns whether
  /// it handed a normal message to an actor or delivered an envelope.
  fn run_in_frame(&self, task: ManualTask<ActorCell>, budget: Option<Throughput>) -> bool {
    match task {
      | ManualTask::Envelope(envelope) => match envelope.into_parts() {
        | (Some(recipient), message, sender) => self.deliver(recipient, message, sender, budget),
        | (None, _, _) => false,
      },
      | ManualTask::Run(run) => self.run_mailbox(run, budget),
      | ManualTask::UserGuardianFailure { failure, table_parent, .. } => {
        self.decide_user_failure(*failure, table_parent.as_ref());
        false
      },
      | ManualTask::UserGuardianSupervise(child) => {
        let guardian = self.user_guardian().clone();
        self.supervise_attached(&guardian, &child);
        false
      },
      | ManualTask::SystemGuardianSupervise(child) => {
        let guardian = self.system_guardian.clone();
        self.supervise_attached(&guardian, &child);
        false
      },
      | ManualTask::ResumeDebug(work) => {
        self.inner.with(|s| {
          s.pending_unsubscriber_debug.push_back(work);
          self.unsubscriber_debug_waiting.store(true, Ordering::Release);
        });
        false
      },
      | ManualTask::CompleteDebug(unsubscriber) => {
        self.complete_debug(&unsubscriber);
        false
      },
      | ManualTask::ReleaseDeaths(unsubscriber) => {
        self.release_deaths_when_idle(&unsubscriber);
        false
      },
    }
  }

  /// Does what the end of a run owes: a requested fatal shutdown once the
  /// actor is back in its mailbox, and the next stages of the end.
  fn settle_after_run(&self) {
    self.finish_requested_fatal_shutdown();
    self.settle_termination();
  }

  /// Drives a requested fatal shutdown once no actor's cell is out.
  fn finish_requested_fatal_shutdown(&self) {
    if !self.settle_attention.needs_settle() {
      return;
    }
    let context = self.effective_context_id();
    let fatal_shutdown = self
      .inner
      .with(|s| s.settle_decision_from(context, false, false) == TerminationSettleDecision::DriveFatalShutdown);
    if fatal_shutdown {
      self.finish_fatal_termination();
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
    cell.set_failed_message(None);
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
    if let Some((outcome, death_pact, failed_message)) = self.receive_message(cell, mailbox, message, kind, sender) {
      self.handle_receive_outcome(cell, mailbox, outcome, death_pact, failed_message);
    }
    self.receive_timeout_end(cell, arrived_type, timeout_begun);
    self.fire_due_timers();
    Next::Continue
  }

  /// Tells the parent of `cell` when handling a message failed, and leaves
  /// `failed_message` for the restart.
  fn handle_receive_outcome(
    &self,
    cell: &mut ActorCell,
    mailbox: &Mailbox<ActorCell>,
    outcome: HookOutcome,
    death_pact: Option<DeathPactException>,
    failed_message: FailedMessage,
  ) {
    let HookOutcome::Failed { message, cause_type, cause, .. } = outcome else {
      return;
    };
    cell.set_failed_message(Some(failed_message));
    // A stop after a reply, which the message asked for before it failed,
    // wins: its `Terminate` is queued, and no decision applies.
    if cell.has_deferred_replies() {
      return;
    }
    let (kind, cause_name, message, cause_type, cause_payload) = match death_pact {
      | Some(exception) => (
        FailureKind::DeathPact,
        DEATH_PACT_CAUSE,
        Some(String::from(exception.message())),
        any::type_name::<DeathPactException>(),
        Some(ErrorCause::from_payload(Box::new(exception))),
      ),
      | None => (FailureKind::MessageHandling, cause_type, message, cause_type, cause),
    };
    let failure = Failure {
      child: cell.self_ref(),
      kind,
      cause_name,
      message,
      cause_type,
      cause_payload,
      original_actor: None,
      initialization_path: None,
      restart_cause: None,
      escalation: false,
    };
    self.handle_invoke_failure(cell, mailbox, failure, &[]);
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
  ) -> Option<(HookOutcome, Option<DeathPactException>, FailedMessage)> {
    if kind == MessageKind::TimerTick {
      let opened = cell.intercept_timer_msg(TimerSchedulerImpl::extract_timer_msg(&message)?)?;
      if opened.is_auto_received() {
        return self.auto_receive_message(cell, mailbox, opened, Some(message), sender);
      }
      message = opened;
    } else if kind == MessageKind::AutoReceived {
      return self.auto_receive_message(cell, mailbox, message, None, sender);
    }
    Some(cell.receive(self, message, None, sender, self.failure_catcher()))
  }

  /// Handles a message that the cell receives itself (Pekko's
  /// `ActorCell.autoReceiveMessage`), and returns what
  /// [`receive_message`](Self::receive_message) does.
  ///
  /// `timer_msg` is the envelope of the timer that brought `message`. The log
  /// then names the actor itself as the sender, but the envelope stays the
  /// current message, and an `Identify` is answered to its sender
  /// (`Timers.scala:55-56`).
  fn auto_receive_message(
    &self,
    cell: &mut ActorCell,
    mailbox: &Mailbox<ActorCell>,
    message: Message,
    timer_msg: Option<Message>,
    sender: ActorRef,
  ) -> Option<(HookOutcome, Option<DeathPactException>, FailedMessage)> {
    let from_itself = timer_msg.is_some().then(|| cell.self_ref());
    self.publish_auto_receive(cell, &message, from_itself.as_ref().unwrap_or(&sender));
    if message.is::<Terminated>() {
      let (message, current) = self.prepare_terminated_message(cell, message, timer_msg)?;
      return Some(cell.receive(self, message, current, sender, self.failure_catcher()));
    }
    if let Some(identify) = message.downcast_ref::<Identify>() {
      let outcome = Self::invoke_identify(cell, identify, &sender, self.failure_catcher());
      return Some((outcome, None, FailedMessage::new(sender, timer_msg.unwrap_or(message))));
    }
    if message.is::<PoisonPill>() {
      mailbox.system_enqueue(SystemMessage::Terminate).ok();
    } else if message.is::<Kill>() {
      self.invoke_kill(cell, mailbox, FailedMessage::new(sender, timer_msg.unwrap_or(message)));
    }
    None
  }

  /// Takes the snapshot `cell`'s instance publishes for a test's read,
  /// under the catcher when one is set; a snapshot that panics reads as
  /// none.
  #[cfg(feature = "test-support")]
  fn caught_probe_snapshot(&self, cell: &ActorCell) -> Option<Box<dyn Any + Send + Sync>> {
    match self.failure_catcher() {
      | Some(catcher) => {
        let mut taken = None;
        match catcher.run(&mut || taken = cell.probe_snapshot()) {
          | RunOutcome::Completed => taken,
          | RunOutcome::Failed { .. } => None,
        }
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
      cause_type: any::type_name::<ActorKilledException>(),
      cause_payload: Some(ErrorCause::from_payload(Box::new(ActorKilledException::new(ACTOR_KILLED_MESSAGE)))),
      original_actor: None,
      initialization_path: None,
      restart_cause: None,
      escalation: false,
    };
    self.handle_invoke_failure(cell, mailbox, failure, &[]);
  }

  fn invoke_identify(
    cell: &ActorCell,
    identify: &Identify,
    sender: &ActorRef,
    catcher: Option<&dyn FailureCatcher>,
  ) -> HookOutcome {
    // Pekko's `autoReceiveMessage` answers `Identify` before the
    // behaviour sees it, and `NotInfluenceReceiveTimeout` keeps the
    // deadline as it was.
    let _frame = CellFrame::enter(cell.activity());
    let target = cell.self_ref();
    let mut identity =
      Some(Message::new(ActorIdentity::from_message(identify.message_id().clone(), Some(target.clone()))));
    run_actor_hook(catcher, false, || {
      if let Some(identity) = identity.take() {
        sender.send_message(identity, target.clone());
      }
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
    let notice = cell.death_watch_mut().take_terminated(&watch_key)?;
    self.account_for_removed_notice(Some(&notice));
    Some(match notice.into_custom() {
      | Some(custom) => (custom, None),
      | None => (message, timer_msg),
    })
  }

  /// Waits at most `max` for work: a mailbox to run, an envelope at the
  /// boundary, a message that reached a function reference, or a task of the
  /// scheduler that waits for the next drive.
  pub(crate) fn await_envelope(&self, max: Duration) -> bool {
    self.fire_due_timers();
    let arrived = self.arrivals.as_ref().map_or(0, |arrivals| arrivals.count());
    let has_work = |shared: &Self| {
      shared.manual.has_runnable()
        || shared.has_internal_tasks()
        || shared.boundary.has_pending()
        || shared.arrivals.as_ref().is_some_and(|arrivals| arrivals.count() != arrived)
        || shared.scheduler.needs_drive()
    };
    if has_work(self) {
      return true;
    }
    let wait_cap = self.time_until_next_timer().map_or(max, |wait| max.min(wait));
    let Some(arrivals) = self.arrivals.clone() else {
      // The boundary is polled holding the permit, so that an envelope taken
      // from it is queued before another caller can take a later one; the
      // permit is handed to the callers that wait between the polls (#256).
      let started = self.now_opt();
      let mut waited = Duration::ZERO;
      while waited < wait_cap {
        let slice = (wait_cap - waited).min(POLL_SLICE);
        if let Some(envelope) = self.boundary.poll_within(slice) {
          self.manual.submit(ManualTask::Envelope(envelope));
        }
        waited = match (started, self.now_opt()) {
          | (Some(started), Some(now)) => now.saturating_sub(started).max(waited + slice),
          | _ => waited + slice,
        };
        self.fire_due_timers();
        if has_work(self) {
          return true;
        }
      }
      self.fire_due_timers();
      return has_work(self);
    };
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
  /// Mirrors Pekko's `terminate()`, which only starts the end and answers
  /// `whenTerminated` (`ActorSystem.scala:1120-1148`): the end is recorded,
  /// and the ordinary drive of the system (`run_one`, `run_until_idle`, the
  /// waits that drive it) takes it from there, stage by stage. With a pool,
  /// the call also hands the pool an internal task, so a thread of the pool
  /// drives the end as Pekko's dispatcher threads do, even when no further
  /// run or call into the system follows (#2317). The task goes to the
  /// executor of the default dispatcher. Without one (a pool that runs only
  /// other dispatchers), or with one that runs a task on the thread that
  /// hands it over and so has no thread of its own, the task is left for the
  /// caller's drive, as every internal task is there (#1229), and the end
  /// goes on as the caller drives the system.
  /// Wherever it is called
  /// from - outside every run, inside an actor's `receive`, or inside a
  /// termination callback - the call itself never stops an actor, runs a
  /// hook or closes the system.
  pub(crate) fn begin_termination(&self) {
    // `finalTerminate` sets the flag as well (ActorSystem.scala:1144).
    self.told_to_end.store(true, Ordering::Release);
    if self.is_terminated() {
      return;
    }
    self.inner.with(|s| s.lifecycle.request_end());
    self.hand_end_to_pool();
  }

  /// Reserves the end of the system once a guardian has stopped: it starts
  /// after the work queued before it has run.
  ///
  /// A run goes on with the end where it returns. Whoever has stopped the
  /// guardian from outside every run may not call into the system again, so a
  /// thread of the pool goes on with it (#2543).
  fn reserve_termination(&self) {
    let context = self.effective_context_id();
    let is_inside_a_run = self.inner.with(|s| {
      s.lifecycle.reserve();
      s.has_run_frame(context)
    });
    if !is_inside_a_run {
      self.hand_end_to_pool();
    }
  }

  /// Moves the ordinary end on as far as it can go without driving any work:
  /// each stage starts once, and the next stage follows when this one is
  /// complete. It is called wherever the drive of the system returns, so the
  /// end moves on as the branches stop, the notices arrive and the hooks
  /// answer. The last stage only marks the system ready to close; it closes
  /// at the next settle point.
  ///
  /// A reserved end starts once the work queued before it has run: a message
  /// a sender posted to a guardian that is going down must reach the dead
  /// letter rules while the subscribers that watch them are still open, as
  /// Pekko's mailbox clean-up delivers it before the branch teardown stops
  /// those subscribers.
  fn advance_termination(&self) {
    self.advance_end(false, false);
  }

  /// Moves the end on as [`advance_termination`](Self::advance_termination)
  /// does, where a run or a call into the system returns. A settle that the
  /// drive of another context turns away there is owed to that drive, which
  /// settles once more before it lets go (#2317). The loops that drive the
  /// system until it is idle call `advance_termination` instead: they look
  /// again by themselves, and owing their every turn would keep the drive
  /// going round for as long as they wait.
  fn settle_termination(&self) {
    self.advance_end(false, true);
  }

  /// Moves the end on as [`advance_termination`](Self::advance_termination)
  /// does. A requested end starts outside every run and every termination
  /// callback; `start_now` starts it without waiting for the queued work, as
  /// a call made there does. `owe` records a settle that another context's
  /// drive turns away, as [`settle_termination`](Self::settle_termination)
  /// does.
  ///
  /// Only one context drives the end at a time. A settle another context
  /// gives up while this one drives may follow the very change that
  /// completes the stage this drive has just found incomplete, so the driver
  /// settles again before it lets go instead of leaving the end to a drive
  /// that may never come (#2317).
  fn advance_end(&self, start_now: bool, owe: bool) {
    let mut start_now = start_now;
    while self.advance_end_once(start_now, owe) {
      start_now = false;
      self.finish_requested_fatal_shutdown();
    }
  }

  /// Drives the end once, as far as it can go, and returns whether another
  /// context gave up a settle while this one drove.
  fn advance_end_once(&self, start_now: bool, owe: bool) -> bool {
    // A run nested in an actor's `receive` or in a termination callback
    // leaves the end to the run that holds them, as no stage may stop what
    // the caller still runs.
    if self.is_terminated() || !self.settle_attention.needs_settle() {
      return false;
    }
    let context = self.effective_context_id();
    let mut gathered = None;
    let started = self.inner.with(|s| {
      gathered = self.gather_runs(s);
      // The refused runs still count, and go as soon as this section ends.
      let no_work = self.reservations.live() == gathered.as_ref().map_or(0, Vec::len);
      let decision = if owe {
        s.settle_decision_from(context, start_now, no_work)
      } else {
        s.termination_settle_decision(start_now, no_work)
      };
      if decision != TerminationSettleDecision::AdvanceEnd {
        return None;
      }
      if s.lifecycle.end().is_none() {
        s.lifecycle.clear_reservation();
        let order = s.lifecycle.termination_order();
        let (first, listener) = match s.lifecycle.system_guardian_phase() {
          | SystemGuardianPhase::Active => (EndStage::first(order), s.dead_letter_listener.take()),
          | SystemGuardianPhase::Terminating => (EndStage::Hooks, None),
          | SystemGuardianPhase::Stopped => (EndStage::SystemBranch(SystemDown::AfterHooks), None),
        };
        s.lifecycle.start_end(first, order);
        s.lifecycle.begin_terminating(context);
        return Some(listener.map(|listener| (listener, s.event_stream.clone())));
      }
      s.lifecycle.begin_terminating(context);
      Some(None)
    });
    self.leave_gathered(gathered);
    let Some(listener) = started else {
      return false;
    };
    let fatal = FatalOnUnwind::new(self);
    if let Some((listener, stream)) = listener {
      // Unsubscribe before the branches stop, so the messages the stop
      // dead-letters neither log nor make new dead letters, and then stop
      // the listener itself (Pekko unsubscribes in its `postStop`).
      if let Some(stream) = stream {
        stream.unsubscribe_all(Some(listener.clone()));
      }
      self.stop(&listener);
    }
    let mut unsettled = false;
    while let Some(end) = self.inner.with(|s| s.lifecycle.end()) {
      if !end.entered {
        // The stage counts as begun only once its entry has run, so an entry
        // that unwinds is run again by the next drive.
        self.enter_end_stage(end.stage);
        self.inner.with(|s| s.lifecycle.enter_stage());
      }
      if !self.end_stage_complete(end.stage) {
        let idle = self.end_has_no_work();
        // A notice that waits in a suspended mailbox cannot be delivered,
        // so with no work left it does not hold back the branches after it.
        let undeliverable = idle && matches!(end.stage, EndStage::UserNotices | EndStage::SystemNotices(_));
        if !undeliverable {
          // With no work left the branch must still stop an actor whose stop
          // a recreation took back. One of the calling-thread dispatcher stops
          // at once, inside this call, and no other drive may come to see that
          // the stage is complete then.
          if idle {
            self.stop_again(end.stage);
          }
          if !idle || !self.end_stage_complete(end.stage) {
            unsettled = !idle;
            break;
          }
        }
      }
      self.leave_end_stage(end.stage, end.order);
      match end.stage.next(end.order) {
        | Some(next) => self.inner.with(|s| s.lifecycle.move_to(next)),
        | None => break,
      }
    }
    let owed = self.inner.with(|s| s.lifecycle.finish_drive(unsettled));
    fatal.disarm();
    owed
  }

  /// Returns whether nothing is left, for the context that drives the end,
  /// that may still move the stage it is at.
  ///
  /// The boundary's envelopes are work too: a registration a stopping actor
  /// sends must reach its receiver before the stage moves on. A run can put an
  /// envelope there, and a drive takes it from there into the list, where it
  /// counts. So the look at the boundary comes last, and no other drive takes an
  /// envelope while the places are read. A run gives its place in the count back
  /// inside its frame, so the count is read before the frames.
  fn end_has_no_work(&self) -> bool {
    let nothing_runs = || self.reservations.live() == 0 && self.inner.with(|s| s.active_runs == 0);
    while nothing_runs() {
      if let Some(_turn) = self.try_boundary_turn() {
        return nothing_runs() && !self.boundary.has_pending();
      }
      hint::spin_loop();
    }
    false
  }

  /// Starts `stage`: a branch is asked to stop. In the last stage nothing is
  /// left to stop. The bubble walker has decided by then whether the system
  /// closes. After a failure of `/` it stays open until nobody uses it any more
  /// ([`abandon`](Self::abandon)).
  fn enter_end_stage(&self, stage: EndStage) {
    match stage {
      | EndStage::UserBranch => {
        self.close_user_guardian_watch();
        self.stop_branch(&self.user_guardian().clone());
      },
      | EndStage::SystemBranch(SystemDown::First) => {
        let loggers = self
          .inner
          .with(|s| {
            s.lifecycle.set_system_guardian_phase(SystemGuardianPhase::Stopped);
            s.lifecycle.mark_down(Guardian::System);
            s.event_stream.clone()
          })
          .as_ref()
          .map(EventStream::stop_default_loggers)
          .unwrap_or_default();
        for logger in loggers {
          self.stop(&logger);
        }
        self.stop_branch(&self.system_guardian.clone());
      },
      | EndStage::SystemBranch(SystemDown::AfterHooks) => {
        let stream = self.inner.with(|s| {
          s.lifecycle.set_system_guardian_phase(SystemGuardianPhase::Stopped);
          s.event_stream.clone()
        });
        let loggers = stream.as_ref().map(EventStream::stop_default_loggers).unwrap_or_default();
        for logger in loggers {
          self.stop(&logger);
        }
        self.inner.with(|s| s.lifecycle.mark_down(Guardian::System));
        self.stop_branch(&self.system_guardian.clone());
      },
      | EndStage::RootBranch => {
        self.inner.with(|s| s.lifecycle.mark_down(Guardian::Root));
        self.stop_branch(&self.root_guardian.clone());
      },
      | EndStage::Finish => self.inner.with(|s| self.close_if_abandoned(s)),
      | EndStage::UserNotices | EndStage::Hooks | EndStage::SystemNotices(_) => {},
    }
  }

  /// Asks the branch of `stage` again to stop what it holds that is not
  /// stopping yet. An actor that waits for its children is left alone.
  fn stop_again(&self, stage: EndStage) {
    let guardian = match stage {
      | EndStage::UserBranch => self.user_guardian().clone(),
      | EndStage::SystemBranch(_) => self.system_guardian.clone(),
      | EndStage::RootBranch => self.root_guardian.clone(),
      | _ => return,
    };
    let actors: Vec<ActorRef> = self.inner.with(|s| {
      s.actors
        .values()
        .filter(|entry| Self::path_under(&entry.self_ref.path(), &guardian))
        .map(|entry| entry.self_ref.clone())
        .collect()
    });
    for actor in actors.iter().filter(|actor| !self.is_terminating(actor)) {
      self.stop(actor);
    }
  }

  /// Returns whether `stage` is complete: its branch has stopped, the
  /// notices it queued have been delivered, or every hook has answered.
  fn end_stage_complete(&self, stage: EndStage) -> bool {
    self.manual.drive_by_hand();
    match stage {
      | EndStage::UserBranch => self.branch_complete(&self.user_guardian().clone()),
      | EndStage::SystemBranch(_) => self.branch_complete(&self.system_guardian.clone()),
      | EndStage::RootBranch => self.branch_complete(&self.root_guardian.clone()),
      | EndStage::UserNotices => self.are_notices_delivered() && !self.inner.with(|s| s.lifecycle.is_user_end_queued()),
      | EndStage::SystemNotices(_) => self.are_notices_delivered(),
      | EndStage::Hooks => self.inner.with(|s| {
        if !s.termination_hooks.is_empty() {
          return false;
        }
        s.lifecycle.set_system_guardian_phase(SystemGuardianPhase::Stopped);
        true
      }),
      | EndStage::Finish => true,
    }
  }

  /// Returns whether no actor has a notice of a death left to take.
  fn are_notices_delivered(&self) -> bool {
    self.queued_notices.load(Ordering::Relaxed) == 0 && self.manual.pending_dwms() == 0
  }

  /// Ends `stage`: a branch that has stopped tells its guardian's watchers,
  /// and the ordinary end hands `/user`'s end to the system guardian. `/` also
  /// tells its parent, the bubble walker.
  ///
  /// Pekko tells the parent first and then the watchers
  /// (`dungeon/FaultHandling.scala:258-263`), and the termination completes on
  /// another thread later. Here another thread may close the system as soon as
  /// the walker knows, so the watchers come first.
  fn leave_end_stage(&self, stage: EndStage, order: TerminationOrder) {
    match stage {
      | EndStage::UserBranch => {
        self.tell_guardian(&self.user_guardian().clone());
        // With no work left, `/system` would take the message at once.
        if order == TerminationOrder::UserFirst && !self.end_has_no_work() {
          self.tell_system_guardian_of_user();
        }
      },
      | EndStage::SystemBranch(_) => self.tell_guardian(&self.system_guardian.clone()),
      | EndStage::RootBranch => {
        self.tell_guardian(&self.root_guardian.clone());
        self.tell_parent_of_root();
      },
      | EndStage::UserNotices if order == TerminationOrder::UserFirst => self.begin_system_guardian_terminating(),
      | EndStage::UserNotices | EndStage::Hooks | EndStage::SystemNotices(_) | EndStage::Finish => {},
    }
  }

  /// Sends `/system` the end of `/user`, which it watches
  /// (`ActorRefProvider.scala:346`, `:622-625`). It takes this message after
  /// the work that was there before, and only then stops what is below it. If
  /// a full boundary drops the message, the end goes on without this turn.
  fn tell_system_guardian_of_user(&self) {
    let user = self.user_guardian().clone();
    let notice = Message::new(Terminated::new(user.clone(), true, false));
    drop(self.inner.with(|s| s.lifecycle.keep_user_end(Some(notice.clone()))));
    self.send_terminated_to_non_cell(&self.system_guardian, notice, user);
  }

  /// Moves the runs that wait in their mailboxes into the list, once the end
  /// of the system has been asked for (#105), so that a caller that finishes
  /// the end finds them there. The first decision of the end does it, in the
  /// section of `inner` it decides in. From the request on, a new run goes to
  /// the list by itself.
  ///
  /// Returns the runs the list refused, once it has moved the others. The
  /// caller hands them to [`leave_gathered`](Self::leave_gathered).
  fn gather_runs(&self, state: &mut ExecutorState) -> Option<Vec<MailboxRun<ActorCell>>> {
    if state.runs_gathered || self.manual.pool().is_none() || !self.settle_attention.is_end_raised() {
      return None;
    }
    state.runs_gathered = true;
    Some(self.manual.gather(state.actors.values().map(|entry| &entry.mailbox)))
  }

  /// Drops the runs the list refused, and wakes the callers that wait for the
  /// end: they look for work in the list only, and an executor may leave a run
  /// to the thread of such a caller. Called outside `inner`, because the last
  /// run can complete the end and wake those who wait for it.
  fn leave_gathered(&self, gathered: Option<Vec<MailboxRun<ActorCell>>>) {
    if let Some(refused) = gathered {
      drop(refused);
      self.wake_waiters();
    }
  }

  /// Lets no run start and no message in from now on. Taking the state shows
  /// that the caller holds the executor's lock.
  ///
  /// The attention goes up first, so whoever finds the routes closed finds it
  /// raised (#94), also after a fatal close, which no request announced. The
  /// runs that wait in their mailboxes move before the routes close: no
  /// ticket takes them there afterwards, and a stop that unwinds before it
  /// has closed every mailbox would leave them behind (#105).
  ///
  /// Returns what [`gather_runs`](Self::gather_runs) does.
  fn close_routes(&self, state: &mut ExecutorState) -> Option<Vec<MailboxRun<ActorCell>>> {
    self.settle_attention.raise_end();
    let gathered = self.gather_runs(state);
    self.routes_closed.store(true, Ordering::SeqCst);
    gathered
  }

  /// Closes the system once every stage of its end is done, no actor run is
  /// active (`active_runs == 0`), and no termination callback is pending or
  /// running.
  ///
  /// Pekko completes `whenTerminated` only after the actors have stopped and
  /// the termination callbacks have run (`ActorSystem.scala:1335-1363`).
  fn finish_if_ready(&self) {
    if !self.settle_attention.needs_settle() {
      return;
    }
    let closed = self.inner.with(|s| {
      let ready = s.termination_settle_decision(false, false) == TerminationSettleDecision::FinishSystem
        && s.lifecycle.take_finish_ready();
      ready.then(|| self.close_routes(s))
    });
    if let Some(gathered) = closed {
      self.leave_gathered(gathered);
      self.finish_termination();
    }
  }

  /// Finishes a fatal shutdown once no actor run is active (`active_runs == 0`),
  /// ensuring only one driver enters `finish_termination`.
  fn finish_fatal_if_idle(&self) {
    let claimed = self.inner.with(|s| {
      if s.active_runs == 0 && !s.fatal_cleanup_in_progress && self.fatal.load(Ordering::Acquire) {
        s.fatal_cleanup_in_progress = true;
        Some(self.close_routes(s))
      } else {
        None
      }
    });
    if let Some(gathered) = claimed {
      let _guard = FatalCleanupGuard { shared: self };
      self.leave_gathered(gathered);
      self.finish_termination();
    }
  }

  /// Returns whether `path` stands below `guardian`'s path.
  fn path_under(path: &ActorPath, guardian: &ActorRef) -> bool {
    let prefix = guardian.path().elements();
    let elements = path.elements();
    if prefix.len() == 1 && prefix[0].is_empty() {
      let first = elements.first().map(|element| element.as_str());
      return !matches!(first, Some("user") | Some("system"));
    }
    elements.len() >= prefix.len() && elements[..prefix.len()] == prefix[..]
  }

  /// Asks every live actor and function reference below `guardian` to stop.
  fn stop_branch(&self, guardian: &ActorRef) {
    let mut actors: Vec<ActorRef> = self.inner.with(|s| {
      s.actors
        .values()
        .filter(|entry| Self::path_under(&entry.self_ref.path(), guardian))
        .map(|entry| entry.self_ref.clone())
        .collect()
    });
    if guardian == self.user_guardian() {
      self.offer_user_guardian();
      for actor in self.top_level_actors() {
        if !actors.contains(&actor) {
          actors.push(actor);
        }
      }
    }
    for actor in &actors {
      self.stop(actor);
    }
    self.stop_branch_references(guardian);
  }

  /// Ends every function reference directly below `guardian`. One below an
  /// actor ends with that actor.
  fn stop_branch_references(&self, guardian: &ActorRef) {
    // The dead letters reference lives under the root guardian but is not
    // stopped with it: Pekko's `deadLetters` is the provider's, and goes on
    // publishing after the system has terminated (#2017).
    let references: Vec<ActorRef> = self.inner.with(|s| {
      s.function_refs
        .iter()
        .filter(|reference| reference.path().parent() == guardian.path() && *reference != self.dead_letters.as_ref())
        .cloned()
        .collect()
    });
    for reference in &references {
      self.stop_function_ref(reference);
    }
  }

  /// Returns whether nothing below `guardian` is left.
  fn branch_complete(&self, guardian: &ActorRef) -> bool {
    self.inner.with(|s| {
      if s.actors.values().any(|entry| Self::path_under(&entry.self_ref.path(), guardian)) {
        return false;
      }
      // Another thread can ask between the mark of a stop and its last section.
      // The thread that stops the branch asks again when it has ended them all.
      if s
        .function_refs
        .iter()
        .any(|reference| reference != self.dead_letters.as_ref() && Self::path_under(&reference.path(), guardian))
      {
        return false;
      }
      if s
        .ref_parents
        .iter()
        .any(|entry| Self::path_under(&entry.parent.path(), guardian) && !entry.children.is_empty())
      {
        return false;
      }
      true
    })
  }

  /// Closes the system: the only caller of `stop_all`, for the ordinary end
  /// and the fatal one alike.
  ///
  /// It marks the system fatal if the stop unwinds. An unwind leaves before
  /// the boundary closes, so the mark stays and the next drive runs the stop
  /// again and ends the system (#983). The mark is set after the unwind is
  /// caught, so the drop of the callbacks it discards does not run while the
  /// thread unwinds.
  fn finish_termination(&self) {
    if let Err(payload) = catch_unwind(|| self.stop_all()) {
      self.mark_fatal();
      execution_host::resume_panic(payload);
    }
  }

  fn stop_all(&self) {
    let _teardown_context = self.enter_teardown_context();
    let was_fatal = self.fatal.swap(false, Ordering::AcqRel);
    let gathered = self.inner.with(|s| self.close_routes(s));
    self.leave_gathered(gathered);
    // A close by force ends `/` too. After an ordinary end, or a failure of
    // `/`, the bubble walker has decided already and ignores this.
    self.tell_parent_of_root();
    let drops_callbacks = was_fatal || !self.bubble_walker.has_ended();
    self.end_reply_deadlines_at_termination();
    self.close_user_guardian_watch();
    let unsubscriber_deaths = self.inner.with(|s| mem::take(&mut s.unsubscriber_deaths));
    drop(unsubscriber_deaths);
    let (pending, mut lanes, fn_refs, fn_parents, watches, entries, teams) = self.inner.with(|s| {
      s.lifecycle.end_terminating();
      let pending = s.system_termination_callbacks.close_and_take();
      let dropped_pending = if drops_callbacks {
        pending
      } else {
        if let Some(callbacks) = pending {
          s.pending_stop_callbacks.extend(callbacks);
        }
        None
      };
      let lanes = mem::take(&mut s.debug_lanes);
      s.lifecycle.clear_reservation();
      s.lifecycle.reset_fatal_delivery();
      let fn_refs = mem::take(&mut s.function_refs);
      let fn_parents = mem::take(&mut s.function_parents);
      let fn_watching = mem::take(&mut s.function_watching);
      let nc_watching = mem::take(&mut s.non_cell_watching);
      let entries = mem::take(&mut s.actors);
      let teams: Vec<_> = s.dispatcher_instances.values_mut().filter_map(|instance| instance.team.take()).collect();
      if s.active_runs > 0 {
        s.cut_off.extend(entries.iter().map(|(key, entry)| (*key, Arc::clone(&entry.activity))));
      }
      (dropped_pending, lanes, fn_refs, fn_parents, (nc_watching, fn_watching), entries, teams)
    });
    let mut unsent = Vec::with_capacity(lanes.len());
    for lane in &mut lanes {
      unsent.push(lane.recipients.with(|recipients| mem::replace(recipients, vec::Vec::new().into_iter())));
    }
    for reference in fn_refs.iter().filter(|reference| *reference != self.dead_letters.as_ref()) {
      if let Some(boundary) = reference.boundary() {
        boundary.close();
      }
    }
    let mut held = Vec::with_capacity(entries.len());
    for entry in entries.values() {
      held.push(entry.mailbox.close());
    }
    let shared: Vec<_> = teams.iter().map(|(team, ..)| team.end()).collect();
    let (undelivered, tasks) = self.close_queued_tasks();
    drop(pending);
    drop(fn_refs);
    drop(fn_parents);
    let (nc_watching, fn_watching) = watches;
    self.release_non_cell_watches(nc_watching, fn_watching);
    drop(held);
    drop(shared);
    drop(teams);
    drop(tasks);
    drop(unsent);
    drop(lanes);
    drop(entries);
    self.tree.clear();
    self.queued_notices.store(0, Ordering::Relaxed);
    self.manual.clear_pending_dwms();
    let (dropped_rest, receive_timeout_tasks, scheduled_router_deadlines) = self.inner.with(|s| {
      let ref_parents = mem::take(&mut s.ref_parents);
      s.active_runs = 0;
      let nc_watched_by = mem::take(&mut s.non_cell_watched_by);
      let receive_timeouts = mem::take(&mut s.receive_timeouts);
      let receive_timeout_tasks = mem::take(&mut s.receive_timeout_tasks);
      s.receive_timeout_index.clear();
      s.receive_timeout_indexed.clear();
      let scheduled_router_deadlines = mem::take(&mut s.scheduled_router_deadlines);
      s.running.clear();
      let callbacks = (mem::take(&mut s.termination_callbacks), mem::take(&mut s.termination_callback_queue));
      ((ref_parents, nc_watched_by, receive_timeouts, callbacks), receive_timeout_tasks, scheduled_router_deadlines)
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
    // The boundary's own code (`close`, `poll`, and the `Drop` of what
    // `poll` returns) and the subscribers of the dead letters below run last:
    // every table is already closed and released
    // and the gate already turns new sends away, so an unwind out of it
    // leaves nothing half done. On such an unwind the end still completes,
    // but the boundary is not polled again: a `poll` or an envelope's `Drop`
    // that panicked during the unwind would abort the process.
    let finish = CompleteOnUnwind { shared: self, armed: true };
    self.close_boundary_once();
    while self.boundary.poll().is_some() {}
    self.route_undelivered(undelivered);
    finish.disarm();
    self.publish_or_complete_termination();
  }

  /// Closes the list of work and returns what it held: the envelopes a pool
  /// had still to deliver, and the other tasks.
  fn close_queued_tasks(&self) -> (Vec<CountedTask<ActorCell>>, Vec<CountedTask<ActorCell>>) {
    let on_pool = self.delivers_on_pool();
    self.manual.close().into_iter().partition(|task| on_pool && matches!(&**task, ManualTask::Envelope(_)))
  }

  /// Sends what a pool had still to deliver to dead letters, as a mailbox
  /// that closes sends what it holds there (`Mailbox.scala:355-373`).
  fn route_undelivered(&self, undelivered: Vec<CountedTask<ActorCell>>) {
    for task in undelivered {
      if let ManualTask::Envelope(envelope) = task.into_task() {
        self.route_to_dead_letters(envelope);
      }
    }
  }

  fn publish_or_complete_termination(&self) {
    let complete_now = self.inner.with(|s| {
      let pending = mem::take(&mut s.pending_stop_callbacks);
      if pending.is_empty() && s.drained_system_callbacks.is_empty() {
        true
      } else {
        s.drained_system_callbacks.extend(pending);
        s.lifecycle.defer_completion();
        false
      }
    });
    if complete_now {
      self.complete_termination();
    }
  }

  /// Takes the termination callbacks and the completion that the close of the
  /// system left for the call that drove it, and returns whether a completion
  /// was left.
  ///
  /// Every ticket ends a call, so it reads the attention first and takes no
  /// lock while it is lowered (#94). Only a close leaves anything here, and
  /// each close raises the attention ([`close_routes`](Self::close_routes)).
  fn take_deferred_end(&self) -> (Vec<SystemTerminationCallback>, bool) {
    if !self.settle_attention.needs_settle() {
      return (Vec::new(), false);
    }
    self.inner.with(|s| (mem::take(&mut s.drained_system_callbacks), s.lifecycle.take_deferred_completion()))
  }

  /// Asks the boundary the system was created with to close, once.
  ///
  /// Pekko closes its scheduler from a termination callback, which runs
  /// once, and a callback that throws is logged without keeping the system
  /// from ending (`ActorSystem.scala:1093`, `ActorSystem.scala:1354`). A
  /// system with a catcher runs the boundary's `close` under it, so a panic
  /// becomes an `Error` on the event stream and the end goes on. A system
  /// without one (the `no_std` kernel) cannot catch it, so the panic reaches
  /// the caller; the mark set before the call keeps a later recovery from
  /// trying again and keeps the unwind from counting as fatal.
  fn close_boundary_once(&self) {
    let first = self.inner.with(|s| s.lifecycle.claim_boundary_close());
    let catcher = self.failure_catcher();
    if !first {
      return;
    }
    let boundary = &self.boundary;
    let outcome = match catcher {
      | Some(catcher) => catcher.run(&mut || boundary.close()),
      | None => {
        boundary.close();
        RunOutcome::Completed
      },
    };
    if let RunOutcome::Failed { message, .. } = outcome {
      let error = match message {
        | Some(message) => format!("the shard boundary failed to close: {message}"),
        | None => String::from("the shard boundary failed to close"),
      };
      self.publish_error(&self.root_guardian, &error);
    }
  }

  /// Closes the scheduler, once, after the last termination callback and
  /// before the end completes, and then shuts the dispatchers' executors down.
  ///
  /// Pekko registers `stopScheduler()` as the first termination callback, so
  /// it runs last (`ActorSystem.scala:1093`, `:1335-1363`), and its
  /// dispatchers live until the scheduler runs or refuses their shutdown
  /// action (`AbstractDispatcher.scala:245-259`, `:287-305`). It is a step of
  /// its own here because a fatal end drops the callbacks.
  fn stop_scheduler(&self) {
    if !self.inner.with(|s| s.lifecycle.claim_scheduler_stop()) {
      return;
    }
    if let Some(scheduler) = &self.custom_scheduler {
      self.report_unwind(|| scheduler.close());
    }
    self.report_unwind(|| self.scheduler.close());
    self.report_unwind(|| {
      if let Some(pool) = self.manual.pool() {
        pool.shutdown();
      }
    });
    self.report_unwind(|| self.dispatcher_execution_context.shutdown());
  }

  /// Runs `step`, and reports a panic as the default dispatcher reports a
  /// termination callback that throws (`ActorSystem.scala:1354`). It never
  /// unwinds, so the end may run it while its caller's thread unwinds.
  fn report_unwind(&self, step: impl FnOnce()) {
    let Err(payload) = catch_unwind(step) else {
      return;
    };
    execution_host::ignore_unwind(|| {
      let (cause_type, message) = execution_host::describe_panic_payload(payload.as_ref());
      let error = Error::with_cause_and_message(
        String::from(cause_type),
        message.clone(),
        String::from(DISPATCHER_LOG_SOURCE),
        ACTOR_LOG_CLASS,
        message.as_deref(),
      );
      self.report_dispatch_failure(error.with_captured_cause(ErrorCause::from_payload(payload)));
    });
  }

  /// Stops the scheduler and arms completion of the system's termination
  /// future, publishing once the last active mailbox reservation drops.
  fn complete_termination(&self) {
    drop(FinishOnDrop { shared: self, pending: Some(self.pending_completion()) });
  }

  /// Returns what is left to do once the scheduler has stopped. The termination
  /// completes with the end of `/` (`ActorRefProvider.scala:464-468`). After a
  /// failure of `/` it never does.
  fn pending_completion(&self) -> PendingCompletion {
    let completion = self
      .bubble_walker
      .has_ended()
      .then(|| (self.termination.clone(), Terminated::new(self.root_guardian.clone(), true, true)));
    (Arc::clone(&self.reservations), completion)
  }

  /// Records that a caller's thread unwound out of the executor.
  ///
  /// An unwind out of the boundary's own code at the end of `stop_all` (its
  /// `close`, its `poll`, or the `Drop` of an envelope) is not fatal: the
  /// system reaches that code only after it has closed and released
  /// everything it holds, so its state is whole, the end completes as the
  /// unwind passes, and the termination callbacks it has taken still run on
  /// the next drive.
  fn mark_fatal(&self) {
    if self.inner.with(|s| s.lifecycle.boundary_close_attempted()) {
      return;
    }
    self.fatal.store(true, Ordering::Release);
    let dropped = self.inner.with(|s| {
      let mut all = mem::take(&mut s.pending_stop_callbacks);
      all.extend(mem::take(&mut s.drained_system_callbacks));
      all
    });
    for callback in dropped {
      execution_host::ignore_unwind(|| drop(callback));
    }
  }

  /// Records a delivery panic which has not yet reached an executor caller.
  fn mark_fatal_delivery(&self) {
    self.inner.with(|s| {
      if !self.is_terminated() {
        s.lifecycle.mark_delivery_escaped();
      }
    });
  }

  /// Applies the failing system's policy before resuming the panic. A
  /// reentrant drive leaves the shutdown request to the turn holding its cell.
  fn request_fatal_termination(&self) -> bool {
    let state = self.inner.with(|s| s.lifecycle.claim_escaped_delivery());
    if state != FatalDeliveryState::Escaped {
      return state == FatalDeliveryState::ShutdownRequested;
    }
    if self.exit_on_fatal_error() {
      execution_host::ignore_unwind(|| self.boundary.exit_on_fatal_error());
    }
    self.inner.with(|s| {
      s.lifecycle.request_fatal_shutdown();
    });
    true
  }

  /// Drives the reserved fatal shutdown once the actor has returned its
  /// cell and the termination callbacks have returned. If the shutdown
  /// driver unwound, close its routes and run callbacks without repeating
  /// interrupted actor hooks.
  fn finish_fatal_termination(&self) {
    if !self.settle_attention.needs_settle() {
      return;
    }
    let interrupted = self.inner.with(|s| {
      if !s.lifecycle.is_fatal_shutdown_requested() || !s.can_settle_termination() {
        return None;
      }
      s.lifecycle.take_fatal_shutdown_request();
      Some(s.lifecycle.is_terminating())
    });
    let Some(interrupted) = interrupted else { return };
    self.fatal.store(false, Ordering::Release);
    let close_now = if interrupted {
      true
    } else if let Err(payload) = catch_unwind(|| {
      self.begin_termination();
      self.advance_end(true, false);
      // This drive waits for nobody, as a run in the count can wait for this
      // thread: the next run of a calling-thread actor that the thread has in
      // hand, or a run that needs the mailbox the thread still holds. Pekko's
      // `terminate()` waits for no run (`ActorSystem.scala:1120-1135`).
      self.run_end_until_idle();
    }) {
      execution_host::ignore_unwind(|| drop(payload));
      !self.is_terminated()
    } else {
      false
    };
    if close_now {
      self.fatal.store(false, Ordering::Release);
      execution_host::ignore_unwind(|| self.finish_termination());
    }
    self.inner.with(|s| s.lifecycle.reset_fatal_delivery());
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
  #[cfg(feature = "blocking-api")]
  pub(crate) fn temp_container_tree(&self) -> Arc<ActorTree> {
    Arc::clone(&self.tree)
  }

  /// Returns the gate a handle checks before it posts to the boundary the
  /// system was created with.
  pub(crate) fn boundary_gate(&self) -> BoundaryGate {
    let owner = Arc::new(spin::Once::new());
    if let Some(tables) = self.dead_letters.dead_letters_owner() {
      owner.call_once(|| tables.clone());
    }
    let gate = BoundaryGate::new(Arc::clone(&self.routes_closed)).with_owner(owner);
    let gate = gate.with_attention(Arc::clone(&self.settle_attention));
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

  /// Returns the identity of the shard boundary this executor posts to.
  pub(crate) fn boundary_key(&self) -> usize {
    self.manual.key()
  }

  /// Refuses to start an actor once the system has been terminated.
  pub(super) fn assert_running(&self) {
    assert!(!self.is_terminated(), "{TERMINATED_MESSAGE}");
  }

  /// Routes an unresolved selection envelope through the dead letter rules.
  pub(crate) fn deliver_selection(&self, selection: ActorSelectionMessage) {
    if selection.wildcard_fan_out() {
      return;
    }
    let empty = self.empty_ref(selection.unresolved_path());
    self.dead_letters_shared.route_unresolved(
      selection.message().clone(),
      selection.sender().clone(),
      empty,
      &self.dead_letters,
    );
  }

  /// Returns whether `target` is live (has not terminated), as Pekko's
  /// `ActorRef.isTerminated` asks the reference itself
  /// (`ActorRef.scala:361`, `dungeon/Dispatch.scala:71`,
  /// `ActorRefProvider.scala:545-605`, `pattern/AskSupport.scala:648`).
  pub(super) fn is_live(&self, target: &ActorRef) -> bool {
    if self.owns(target) || self.is_guardian(target) {
      return self.is_live_own(target);
    }
    if let Some(owner) = target.system_tables() {
      return owner.is_live_own(target);
    }
    !target.is_terminated()
  }

  fn is_live_own(&self, target: &ActorRef) -> bool {
    if self.is_guardian(target) {
      return !self.is_terminated() && self.is_untold_guardian(target);
    }
    self.inner.with(|s| s.has_live_actor(target.key()) || s.function_refs.contains(target))
  }

  /// Returns whether `target` is one of the system's guardians.
  pub(super) fn is_guardian(&self, target: &ActorRef) -> bool {
    target == &self.root_guardian || self.builtin_user_guardian() == Some(target) || target == &self.system_guardian
  }

  /// Returns the guardian without a cell whose path is `path`, if any.
  pub(super) fn guardian_at(&self, path: &ActorPath) -> Option<ActorRef> {
    [Some(&self.root_guardian), self.builtin_user_guardian(), Some(&self.system_guardian)]
      .into_iter()
      .flatten()
      .find(|guardian| &guardian.path() == path)
      .cloned()
  }

  /// Takes one subscription notice of an event stream.
  fn take_unsubscriber_notice(
    &self,
    recipient: ActorRef,
    message: &Message,
    notice: &UnsubscriberNotice,
    sender: ActorRef,
  ) -> bool {
    self.record_unsubscriber(&notice.unsubscriber, &notice.bus);
    let bus = notice.bus.upgrade();
    let subscribed = bus.as_ref().is_some_and(|bus| bus.has_subscriptions(&notice.subscriber));
    let debug = bus.as_ref().is_some_and(|bus| bus.debug_enabled());
    if debug {
      let unsubscriber = notice.unsubscriber.clone();
      let queued_in_lane = self.inner.with(|s| {
        if let Some(lane) = s.debug_lanes.iter_mut().find(|lane| lane.follow_up.unsubscriber == unsubscriber) {
          lane.waiting.push(Envelope::new(recipient.clone(), message.clone(), sender.clone()));
          true
        } else {
          false
        }
      });
      if queued_in_lane {
        return false;
      }
    }
    // The notice is counted off only once its lane is open or its watch
    // change is made below, so the unsubscriber never looks idle between.
    let taken = bus.clone();
    let death_held = self.holds_death_of(&notice.unsubscriber, &notice.subscriber);
    if notice.register {
      if debug {
        if let Some(bus) = bus {
          let watching =
            format!("watching {} in order to unsubscribe from EventStream when it terminates", notice.subscriber);
          let follow_up = UnsubscriberFollowUp {
            bus: bus.clone(),
            unsubscriber: notice.unsubscriber.clone(),
            subscriber: notice.subscriber.clone(),
            register: true,
          };
          self.hold_unsubscriber_debug(bus, watching, follow_up);
        }
      } else if subscribed && !death_held {
        self.watch(&notice.unsubscriber, &notice.subscriber);
      }
    } else if !subscribed {
      if debug {
        if let Some(bus) = bus {
          let unwatching = format!("unwatching {}, since has no subscriptions", notice.subscriber);
          let follow_up = UnsubscriberFollowUp {
            bus: bus.clone(),
            unsubscriber: notice.unsubscriber.clone(),
            subscriber: notice.subscriber.clone(),
            register: false,
          };
          self.hold_unsubscriber_debug(bus, unwatching, follow_up);
        }
      } else {
        self.unwatch(&notice.unsubscriber, &notice.subscriber);
      }
    }
    if let Some(bus) = taken {
      bus.notice_taken();
    }
    self.release_deaths_when_idle(&notice.unsubscriber);
    true
  }

  /// Holds one unsubscriber debug event for publication once the borrow ends.
  fn hold_unsubscriber_debug(&self, bus: EventStreamBus, text: String, follow_up: UnsubscriberFollowUp) {
    let recipients: DebugRecipients = Arc::new(LockCell::new(
      SpinLockFactory.new_lock(),
      "PendingUnsubscriberDebug::recipients",
      bus.debug_recipients().into_iter(),
    ));
    let unsubscriber = follow_up.unsubscriber.clone();
    let pending = PendingUnsubscriberDebug {
      manual: Arc::downgrade(&self.manual),
      unsubscriber,
      recipients: recipients.clone(),
      event: Message::new(Debug::new(String::from("EventStreamUnsubscriber"), 0, &text)),
      in_motion: None,
    };
    self.inner.with(|s| {
      s.debug_lanes.push(DebugLane { follow_up, waiting: Vec::new(), recipients });
      s.pending_unsubscriber_debug.push_back(pending);
      self.unsubscriber_debug_waiting.store(true, Ordering::Release);
    });
  }

  fn deliver(&self, recipient: ActorRef, message: Message, sender: ActorRef, budget: Option<Throughput>) -> bool {
    if let Some(notice) = message.downcast_ref::<UnsubscriberNotice>() {
      return self.take_unsubscriber_notice(recipient, &message, notice, sender);
    }
    if let Some(selection) = message.downcast_ref::<ActorSelectionMessage>() {
      self.deliver_selection(selection.clone());
      return true;
    }
    // A recipient whose cell is out, because it is running a message on
    // this call stack, still takes the envelope into its open mailbox, as
    // Pekko's `Dispatcher.dispatch` enqueues without asking whether the
    // actor runs (`Dispatcher.scala:80-84`). A closed mailbox hands it back.
    // The queue of a balancing team takes it also for an actor that has
    // stopped, as `BalancingDispatcher.dispatch` does not ask whether the
    // receiver is open (`BalancingDispatcher.scala:106-109`).
    let team_member = || recipient.mailbox_endpoint().filter(|mailbox| mailbox.has_team()).map(Arc::clone);
    if let Some(mailbox) = self.mailbox_of(&recipient).or_else(team_member) {
      let mut queued = false;
      recipient.catch_send(&mailbox, || {
        mailbox.observer.dispatch(&recipient);
        match mailbox.enqueue(Envelope::without_recipient(message, sender)) {
          | Ok(()) => queued = true,
          | Err(refused) => mailbox.route_refused(refused.with_recipient(recipient.clone())),
        }
      });
      let run = if queued { Mailbox::reserve_for_message(&mailbox) } else { None };
      if let Some(run) = run {
        if mailbox.pool_slot().is_some() {
          // Its dispatcher runs it on a thread of its own (#256).
          recipient.catch_send(&mailbox, || {
            recipient.report_unless(mailbox.hand_over(ManualTask::Run(run)), &mailbox);
          });
        } else {
          self.run_mailbox(run, budget);
        }
      }
      return true;
    }
    if recipient == self.root_guardian || recipient == *self.user_guardian() || recipient == self.system_guardian {
      let started_with = self.is_user_guardian(&recipient).then(|| self.user_guardian_sender_generation());
      let receipt = self.handle_guardian_message(&recipient, message.clone(), sender.clone(), started_with);
      if receipt == GuardianReceipt::Unhandled {
        self.publish_unhandled(message, sender, recipient);
      }
      if let Some(started_with) = started_with.filter(|_| receipt != GuardianReceipt::Discarded) {
        self.complete_user_guardian_receive(started_with);
      }
      return true;
    }
    self.route_undeliverable(message, sender, recipient);
    true
  }

  /// Fails `cell` with the panic that its handling of a system message raised
  /// (`ActorCell.scala:541-544`).
  pub(super) fn fail_with_panic(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, payload: PanicPayload) {
    let (cause_type, message) = execution_host::describe_panic_payload(payload.as_ref());
    let failure = Failure {
      child: cell.self_ref(),
      kind: FailureKind::MessageHandling,
      cause_name: cause_type,
      message,
      cause_type,
      cause_payload: Some(ErrorCause::from_payload(payload)),
      original_actor: None,
      initialization_path: None,
      restart_cause: None,
      escalation: false,
    };
    self.handle_invoke_failure(cell, mailbox, failure, &[]);
  }

  /// Handles a failure of `cell` inside its own run (Pekko's `handleInvokeFailure`).
  fn handle_invoke_failure(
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
    self.send_all(SupervisionSends::suspend(self.children_of(&self_ref), &spared));
    match cell.parent() {
      | None => self.enqueue_user_failure(failure, None),
      | Some(parent) if self.is_user_guardian(&parent) => self.enqueue_user_failure(failure, Some(parent)),
      | Some(parent) => {
        if self.has_entry(&parent) {
          self.send_system(&parent, SystemMessage::Failed(Box::new(failure)));
        } else {
          self.inline_decide(cell, failure, parent);
        }
      },
    }
  }

  fn enqueue_user_failure(&self, failure: Failure, table_parent: Option<ActorRef>) {
    if self.user_guardian_cannot_decide() {
      return;
    }
    let context = self.effective_context_key();
    let after_run = self.inner.with(|s| {
      let index = match s.run_frames.iter().rposition(|(frame, _)| *frame == context) {
        | Some(index) => index,
        | None => {
          s.run_frames.push((context, None));
          s.run_frames.len() - 1
        },
      };
      Arc::clone(s.run_frames[index].1.get_or_insert_with(|| Arc::new(AtomicBool::new(false))))
    });
    self.manual.enqueue_user_failure(ManualTask::UserGuardianFailure {
      failure: Box::new(failure),
      table_parent,
      after_run,
    });
  }

  fn user_guardian_cannot_decide(&self) -> bool {
    self.is_terminated() || self.fatal.load(Ordering::Acquire) || self.guardian_is_down(self.user_guardian())
  }

  fn can_decide_user_failure(&self, child: &ActorRef, table_parent: Option<&ActorRef>) -> bool {
    if self.user_guardian_cannot_decide() || !self.has_entry(child) {
      return false;
    }
    match table_parent {
      | Some(parent) => self.is_child_in_table(parent, child),
      | None => self.tree.child_of(&self.user_guardian().path(), child.path().name()).as_ref() == Some(child),
    }
  }

  /// Handles a child's Failed on /user's turn, after the child returns its cell.
  fn decide_user_failure(&self, failure: Failure, table_parent: Option<&ActorRef>) {
    let child = &failure.child;
    if !self.can_decide_user_failure(child, table_parent) {
      return;
    }
    let previous = self.inner.with(|s| s.replace_user_guardian_failure_sender(child));
    drop(previous);
    let inputs = self.decision_inputs(self.user_guardian(), &failure, false);
    let supervision_context =
      SupervisionContext::new(self.non_cell_is_watching(self.user_guardian(), child), self.actor_kind_of(child));
    let decision = self.choose_decision(supervision_context, &failure, &inputs);
    if !self.can_decide_user_failure(child, table_parent) {
      return;
    }
    match decision {
      | Decision::Apply(directive, strategy, all_for_one) => {
        let domain_directive = directive.to_domain();
        match self.should_log_supervision_failure_catching(&strategy, &failure, domain_directive) {
          | Ok(true) => self.log_supervision_failure(&failure, domain_directive),
          | Ok(false) => {},
          | Err((message, cause_type, payload)) => {
            self.guardian_failed(
              self.user_guardian(),
              cause_type,
              message.as_deref(),
              payload.map(ErrorCause::from_payload),
            );
            return;
          },
        }
        let local = match directive {
          | Directive::Escalate => {
            self.guardian_failed_with_failure(self.user_guardian(), &failure);
            return;
          },
          | Directive::Resume => LocalDirective::Resume,
          | Directive::Restart => LocalDirective::Restart,
          | Directive::Stop => LocalDirective::Stop,
        };
        if self.can_decide_user_failure(child, table_parent) {
          self.apply_directive(table_parent, &failure, local, &strategy, all_for_one, RestartCause::of(&failure));
        }
      },
      | Decision::DeciderPanicked { message, cause_type, payload } => {
        self.guardian_failed(
          self.user_guardian(),
          cause_type,
          message.as_deref(),
          payload.map(ErrorCause::from_payload),
        );
      },
    }
  }

  /// Handles the `Failed` of a child in the run of `cell`, its parent
  /// (Pekko's `handleFailure`).
  ///
  /// A failure of a child that is no longer in the table, under the same
  /// identifier and generation, is dropped. The decider runs under the
  /// catcher. The chosen strategy controls whether the failure is logged.
  /// The directive is applied: a restart sends the child a
  /// `Recreate`, a stop sends it a `Terminate`, a resume sends it a `Resume`
  /// with the failure's cause, and a decider panic fails the parent in this
  /// run using the retained failure envelope.
  fn handle_failed(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, failure: Failure) {
    let self_ref = cell.self_ref();
    let failed_msg = Message::new(failure.clone());
    let message_type = failed_msg.payload_type_name();
    cell.set_failed_message(Some(FailedMessage {
      sender: failure.child.clone(),
      message: Some(failed_msg),
      message_type,
      is_child_failure: true,
    }));
    if !self.is_child_in_table(&self_ref, &failure.child) {
      return;
    }
    let inputs = self.decision_inputs(&self_ref, &failure, cell.parent().is_some());
    let supervision_context = self.supervision_context(cell, &failure.child);
    match self.choose_decision(supervision_context, &failure, &inputs) {
      | Decision::Apply(directive, strategy, all_for_one) => {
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
              cause_payload: payload.map(ErrorCause::from_payload),
              original_actor: None,
              initialization_path: None,
              restart_cause: None,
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
      },
      | Decision::DeciderPanicked { message, cause_type, payload } => {
        let own_failure = Failure {
          child: self_ref,
          kind: FailureKind::MessageHandling,
          cause_name: cause_type,
          message,
          cause_type,
          cause_payload: payload.map(ErrorCause::from_payload),
          original_actor: None,
          initialization_path: None,
          restart_cause: None,
          escalation: false,
        };
        self.handle_invoke_failure(cell, mailbox, own_failure, &[]);
      },
    }
  }

  /// Decides for `failure` on the spot, for a guardian, which has no mailbox
  /// of its own to run the decision in.
  ///
  /// Applies the directive as a parent's run does. When logging is enabled,
  /// a local `Resume`, `Restart`, or `Stop` also publishes the failure.
  /// A guardian that selects `Escalate` takes no local action and passes
  /// the original failure to its supervisor. A decider panic here has no
  /// parent run to fail in: the panic is published, and a child with an
  /// instance is resumed with the cause of its failure, while a child whose
  /// start failed is left as it is.
  ///
  /// A guardian decides nothing more once it has failed or stops. In Pekko it
  /// is suspended then (`dungeon/FaultHandling.scala:200-203`, `:215-218`), so
  /// it keeps the `Failed` aside (`ActorCell.scala:501-519`). Its end discards
  /// what it has kept (`dungeon/FaultHandling.scala:274`,
  /// `ActorCell.scala:741-742`) before `:548-550` sends the rest to the dead
  /// letters, so no dead letter tells of the failure either.
  fn inline_decide(&self, cell: &mut ActorCell, failure: Failure, parent: ActorRef) {
    if self.is_suspended_guardian(&parent) {
      return;
    }
    let inputs = self.decision_inputs(&parent, &failure, false);
    let supervision_context =
      SupervisionContext::new(self.non_cell_is_watching(&parent, &failure.child), self.actor_kind_of(&failure.child));
    match self.choose_decision(supervision_context, &failure, &inputs) {
      | Decision::Apply(directive, strategy, all_for_one) => {
        let domain_directive = directive.to_domain();
        match self.should_log_supervision_failure_catching(&strategy, &failure, domain_directive) {
          | Ok(true) => self.log_supervision_failure(&failure, domain_directive),
          | Ok(false) => {},
          | Err((message, cause_type, payload)) => {
            self.publish_child_failure(
              &failure.child,
              cause_type,
              message.as_deref(),
              payload.map(ErrorCause::from_payload),
            );
            if cell.is_created() {
              self.send_all(SupervisionSends::resume_failed(&failure.child, RestartCause::of(&failure)));
            }
            return;
          },
        }
        let local = match directive {
          | Directive::Escalate => {
            if Self::same_watch_target(&parent, &self.system_guardian)
              || Self::same_watch_target(&parent, &self.root_guardian)
            {
              self.guardian_failed_with_failure(&parent, &failure);
            }
            return;
          },
          | Directive::Resume => LocalDirective::Resume,
          | Directive::Restart => LocalDirective::Restart,
          | Directive::Stop => LocalDirective::Stop,
        };
        let cause = RestartCause::of(&failure);
        self.apply_directive(Some(&parent), &failure, local, &strategy, all_for_one, cause);
      },
      | Decision::DeciderPanicked { message, cause_type, payload } => {
        self.publish_child_failure(
          &failure.child,
          cause_type,
          message.as_deref(),
          payload.map(ErrorCause::from_payload),
        );
        if cell.is_created() {
          self.send_all(SupervisionSends::resume_failed(&failure.child, RestartCause::of(&failure)));
        }
      },
    }
  }

  /// Reads what the decision for `failure` of a child in the table of
  /// `table_parent` is made from.
  fn decision_inputs(&self, table_parent: &ActorRef, failure: &Failure, parent_not_top: bool) -> DecisionInputs {
    self.inner.with(|s| {
      let governing = if self.builtin_user_guardian() == Some(table_parent) {
        Some(s.guardian_strategy.clone())
      } else {
        s.parent_entry(table_parent).map(|entry| entry.strategy.clone())
      };
      let spawn_strategy = s
        .parent_entry(table_parent)
        .and_then(|entry| entry.child_record(&failure.child))
        .and_then(|record| record.spawn_strategy.clone());
      DecisionInputs { governing, spawn_strategy, escalation: failure.escalation, parent_not_top }
    })
  }

  fn non_cell_is_watching(&self, watcher: &ActorRef, target: &ActorRef) -> bool {
    self.inner.with(|s| {
      s.non_cell_watching.iter().any(|entry| {
        Self::same_watch_target(&entry.watcher, watcher) && Self::same_watch_target(&entry.watchee, target)
      })
    })
  }

  fn actor_kind_of(&self, actor: &ActorRef) -> ActorKind {
    self.inner.with(|s| s.actors.get(&actor.key()).map(|entry| entry.actor_kind).unwrap_or(ActorKind::Classic))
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
        Decision::Apply(strategy.decide(kind), strategy, AllForOne::None)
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
      | Ok(directive) => Decision::Apply(directive, strategy, all_for_one),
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
              if !self.can_decide_user_failure(child, table_parent) {
                return;
              }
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
      let children = AllForOneChildren::by_name(self.inner.with(|s| {
        s.parent_entry(parent)
          .map(|entry| {
            entry.children.iter().map(|record| (record.child.path().name().to_string(), record.child.clone())).collect()
          })
          .unwrap_or_default()
      }));
      let permitted = if consumes_budget {
        match strategy.restart_permission() {
          | Some((limit, window)) => {
            let now = self.restart_permission_time(limit, window);
            if user_decision && !self.can_decide_user_failure(child, table_parent) {
              return;
            }
            self.inner.with(|s| {
              let mut granted = true;
              for sibling in children.iter() {
                let mut history = s
                  .parent_entry(parent)
                  .and_then(|entry| entry.child_record(sibling))
                  .map(|record| record.history)
                  .unwrap_or_default();
                let allowed = history.request_permission(limit, window, now);
                if let Some(entry) = s.parent_entry_mut(parent) {
                  if let Some(record) = entry.child_record_mut(sibling) {
                    record.history = history;
                  }
                }
                if !allowed {
                  granted = false;
                  break;
                }
              }
              granted
            })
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
          if user_decision && !self.can_decide_user_failure(child, table_parent) {
            return;
          }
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
    self.inner.with(|s| match s.restart_history_mut(table_parent, child) {
      | Some(history) => history.request_permission(limit, window, now),
      | None if table_parent.is_some_and(|parent| !self.is_user_guardian(parent)) => {
        RestartHistory::new().request_permission(limit, window, now)
      },
      | None => false,
    })
  }

  /// Records one plain restart request of `child` against its record.
  fn record_plain_for(&self, table_parent: Option<&ActorRef>, child: &ActorRef) {
    self.inner.with(|s| {
      if let Some(history) = s.restart_history_mut(table_parent, child) {
        history.record_plain();
      }
    });
  }

  /// Asks `strategy` for the directive for `child`, catching a decider panic.
  fn decide_catching(
    &self,
    strategy: SupervisorStrategy,
    supervision_context: SupervisionContext,
    child: &ActorRef,
    cause: &FailureCause,
  ) -> Result<Directive, DeciderFailure> {
    let catcher = self.failure_catcher();
    let Some(catcher) = catcher else {
      return Ok(strategy.decide_for_child_with_context(supervision_context, child, cause));
    };
    let mut directive = Directive::Escalate;
    let outcome = catcher.run(&mut || {
      directive = strategy.decide_for_child_with_context(supervision_context, child, cause);
    });
    match outcome {
      | RunOutcome::Completed => Ok(directive),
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
  }

  /// Retries the start of `cell`, which has no instance (Pekko's `faultCreate`).
  fn fault_create(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>) {
    cell.local.reset_incarnation();
    let self_ref = cell.self_ref();
    if self.stop_children_and_wait(&self_ref, WaitReason::Creation) {
      return;
    }
    self.finish_create(cell, mailbox);
  }

  /// Runs the start of `cell` whose children of the failed attempt have gone.
  fn finish_create(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>) {
    let self_ref = cell.self_ref();
    let retry = self.inner.with(|s| match s.actors.get_mut(&self_ref.key()) {
      | Some(entry) if matches!(entry.deferred_pool, Some(DeferredPool::Retry(_))) => entry.deferred_pool.take(),
      | _ => None,
    });
    if let Some(DeferredPool::Retry(plan)) = retry {
      if let Some(resizable) = plan.endpoint.resizable() {
        resizable.reset_initial_resize();
      }
      let retry_plan = plan.clone();
      if let Err(error) = self.start_planned_pool(&self_ref, *plan) {
        cell.fail_creation(Box::new(error));
        self_ref.clear_routed_routees();
        let displaced = self.inner.with(|s| match s.actors.get_mut(&self_ref.key()) {
          | Some(entry) => entry.deferred_pool.replace(DeferredPool::Retry(retry_plan)),
          | None => Some(DeferredPool::Retry(retry_plan)),
        });
        drop(displaced);
      } else {
        self_ref.open_routing_if_empty();
      }
    }
    cell.take_start_failure();
    mailbox.resume();
    cell.set_perpetrator(None);
    self.ensure_parent_entry(self_ref);
    self.create_now(cell, mailbox, false);
  }

  /// Runs the first half of a restart of `cell` in its own run (Pekko's `faultRecreate`).
  ///
  /// `pre_restart` sees the sender in the cell's [`FailedMessage`], or dead
  /// letters if the cell has no record. The first half clears the record
  /// before waiting for children to stop, as Pekko's `clearActorFields` does.
  ///
  /// A restart that reaches an actor whose mailbox is not suspended fails the
  /// actor after `pre_restart`, as Pekko's `assert(mailbox.isSuspended)`
  /// (`dungeon/FaultHandling.scala:113`) does in `systemInvoke`: the failure
  /// goes to the parent and the second half does not run. The instance stays,
  /// so the next `Recreate` runs `pre_restart` again.
  fn fault_recreate(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, cause: RestartCause) {
    if !cell.is_created() {
      self.publish_create_conversion(cell, "Recreate", Some(&cause));
      self.fault_create(cell, mailbox);
      return;
    }
    let target = cell.self_ref();
    if self.is_waiting(&target) {
      self.fault_resume(cell, mailbox, None);
      return;
    }
    if self.is_debug_lifecycle() {
      self.publish_debug(&target, "restarting");
    }
    self.unstash_cell(cell);
    let reason = Self::restart_reason(&target, &cause);
    let catcher = self.failure_catcher();
    let mut old_stack = cell.take_stack();
    let mut local = cell.take_local_state();
    local.cancel_all_timers();
    let frame = cell.enter_hook_frame();
    let hook_sender = cell.failed_sender().unwrap_or_else(|| self.dead_letters());
    let failed_message = cell.failed_message();
    let pre_restart_failed = if cell.is_failed_fatally() {
      HookOutcome::Completed
    } else {
      let mut context = ActorContext::new(&target, hook_sender, self, &mut old_stack, &mut local);
      run_actor_hook(catcher, false, || cell.pre_restart(&mut context, &reason, failed_message.as_ref()))
    };
    cell.restore_local_state(local);
    drop(frame);
    if let HookOutcome::Failed { message, cause: pre_cause, .. } = pre_restart_failed {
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
      if let Some(captured) = pre_cause {
        event = event.with_captured_cause(captured);
      }
      // `faultRecreate` logs it through `ActorCell.publish`
      // (dungeon/FaultHandling.scala:105-108).
      self.publish_as_cell(event);
    }
    cell.set_failed_message(None);
    if !mailbox.is_suspended() {
      // `clearActorFields` empties the behaviour stack (`ActorCell.scala:737-740`).
      drop(old_stack);
      self.fail_unsuspended_restart(cell, mailbox);
      return;
    }
    cell.restore_stack(old_stack);
    let (waits, displaced) = self.inner.with(|s| {
      let waits = s.parent_entry(&target).is_some_and(|entry| !entry.dying.is_empty());
      let displaced = if waits {
        s.parent_entry_mut(&target).and_then(|entry| entry.waiting.replace(WaitReason::Recreation(cause.clone())))
      } else {
        None
      };
      (waits, displaced)
    });
    drop(displaced);
    if waits {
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
      cause_payload: None,
      original_actor: None,
      initialization_path: None,
      restart_cause: None,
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
    let old_stack = cell.take_stack();
    let mut local = cell.take_local_state();
    local.reset_incarnation();
    let catcher = self.failure_catcher();
    let mut stack = BehaviorStack::new();
    let frame = cell.enter_hook_frame();
    let dead_letters = self.dead_letters();
    let reason = Self::restart_reason(&target, &cause);
    let restarted = {
      let mut context = ActorContext::new(&target, dead_letters, self, &mut stack, &mut local);
      run_actor_hook(catcher, false, || cell.restart(&mut context, &reason))
    };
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
            cell.set_failed_message(None);
            drop(cell.take_stack());
            let failure = Failure {
              child: target.clone(),
              kind: FailureKind::PostRestart,
              cause_name: POST_RESTART_CAUSE,
              message: Some(message),
              cause_type: any::type_name::<String>(),
              cause_payload: None,
              original_actor: None,
              initialization_path: None,
              restart_cause: Some(Box::new((target.path(), cause.clone()))),
              escalation: false,
            };
            self.handle_invoke_failure(cell, mailbox, failure, &survivors);
          } else {
            panic!("{message}");
          }
        },
      },
      | HookOutcome::Failed { message, cause_type, cause: restart_cause, .. } => {
        cell.mark_failed_fatally();
        cell.set_failed_message(None);
        drop(cell.take_stack());
        let failure = Failure {
          child: target.clone(),
          kind: FailureKind::PostRestart,
          cause_name: POST_RESTART_CAUSE,
          message,
          cause_type,
          cause_payload: restart_cause,
          original_actor: None,
          initialization_path: None,
          restart_cause: Some(Box::new((target.path(), cause.clone()))),
          escalation: false,
        };
        self.handle_invoke_failure(cell, mailbox, failure, &survivors);
      },
    }
    // A failure handled inline can release its cause before the old behaviour is dropped.
    drop(old_stack);
    drop(cause);
  }

  /// Builds an `Error` event with `cause_name` and `message`, raised by
  /// `target`, keeping `cause_payload` as the concrete value when the failure
  /// has one.
  fn failure_reason(
    target: &ActorRef,
    cause_name: &str,
    message: Option<&str>,
    cause_payload: Option<ErrorCause>,
    (initialization_path, wrapper): (Option<&ActorPath>, InitializationWrapper),
  ) -> Error {
    let mut event = if cause_name == ACTOR_INITIALIZATION_CAUSE {
      let target_path = target.path();
      let origin = initialization_path.unwrap_or(&target_path);
      let cause_message = wrapper.cause_message(origin, message);
      Error::with_cause_and_message(
        cause_name.to_string(),
        Some(cause_message),
        target.path().to_string(),
        ACTOR_LOG_CLASS,
        message,
      )
    } else {
      // `logFailure` logs `cause.getMessage`, which is also the cause's own
      // message (FaultHandling.scala:404-420).
      Error::with_cause_and_message(
        cause_name.to_string(),
        message.map(String::from),
        target.path().to_string(),
        ACTOR_LOG_CLASS,
        message,
      )
    };
    if let Some(cause) = cause_payload {
      event = event.with_captured_cause(cause);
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
    let event =
      Self::failure_reason(target, cause_name, message, cause_payload, (None, InitializationWrapper::Creation));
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
    let event =
      Self::failure_reason(target, cause_name, message, cause_payload, (None, InitializationWrapper::Creation));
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
      let warning =
        Warning::without_cause(failure.child.path().to_string(), ACTOR_LOG_CLASS, failure.message.as_deref());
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
    let event = Self::failure_reason(
      target,
      failure.cause_name,
      failure.message.as_deref(),
      failure.cause_payload.clone(),
      (failure.initialization_origin(), failure.initialization_wrapper()),
    );
    self.publish_as_cell(event);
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
    if let Some(cause) = failure.cause_payload.clone() {
      event = event.with_captured_cause(cause);
    }
    self.publish_as_cell(event);
  }

  /// Returns the cause a parent's decider receives for `failure`.
  ///
  /// The value is the one the failure carries, shared with the `Error` event
  /// the parent publishes. An initialization failure and a failed restart are
  /// the wrappers Pekko raises (`ActorInitializationException`,
  /// `PostRestartException`) around the actor's own cause; a `Kill` is an
  /// [`ActorKilledException`].
  fn failure_cause(failure: &Failure) -> FailureCause {
    let thrown = |kind| FailureCause::thrown(kind, failure.message.clone(), failure.cause_payload.clone());
    match failure.kind {
      | FailureKind::Initialization => {
        let child = failure.child.path();
        let origin = failure.initialization_origin().or(failure.original_actor.as_ref()).unwrap_or(&child);
        FailureCause::from_chain(vec![Self::initialization_link(
          failure.initialization_wrapper(),
          origin,
          failure.message.as_deref(),
          thrown(FailureKind::MessageHandling),
        )])
      },
      | FailureKind::PostRestart => {
        let actor_path =
          failure.restart_cause.as_deref().map_or_else(|| failure.child.path(), |(path, _)| path.clone());
        let mut chain = vec![CauseLink::wrapping(
          FailureKind::PostRestart,
          Self::post_restart_cause_message(failure),
          actor_path,
          thrown(FailureKind::MessageHandling),
        )];
        if let Some((path, original)) = failure.restart_cause.as_deref() {
          Self::push_restart_causes(&mut chain, path, original);
        }
        FailureCause::from_chain(chain)
      },
      | FailureKind::Killed => Self::killed_cause(failure.message.as_deref(), failure.cause_payload.clone()),
      | kind => thrown(kind),
    }
  }

  /// Returns the link for a failure to initialize the actor at `origin`,
  /// around `thrown` when `wrapper` has a cause.
  fn initialization_link(
    wrapper: InitializationWrapper,
    origin: &ActorPath,
    message: Option<&str>,
    thrown: FailureCause,
  ) -> CauseLink {
    let text = wrapper.cause_message(origin, message);
    match wrapper {
      | InitializationWrapper::WrongQueue => CauseLink::uncaused(FailureKind::Initialization, text, origin.clone()),
      | InitializationWrapper::Creation | InitializationWrapper::CellCreation => {
        CauseLink::wrapping(FailureKind::Initialization, text, origin.clone(), thrown)
      },
    }
  }

  /// Appends to `chain` the cause a restart answered and, while that cause
  /// is a failed restart, the causes it wraps in turn, as
  /// `PostRestartException.originalCause` nests them.
  ///
  /// `fallback_path` names the actor of a failed restart whose own path was
  /// not recorded. The loop keeps the stack flat however long the chain is.
  fn push_restart_causes(chain: &mut Vec<CauseLink>, fallback_path: &ActorPath, cause: &RestartCause) {
    let mut current = cause;
    let mut rest = cause.message.caused_by();
    loop {
      let thrown =
        |kind| FailureCause::thrown(kind, current.message.text().map(String::from), current.cause_payload.clone());
      let link = match current.cause_name {
        | ACTOR_INITIALIZATION_CAUSE => {
          let origin = current.origin_path().unwrap_or(fallback_path);
          Self::initialization_link(
            current.initialization_wrapper(),
            origin,
            current.message.text(),
            thrown(FailureKind::MessageHandling),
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
          current.message.text().map(String::from),
          Some(Self::killed_value(current.message.text(), current.cause_payload.clone())),
        ),
        | DEATH_PACT_CAUSE => CauseLink::thrown(
          FailureKind::DeathPact,
          current.message.text().map(String::from),
          current.cause_payload.clone(),
        ),
        | ASSERTION_ERROR_CAUSE => CauseLink::thrown(
          FailureKind::NonException,
          current.message.text().map(String::from),
          current.cause_payload.clone(),
        ),
        | _ => CauseLink::thrown(
          FailureKind::MessageHandling,
          current.message.text().map(String::from),
          current.cause_payload.clone(),
        ),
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
  /// [`ActorKilledException`] Pekko throws for it.
  fn killed_cause(message: Option<&str>, value: Option<ErrorCause>) -> FailureCause {
    FailureCause::thrown(FailureKind::Killed, message.map(String::from), Some(Self::killed_value(message, value)))
  }

  fn killed_value(message: Option<&str>, value: Option<ErrorCause>) -> ErrorCause {
    value.unwrap_or_else(|| {
      ErrorCause::from_payload(Box::new(ActorKilledException::new(message.unwrap_or(ACTOR_KILLED_MESSAGE))))
    })
  }

  pub(crate) fn post_restart_cause_message(failure: &Failure) -> String {
    let restart = failure.restart_cause.as_deref();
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
        let cause_message = cause.initialization_wrapper().cause_message(origin, cause.message.text());
        format!("changing {action} into Create after {}: {cause_message}", cause.cause_name)
      },
      | Some(cause) => format!("changing {action} into Create after {cause}"),
    };
    let event = Error::new(cell.self_ref().path().to_string(), ACTOR_LOG_CLASS, &message);
    self.publish_failure_event(event);
  }

  /// Tells the watchers of a target without a cell.
  pub(super) fn notify_non_cell_watchers(
    &self,
    target: &ActorRef,
    existence_confirmed: bool,
    address_terminated: bool,
  ) {
    let watched_by = self.inner.with(|s| s.take_non_cell_watchers(target));
    self.tell_non_cell_watchers(target, watched_by, existence_confirmed, address_terminated);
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

  /// Tells the watchers of the stopping `cell` that it died.
  fn tell_watchers_we_died(&self, cell: &mut ActorCell, parent_notified_via_dwn: bool, user_parent_notified: bool) {
    let target = cell.self_ref();
    let parent = if parent_notified_via_dwn { cell.parent() } else { None };
    for watcher in cell.death_watch_mut().take_watchers() {
      if parent.as_ref() == Some(&watcher) || (user_parent_notified && self.is_user_guardian(&watcher)) {
        continue;
      }
      self.send_system_message(
        &watcher,
        SystemMessage::DeathWatchNotification {
          actor: target.clone(),
          existence_confirmed: true,
          address_terminated: false,
        },
      );
    }
  }

  /// Returns the execution context the system's boundary names for the
  /// caller (`ShardBoundary::reentry_context_id`).
  pub(crate) fn boundary_reentry_context_id(&self) -> Option<usize> {
    self.boundary.reentry_context_id()
  }

  /// Releases the delivery count for an accepted notice that was removed.
  pub(crate) fn account_for_removed_notice(&self, notice: Option<&TerminatedNotice>) {
    self.subtract_queued_notices(usize::from(notice.is_some_and(TerminatedNotice::is_queued)));
  }

  fn subtract_queued_notices(&self, count: usize) {
    if count != 0 {
      self.queued_notices.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| Some(n.saturating_sub(count))).ok();
    }
  }

  /// The original and a detached reference can compare equal while addressing
  /// different delivery boundaries.
  pub(super) fn same_watch_target(watched: &ActorRef, target: &ActorRef) -> bool {
    watched == target && watched.shares_endpoint_with(target)
  }
}

impl Executor {
  /// Lends the executor behind `gate` to `work`.
  ///
  /// A call takes the permit of the system for its duration. A call made by
  /// a thread that already holds the permit further out on its call stack,
  /// as an actor's `receive` does when it calls back into its system, reuses
  /// it and runs `work` on the same shared executor, as Pekko lets `receive` reach the
  /// system (`ActorCell.scala:568-585`). Another thread is refused at once
  /// with "already borrowed: re-entrant or concurrent use", unless the
  /// system's setup holds `DispatcherPrerequisites`: then it waits for the
  /// permit (#256, `GatedExecutor::take_permit`). A call reuses the permit
  /// when the gate records the caller's
  /// execution context as its holder. The execution host names the context:
  /// a `std` build names each thread, whatever the boundary names (#688). A
  /// host that cannot tell contexts apart, as in a `no_std` build, leaves it
  /// to the context the boundary names (`ShardBoundary::reentry_context_id`),
  /// and a call is refused when neither names one (#689).
  /// Runs `work` on `executor`, settling deferred termination, fatal shutdown,
  /// and system termination callbacks outside locks (#1224).
  pub(crate) fn lend<R>(executor: &Executor, work: impl FnOnce(&Executor) -> R) -> R {
    // Declared first, so it looks after everything the call does.
    let _wake = WakeWaiters { shared: executor };
    let result = match catch_unwind(|| {
      if executor.fatal.load(Ordering::Acquire) {
        executor.finish_fatal_if_idle();
      }
      executor.settle_after_run();
      work(executor)
    }) {
      | Err(payload) if !executor.request_fatal_termination() => execution_host::resume_panic(payload),
      | result => result,
    };
    executor.finish_fatal_termination();
    executor.finish_if_ready();
    let (callbacks, pending_completion) = executor.take_deferred_end();
    let pending_completion = pending_completion.then(|| executor.pending_completion());
    let has_deferred = pending_completion.is_some() || !callbacks.is_empty();
    let deferred_completion =
      has_deferred.then(|| (executor.enter_deferred_completion(), executor.enter_teardown_context()));
    let finish_on_drop = FinishOnDrop { shared: executor, pending: pending_completion };
    let run_callbacks = || executor.run_system_termination_callbacks(callbacks);
    let result = match result {
      | Ok(value) => {
        run_callbacks();
        value
      },
      | Err(payload) => {
        execution_host::ignore_unwind(run_callbacks);
        execution_host::ignore_unwind(|| drop(finish_on_drop));
        execution_host::ignore_unwind(|| drop(deferred_completion));
        execution_host::resume_panic(payload);
      },
    };
    drop(finish_on_drop);
    drop(deferred_completion);
    result
  }

  /// Registers `callback` to run once when the system behind `executor`
  /// terminates.
  ///
  /// The registration is refused once the callbacks have started, as Pekko's
  /// `TerminationCallbacks.add` refuses (`ActorSystem.scala:1335-1363`). A
  /// refused callback never runs, and it is dropped after the lend returns so
  /// a capture whose `Drop` calls the system back returns (#1414).
  pub(crate) fn register_on_termination<F>(executor: &Executor, callback: F) -> Result<(), RejectedExecutionException>
  where
    F: FnOnce() + Send + 'static,
  {
    Self::lend(executor, |executor| executor.register_system_termination(callback)).map_err(|(error, refused)| {
      drop(refused);
      error
    })
  }

  /// Makes the tickets for the pools of the system `gate`. A ticket that
  /// outlives its system does nothing.
  pub(super) fn ticket_maker(gate: Weak<Self>) -> TicketMaker<ActorCell> {
    Box::new(move |slot, named| {
      let gate = gate.clone();
      Runnable::new(move || {
        if let Some(gate) = gate.upgrade() {
          Self::run_pooled_ticket(&gate, slot, named);
        }
      })
    })
  }

  /// Runs one pooled ticket for `slot`, which names the run `named` when it
  /// is for one, directly on the worker thread (#1224).
  fn run_pooled_ticket(executor: &Executor, slot: usize, named: Option<RunRef<ActorCell>>) {
    let pending = Self::lend(executor, |executor| {
      executor.run_ticket(slot, named);
      executor.settle_after_run();
      executor.hand_boundary_to_pool();
      executor.take_unsubscriber_debug()
    });
    if let Some(publication) = pending {
      publication.publish(Some(executor));
    }
  }

  /// Moves the end of the system on where a thread of the pools has drained
  /// the internal tasks, as it does where a run returns (#2317).
  pub(super) fn settle_on_pool(executor: &Executor) {
    Self::lend(executor, |executor| {
      executor.settle_after_run();
      executor.hand_boundary_to_pool();
    });
  }

  /// Drives the system with `run`, and runs the internal tasks that wait
  /// outside its permit, until neither finds more.
  pub(crate) fn drain(executor: &Executor, run: impl Fn(&Executor)) {
    loop {
      executor.drain_internal_tasks();
      Self::run_and_publish(executor, &run);
      if !executor.has_internal_tasks() {
        return;
      }
    }
  }

  /// Drives the system with `run`, and publishes each unsubscriber debug event
  /// it stops for outside the system's permit before it goes on.
  pub(crate) fn run_and_publish(executor: &Executor, run: impl Fn(&Executor)) {
    let step = |executor: &Executor| {
      run(executor);
      executor.take_unsubscriber_debug()
    };
    while let Some(publication) = Self::lend(executor, step) {
      publication.publish(Some(executor));
    }
  }

  /// Runs the system termination callbacks, the last registered first. One
  /// that panics under the failure catcher is reported and the rest still
  /// run, as each Pekko callback runs in its own `Future.andThen`
  /// (`ActorSystem.scala:1335-1363`).
  fn run_system_termination_callbacks(&self, callbacks: Vec<SystemTerminationCallback>) {
    for callback in callbacks.into_iter().rev() {
      match self.failure_catcher() {
        | Some(catcher) => {
          let mut slot = Some(callback);
          let mut body = move || {
            if let Some(callback) = slot.take() {
              callback();
            }
          };
          if let RunOutcome::Failed { message, cause_type, payload } = catcher.run(&mut body) {
            self.report_termination_callback_failure(message, cause_type, payload, catcher);
          }
        },
        | None => callback(),
      }
    }
  }
}

/// Wakes the callers that wait for the end of the system when a call into it
/// ends, also when it unwinds.
///
/// What such a caller waits for ends inside a call: a run or a task that ends
/// wakes it by itself when it is the last one, and the rest, a drive, a
/// callback, the close, a poll of the boundary, lets go before its call ends.
/// While other work is live the caller only waits on, so nobody is woken,
/// unless a timer has become the earliest one: the caller fires the timers.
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
  owed: &'a mut bool,
  armed: bool,
}

impl Drop for TerminationCallbackDriver<'_> {
  fn drop(&mut self) {
    if self.armed {
      self.shared.inner.with(|s| {
        s.driving_termination_callbacks = false;
        *self.owed |= s.lifecycle.finish_callbacks();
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

struct BoundaryPollGuard<'a> {
  owner: &'a AtomicUsize,
  /// Whether no call further out on the stack of this context has a guard.
  outermost: bool,
}

impl Drop for BoundaryPollGuard<'_> {
  fn drop(&mut self) {
    // A caller that waits for the end reads this without a lock, and the call
    // that polls looks for a sleeper once it ends ([`SettleAttention`]).
    if self.outermost {
      self.owner.store(0, Ordering::SeqCst);
    }
  }
}

struct FatalCleanupGuard<'a> {
  shared: &'a SharedTables,
}

impl Drop for FatalCleanupGuard<'_> {
  fn drop(&mut self) {
    self.shared.inner.with(|s| {
      s.fatal_cleanup_in_progress = false;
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

/// Gives up the release of held unsubscriber deaths when a handler unwinds
/// out of it and puts a new release at the head of the dispatcher, so the
/// deaths still held are handed over by the next driver, in order. A
/// release that returns clears it.
struct DeathReleaseGuard<'a> {
  shared: &'a SharedTables,
  unsubscriber: Option<ActorRef>,
}

impl Drop for DeathReleaseGuard<'_> {
  fn drop(&mut self) {
    let Some(unsubscriber) = self.unsubscriber.take() else {
      return;
    };
    self.shared.inner.with(|s| {
      if let Some(deaths) = s.unsubscriber_deaths.iter_mut().find(|deaths| deaths.unsubscriber == unsubscriber) {
        deaths.releasing = false;
      }
    });
    self.shared.manual.prepend(ManualTask::ReleaseDeaths(unsubscriber));
  }
}

pub(super) struct InRunGuard<'a> {
  shared: &'a SharedTables,
  context: Option<usize>,
  left: bool,
}

impl<'a> InRunGuard<'a> {
  pub(super) fn try_enter(shared: &'a SharedTables) -> Option<Self> {
    let context = shared.effective_context_id();
    let entered = shared.inner.with(|s| {
      if shared.routes_closed.load(Ordering::SeqCst) {
        return false;
      }
      s.active_runs += 1;
      s.run_frames.push((context.unwrap_or(0), None));
      true
    });
    entered.then(|| Self { shared, context, left: false })
  }

  pub(super) fn finish(mut self) -> bool {
    self.leave()
  }

  /// Leaves the frame, and returns whether that gave a caller's drive a task
  /// it can run.
  ///
  /// A failure that `/user` decides waits for the end of the run it comes
  /// from. It is handed over while the frame still counts, so a ticket marks
  /// a hand-over that unwinds as it marks a delivery that does.
  fn leave(&mut self) -> bool {
    let mut ready = false;
    while !self.left {
      match self.shared.inner.with(|s| s.leave_run_frame(self.context)) {
        | Some(after_run) => ready |= self.shared.manual.return_run(&after_run),
        | None => self.left = true,
      }
    }
    ready
  }
}

impl Drop for InRunGuard<'_> {
  fn drop(&mut self) {
    self.leave();
  }
}

struct FrameGuard<'a> {
  shared: &'a SharedTables,
  key: ActorKey,
}

impl Drop for FrameGuard<'_> {
  fn drop(&mut self) {
    self.shared.exit_frame(self.key);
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
      self.shared.inner.with(|s| {
        if let Some(position) = s.sync_frames.iter().rposition(|frame| frame.id == self.id) {
          s.sync_frames.remove(position);
        }
      });
    }
  }
}

// Completes the system's termination future when the boundary's own code
// (`close`, `poll`, or the `Drop` of an envelope it returns) unwinds out of
// the end of `stop_all`, without polling the boundary during the unwind.
struct CompleteOnUnwind<'a> {
  shared: &'a SharedTables,
  armed: bool,
}

impl CompleteOnUnwind<'_> {
  fn disarm(mut self) {
    self.armed = false;
  }
}

impl Drop for CompleteOnUnwind<'_> {
  fn drop(&mut self) {
    if self.armed {
      self.shared.publish_or_complete_termination();
    }
  }
}

struct FatalOnUnwind<'a> {
  shared: &'a SharedTables,
  armed: bool,
  delivery: bool,
}

impl<'a> FatalOnUnwind<'a> {
  fn new(shared: &'a SharedTables) -> Self {
    Self { shared, armed: true, delivery: false }
  }

  /// Guards a delivery whose panic is escalated before its drive returns.
  fn delivery(shared: &'a SharedTables) -> Self {
    Self { shared, armed: true, delivery: true }
  }

  fn disarm(mut self) {
    self.armed = false;
  }
}

impl Drop for FatalOnUnwind<'_> {
  fn drop(&mut self) {
    if self.armed {
      self.shared.mark_fatal();
      if self.delivery {
        self.shared.mark_fatal_delivery();
      }
    }
  }
}

type PendingCompletion = (Arc<ReservationTracker>, Option<(TerminationFuture, Terminated)>);

// Stops the scheduler and completes the system's termination future on both
// normal return and unwind from `register_on_termination` callbacks.
struct FinishOnDrop<'a> {
  shared: &'a SharedTables,
  pending: Option<PendingCompletion>,
}

impl Drop for FinishOnDrop<'_> {
  fn drop(&mut self) {
    let completion = CompleteOnDrop(self.pending.take());
    if completion.0.is_some() {
      self.shared.stop_scheduler();
    }
  }
}

// Completes the end also when the scheduler of a user panics while it closes
// on a host that cannot catch the panic.
struct CompleteOnDrop(Option<PendingCompletion>);

impl Drop for CompleteOnDrop {
  fn drop(&mut self) {
    if let Some((reservations, completion)) = self.0.take() {
      reservations.arm_completion(completion);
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

  fn route_closed_system_message(
    &mut self,
    shared: &mut &SharedTables,
    _mailbox: &Mailbox<Self>,
    message: SystemMessage,
  ) {
    let recipient = self.self_ref();
    shared.route_drained_system_message(message, recipient);
  }
}
