// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The tasks of a coordinated shutdown and the run of its phases.

use alloc::boxed::Box;
use alloc::collections::{BTreeMap, VecDeque};
use alloc::format;
use alloc::string::String;
use alloc::task::Wake;
use alloc::vec::Vec;
use core::error::Error;
use core::fmt;
use core::future::{ready, Future};
use core::mem;
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::task::{Context, Poll, Waker};
use core::time::Duration;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::coordinated_shutdown::coordinated_shutdown_future::RunOutcome;
use crate::kernel::actor::actor_system::coordinated_shutdown::shutdown_hook_handle::{
  ActiveHookGuard, ShutdownHookHandle,
};
use crate::kernel::actor::actor_system::coordinated_shutdown::shutdown_task::{TaskFactory, TaskFuture};
use crate::kernel::actor::actor_system::coordinated_shutdown::task_registry::TaskRegistry;
use crate::kernel::actor::actor_system::coordinated_shutdown::termination_watcher::TerminationWatcher;
use crate::kernel::actor::actor_system::coordinated_shutdown::{
  CoordinatedShutdownError, CoordinatedShutdownFuture, CoordinatedShutdownSettings, JvmExitReason, Reason,
  ShutdownPhase,
};
use crate::kernel::actor::actor_system::system_platform::SystemPlatform;
use crate::kernel::actor::actor_system::{ActorSystem, ShutdownHooksSettings, TerminationFuture, WeakActorSystem};
#[cfg(feature = "blocking-api")]
use crate::kernel::actor::actor_system::{SignalWaker, WaitDeadline};
use crate::kernel::actor::extension::Extension;
use crate::kernel::actor::logging::LogLevel;
use crate::kernel::actor::scheduler::{
  AlreadyCancelled, Cancellable, FnSchedulerTask, ScheduleError, Scheduler, TaskExecutor,
};
#[cfg(feature = "blocking-api")]
use crate::kernel::execution_host::wait_time;
use crate::kernel::execution_host::{catch_unwind, ignore_unwind, resume_panic};
use crate::kernel::message::Message;
use crate::kernel::routing::TimeoutException;
use crate::kernel::sync::{Arc, LockCell, Weak};
use fraktor_actor_kernel_domain::actor::SystemTerminateDecision;
#[cfg(feature = "blocking-api")]
use fraktor_actor_port::execution_host;
use fraktor_actor_port::sync::LockFactory;
#[cfg(feature = "blocking-api")]
use fraktor_actor_port::ThreadFactory;
use fraktor_actor_port::{PanicPayload, ProcessExit};

#[cfg(test)]
#[path = "coordinated_shutdown_value_test.rs"]
mod tests;

/// Where the coordinated shutdown publishes its log lines.
pub(crate) type ShutdownLog = Arc<dyn Fn(LogLevel, String) + Send + Sync>;

/// Process-wide flag mirroring Pekko's `@volatile private var runningJvmHook`
/// (`CoordinatedShutdown.scala:188`). Set when a system shutdown hook starts
/// running coordinated shutdown so cleanup does not cancel the active hook and
/// `exit-jvm` (#144) does not exit recursively.
static RUNNING_JVM_HOOK: AtomicBool = AtomicBool::new(false);

/// Returns whether a process shutdown hook is currently running coordinated
/// shutdown.
pub(crate) fn is_running_jvm_hook() -> bool {
  RUNNING_JVM_HOOK.load(Ordering::Acquire)
}

/// The phase whose task terminates the actor system
/// (`PhaseActorSystemTerminate`, `CoordinatedShutdown.scala:96`).
const PHASE_ACTOR_SYSTEM_TERMINATE: &str = "actor-system-terminate";

/// Minimum wait bound for the system JVM shutdown hook
/// (`CoordinatedShutdown.scala:289`).
const MIN_JVM_HOOK_TIMEOUT: Duration = Duration::from_secs(3);

/// Runs the tasks registered in the phases of a shutdown, phase by phase.
///
/// Mirrors `org.apache.pekko.actor.CoordinatedShutdown`
/// (`actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:385-959`)
/// for the registration of tasks and the run of the phases. The extension
/// [`CoordinatedShutdownId`](super::CoordinatedShutdownId) creates it from the
/// [`CoordinatedShutdownSettings`] of the system's setup.
///
/// A task is a function that returns a future. The tasks of a phase start
/// when the phase starts, and the next phase starts when all of them have
/// ended, or when the phase times out. A task that captures the coordinated
/// shutdown to add or cancel tasks should hold a [`Weak`](alloc::sync::Weak) reference: the
/// shutdown owns its tasks until they start.
///
/// A wake of a task's future queues its poll and dispatches the drive on
/// the shutdown's executor (the system's internal dispatcher), so a waker
/// never polls the future synchronously on the waking thread. A panic
/// in a task's function or future is the failure of the task, as an
/// exception is in the original, when the execution host catches panics (a
/// host on the standard library does). On a host that catches nothing, the
/// panic unwinds to the caller that drove the run, the task never ends, and
/// its phase ends at its timeout.
pub struct CoordinatedShutdown {
  shared: Arc<Shared>,
}

impl Extension for CoordinatedShutdown {}

impl CoordinatedShutdown {
  pub(crate) fn new(
    settings: CoordinatedShutdownSettings,
    scheduler: Arc<dyn Scheduler>,
    executor: Arc<dyn TaskExecutor>,
    log: ShutdownLog,
    system: WeakActorSystem,
    platform: SystemPlatform,
    locks: &'static dyn LockFactory,
  ) -> Self {
    let shared = Arc::new_cyclic(|this| Shared {
      this: this.clone(),
      settings,
      registry: Arc::new(TaskRegistry::new(locks)),
      reason: LockCell::new(locks.new_lock(), "CoordinatedShutdown::reason", None),
      completion: CoordinatedShutdownFuture::new(locks),
      driver: LockCell::new(locks.new_lock(), "CoordinatedShutdown::driver", Driver::default()),
      scheduler,
      executor,
      log,
      terminates_system: AtomicBool::new(false),
      termination_panic: LockCell::new(locks.new_lock(), "CoordinatedShutdown::termination_panic", None),
      system,
      platform,
      termination_watcher: Arc::new(TerminationWatcher::new(locks)),
      actor_system_jvm_hook: LockCell::new(locks.new_lock(), "CoordinatedShutdown::actor_system_jvm_hook", None),
      hook_seq: AtomicUsize::new(0),
      active_hooks: Arc::new(AtomicUsize::new(0)),
    });
    Self { shared }
  }

  pub(in super::super) fn belongs_to(&self, system: &WeakActorSystem) -> bool {
    self.shared.system.same_system(system)
  }

  /// Ties the shutdown to `system`, and adds the task that terminates it to
  /// the `actor-system-terminate` phase.
  ///
  /// Mirrors `initPhaseActorSystemTerminate` (`CoordinatedShutdown.scala:238-276`):
  /// when `terminate-actor-system` holds for the reason of the run, the task
  /// terminates the system and ends when `when_terminated` completes;
  /// otherwise it ends at once. The original's phases always include
  /// `actor-system-terminate`, because they are merged with
  /// `reference.conf`. The port's settings replace the phases, so a shutdown
  /// whose phases leave it out gets no task, as the original's constructor
  /// without `init` does.
  ///
  /// The end of the system closes its scheduler, which runs the phase's
  /// timeout before it is due. As in the original
  /// (`CoordinatedShutdown.scala:745-747`), a timeout of
  /// `actor-system-terminate` that arrives once the system's scheduler has
  /// closed is too early, and the phase waits for the task.
  ///
  /// The system's end can unwind, as the close of a boundary without a
  /// catcher does (#635). The end still completes, so the task waits for it
  /// as usual, and the call that drove the run resumes the unwind once the
  /// run has taken its inputs, as the call that terminated the system did
  /// before the shutdown ran it.
  pub(crate) fn init(&self, system: &ActorSystem) {
    let when_terminated = system.when_terminated();
    self.init_phase_actor_system_terminate(when_terminated.clone());
    let jvm_shutdown_hooks =
      system.setup().get::<ShutdownHooksSettings>().copied().unwrap_or_default().jvm_shutdown_hooks();
    if self.init_jvm_hook(jvm_shutdown_hooks, when_terminated) {
      let this = self.shared.this.clone();
      if system
        .register_on_termination(move || {
          if let Some(shared) = this.upgrade() {
            shared.cleanup_actor_system_jvm_hook();
          }
        })
        .is_err()
      {
        self.shared.cleanup_actor_system_jvm_hook();
      }
    }
  }

  fn init_phase_actor_system_terminate(&self, when_terminated: TerminationFuture) {
    let system = self.shared.system.clone();
    let shared = self.shared.this.clone();
    let added = self.add_task(PHASE_ACTOR_SYSTEM_TERMINATE, "terminate-system", move || {
      let resolved = shared.upgrade().map(|shared| {
        let reason = shared.reason.with(|reason| reason.clone());
        let (r, s) = (reason.as_deref(), &shared.settings);
        let exit = ProcessExitContext {
          exit_code: s.exit_code(r),
          #[cfg(feature = "blocking-api")]
          phase_timeout: s.phases().get(PHASE_ACTOR_SYSTEM_TERMINATE).map_or(Duration::ZERO, ShutdownPhase::timeout),
          process_exit: shared.platform.process_exit(),
          #[cfg(feature = "blocking-api")]
          thread_factory: shared.platform.thread_factory(),
          exited: Arc::new(AtomicBool::new(false)),
        };
        (s.terminate_actor_system(r), s.exit_process(r), exit)
      });
      // The system ends when the task is first polled, after every task of
      // the phase has been started, as the original's `finalTerminate` only
      // starts the end and the other tasks of the phase run beside it.
      async move {
        let Some((terminate_actor_system, exit_process, exit)) = resolved else {
          return Ok(());
        };
        match SystemTerminateDecision::decide(terminate_actor_system, exit_process, is_running_jvm_hook()) {
          | SystemTerminateDecision::DoNothing => Ok(()),
          | SystemTerminateDecision::ExitImmediately => {
            exit.exit_now();
            Ok(())
          },
          | SystemTerminateDecision::TerminateOnly => terminate_system(&system, &shared, when_terminated).await,
          | SystemTerminateDecision::TerminateAndExit => {
            #[cfg(feature = "blocking-api")]
            exit.spawn_timeout_exit_waiter(&when_terminated, wait_time());
            let outcome = terminate_system(&system, &shared, when_terminated).await;
            if outcome.is_ok() && SystemTerminateDecision::should_exit_now(true, is_running_jvm_hook()) {
              exit.exit_now();
            }
            outcome
          },
        }
      }
    });
    self.shared.terminates_system.store(added.is_ok(), Ordering::Release);
  }

  /// Registers the system's process shutdown hook when both
  /// `pekko.jvm-shutdown-hooks` and `run-by-jvm-shutdown-hook` are enabled
  /// (`initJvmHook`, `CoordinatedShutdown.scala:278-296`). Returns `true` when
  /// a live hook was registered and needs termination cleanup.
  fn init_jvm_hook(&self, jvm_shutdown_hooks: bool, when_terminated: TerminationFuture) -> bool {
    if jvm_shutdown_hooks && self.shared.settings.run_by_shutdown_hook() {
      let this = self.shared.this.clone();
      let handle = self.add_cancellable_jvm_shutdown_hook(move || {
        RUNNING_JVM_HOOK.store(true, Ordering::Release);
        if !when_terminated.is_completed() {
          if let Some(shared) = this.upgrade() {
            shared.log(LogLevel::Debug, String::from("Starting coordinated shutdown from JVM shutdown hook"));
            let (future, _started) = shared.run_from_reporting_start(JvmExitReason, None);
            let timeout = shared.total_timeout().max(MIN_JVM_HOOK_TIMEOUT);
            shared.await_jvm_hook_run(future, timeout);
          }
        }
      });
      if !handle.is_cancelled() {
        let replaced = self.shared.actor_system_jvm_hook.with(|slot| slot.replace(handle));
        drop(replaced);
        return true;
      }
    }
    false
  }

  /// Returns whether a run of this shutdown terminates its system, which
  /// holds when its phases include `actor-system-terminate`.
  pub(crate) fn terminates_system(&self) -> bool {
    self.shared.terminates_system.load(Ordering::Acquire)
  }

  /// Adds `task` to `phase` and returns the handle that cancels it.
  ///
  /// Mirrors `CoordinatedShutdown.addCancellableTask`
  /// (`CoordinatedShutdown.scala:564-573`). Adding a task keeps the tasks
  /// already in the phase, and each addition runs once unless it is
  /// cancelled. A task added to a phase that has started does not run.
  ///
  /// # Errors
  ///
  /// Returns [`CoordinatedShutdownError::UnknownTaskPhase`] when `phase` is
  /// neither defined nor named as a dependency, and
  /// [`CoordinatedShutdownError::EmptyTaskName`] when `task_name` is empty.
  pub fn add_cancellable_task<F, T>(
    &self,
    phase: &str,
    task_name: &str,
    task: F,
  ) -> Result<Arc<dyn Cancellable>, CoordinatedShutdownError>
  where
    F: FnOnce() -> T + Send + 'static,
    T: Future<Output = Result<(), Box<dyn Error + Send + Sync>>> + Send + 'static,
  {
    let known_phases = self.known_phases();
    if !known_phases.iter().any(|known| known == phase) {
      return Err(CoordinatedShutdownError::UnknownTaskPhase { phase: String::from(phase), known_phases });
    }
    if task_name.is_empty() {
      return Err(CoordinatedShutdownError::EmptyTaskName);
    }
    let factory: TaskFactory = Box::new(move || -> TaskFuture { Box::pin(task()) });
    let registered: Arc<dyn Cancellable> = self.shared.registry.register(phase, task_name, factory);
    Ok(registered)
  }

  /// Adds `task` to `phase`.
  ///
  /// Mirrors `CoordinatedShutdown.addTask` (`CoordinatedShutdown.scala:605-614`).
  /// A task may add tasks to a later phase, and they run.
  ///
  /// # Errors
  ///
  /// Returns the errors of [`add_cancellable_task`](Self::add_cancellable_task).
  pub fn add_task<F, T>(&self, phase: &str, task_name: &str, task: F) -> Result<(), CoordinatedShutdownError>
  where
    F: FnOnce() -> T + Send + 'static,
    T: Future<Output = Result<(), Box<dyn Error + Send + Sync>>> + Send + 'static,
  {
    self.add_cancellable_task(phase, task_name, task).map(drop)
  }

  /// Adds to `phase` a task that sends `stop_message`, when there is one,
  /// to `actor` and ends when `actor` has ended.
  ///
  /// Mirrors `CoordinatedShutdown.addActorTerminationTask`
  /// (`CoordinatedShutdown.scala:648-656`). The task fails with a
  /// `TimeoutException` when `actor` has not ended within the timeout of
  /// `phase`. The same actor may be waited for by several tasks, in one
  /// phase or in several.
  ///
  /// # Errors
  ///
  /// Returns the errors of [`add_cancellable_task`](Self::add_cancellable_task).
  pub fn add_actor_termination_task(
    &self,
    phase: &str,
    task_name: &str,
    actor: &ActorRef,
    stop_message: Option<Message>,
  ) -> Result<(), CoordinatedShutdownError> {
    let system = self.shared.system.clone();
    let watcher = Arc::clone(&self.shared.termination_watcher);
    let actor = actor.clone();
    let timeout = self.shared.settings.phases().get(phase).map_or(Duration::ZERO, ShutdownPhase::timeout);
    self.add_task(phase, task_name, move || {
      if let Some(message) = stop_message {
        actor.tell(message, system.dead_letters());
      }
      watcher.watch(&system, &actor, timeout)
    })
  }

  /// Returns the reason the run was started with, or `None` before the
  /// first run.
  ///
  /// Mirrors `CoordinatedShutdown.shutdownReason` (`CoordinatedShutdown.scala:682`).
  pub fn shutdown_reason(&self) -> Option<Arc<dyn Reason>> {
    self.shared.reason.with(|reason| reason.clone())
  }

  /// Runs the tasks of all phases.
  ///
  /// Mirrors `CoordinatedShutdown.run(reason)` (`CoordinatedShutdown.scala:697`).
  pub fn run<R: Reason>(&self, reason: R) -> CoordinatedShutdownFuture {
    self.run_from(reason, None)
  }

  /// Runs the tasks of `from_phase` and the phases after it, or of all
  /// phases when it is `None`.
  ///
  /// Mirrors `CoordinatedShutdown.run(reason, fromPhase)`
  /// (`CoordinatedShutdown.scala:715-777`). Only the first call starts the
  /// run and keeps its reason; every call returns the completion of that
  /// run. A phase that is disabled is skipped. A task that fails or a phase
  /// that times out ends the run with a failure when the phase does not
  /// recover, and is logged as a warning when it does. A `from_phase` that
  /// is not a phase runs no phase.
  ///
  /// The run is driven by the shutdown's tasks and timeouts, which hold the
  /// shutdown weakly: the extension lives as long as its system, and a run
  /// whose shutdown is dropped before it ends does not complete.
  pub fn run_from<R: Reason>(&self, reason: R, from_phase: Option<&str>) -> CoordinatedShutdownFuture {
    self.run_from_reporting_start(reason, from_phase).0
  }

  /// Like [`run_from`](Self::run_from), also returning whether this call was
  /// the first to start the shutdown run (`true`) or observed an already
  /// started run (`false`).
  pub(crate) fn run_from_reporting_start<R: Reason>(
    &self,
    reason: R,
    from_phase: Option<&str>,
  ) -> (CoordinatedShutdownFuture, bool) {
    self.shared.run_from_reporting_start(reason, from_phase)
  }

  /// Adds a process shutdown hook that runs when the host process begins
  /// shutting down, returning a [`Cancellable`] handle that deregisters it.
  ///
  /// Mirrors `CoordinatedShutdown.addCancellableJvmShutdownHook`
  /// (`CoordinatedShutdown.scala:829-874`). When a shutdown run has already
  /// started, when the system's boundary supplies no
  /// [`ShutdownHooks`](fraktor_actor_port::shutdown_hook::ShutdownHooks)
  /// registry, or when process shutdown is already in progress, this returns
  /// an already-cancelled handle.
  pub fn add_cancellable_jvm_shutdown_hook<F>(&self, hook: F) -> Arc<dyn Cancellable>
  where
    F: FnOnce() + Send + 'static,
  {
    let already_started = self.shared.reason.with(|started| started.is_some());
    if already_started {
      return Arc::from(Box::new(AlreadyCancelled::new()) as Box<dyn Cancellable>);
    }
    let Some(hooks) = self.shared.platform.shutdown_hooks() else {
      return Arc::from(Box::new(AlreadyCancelled::new()) as Box<dyn Cancellable>);
    };
    let seq = self.shared.hook_seq.fetch_add(1, Ordering::AcqRel) + 1;
    let name = format!("{}-shutdown-hook-{seq}", self.shared.platform.system_name());
    let settled = Arc::new(AtomicBool::new(false));
    let active_hooks = Arc::clone(&self.shared.active_hooks);
    active_hooks.fetch_add(1, Ordering::AcqRel);
    let guard = ActiveHookGuard::new(Arc::clone(&settled), Arc::clone(&active_hooks));
    let boxed: Box<dyn FnOnce() + Send + 'static> = Box::new(move || {
      let guard = guard;
      hook();
      drop(guard);
    });
    match hooks.add_hook(&name, boxed) {
      | Ok(id) => {
        Arc::from(Box::new(ShutdownHookHandle::new(hooks, id, settled, active_hooks)) as Box<dyn Cancellable>)
      },
      | Err(error) => {
        self.shared.log(LogLevel::Warning, format!("Could not addJvmShutdownHook, due to: {error}"));
        if !settled.swap(true, Ordering::AcqRel) {
          active_hooks.fetch_sub(1, Ordering::AcqRel);
        }
        Arc::from(Box::new(AlreadyCancelled::new()) as Box<dyn Cancellable>)
      },
    }
  }

  /// Adds a process shutdown hook that runs when the host process begins
  /// shutting down.
  ///
  /// Mirrors `CoordinatedShutdown.addJvmShutdownHook`
  /// (`CoordinatedShutdown.scala:815`).
  pub fn add_jvm_shutdown_hook<F>(&self, hook: F)
  where
    F: FnOnce() + Send + 'static,
  {
    drop(self.add_cancellable_jvm_shutdown_hook(hook));
  }

  /// Returns the timeout of `phase`.
  ///
  /// Mirrors `CoordinatedShutdown.timeout` (`CoordinatedShutdown.scala:795-800`).
  ///
  /// # Errors
  ///
  /// Returns [`CoordinatedShutdownError::UnknownPhase`] when `phase` is not
  /// defined.
  pub fn timeout(&self, phase: &str) -> Result<Duration, CoordinatedShutdownError> {
    self
      .shared
      .settings
      .phases()
      .get(phase)
      .map(ShutdownPhase::timeout)
      .ok_or_else(|| CoordinatedShutdownError::UnknownPhase { phase: String::from(phase) })
  }

  /// Returns the sum of the timeouts of the phases that have a task.
  ///
  /// Mirrors `CoordinatedShutdown.totalTimeout` (`CoordinatedShutdown.scala:805-807`).
  /// A phase that is only named as a dependency has no timeout and adds
  /// nothing.
  pub fn total_timeout(&self) -> Duration {
    self.shared.total_timeout()
  }

  /// The phases a task may be added to: the defined phases and the phases
  /// they depend on (`knownPhases`, `CoordinatedShutdown.scala:394`).
  fn known_phases(&self) -> Vec<String> {
    self.shared.settings.ordered_phases().to_vec()
  }
}

/// What the run of the phases is waiting for.
enum Input {
  /// The current phase has ended, or the run has started: the next phases
  /// open.
  Open,
  /// The task at `index` of the phase opened as `epoch` was woken.
  Poll { epoch: u64, index: usize },
  /// The phase opened as `epoch` has reached its timeout.
  Deadline { epoch: u64 },
}

/// The phase whose tasks the run waits for.
struct ActivePhase {
  epoch: u64,
  name: String,
  recover: bool,
  timeout: Duration,
  outstanding: usize,
  /// The timeout has fired. It is set when the timeout is queued, so a task
  /// that ends after it does not end the phase as a success.
  expired: bool,
  deadline: Option<Arc<dyn Cancellable>>,
}

/// Gives up the driving of the run if the driving call unwinds, so that a
/// panic in a task, a future, the scheduler or the log does not leave the
/// inputs queued for a driver that is gone.
struct DrivingGuard<'a> {
  driver: &'a LockCell<Driver>,
  armed: bool,
}

impl Drop for DrivingGuard<'_> {
  fn drop(&mut self) {
    if self.armed {
      self.driver.with(|driver| driver.driving = false);
    }
  }
}

/// A task that has started and whose future has not ended.
struct StartedTask {
  name: String,
  phase: String,
  recover: bool,
  /// The task's function panicked before it returned its future.
  thrown: bool,
  future: Option<TaskFuture>,
}

/// The failure of a task whose function or future panicked, with the text
/// the panic carried.
#[derive(Debug)]
struct TaskPanicked {
  message: String,
}

impl TaskPanicked {
  fn boxed(payload: PanicPayload) -> Box<dyn Error + Send + Sync> {
    let message = match payload.downcast_ref::<&'static str>() {
      | Some(text) => String::from(*text),
      | None => payload.downcast_ref::<String>().cloned().unwrap_or_else(|| String::from("a panic")),
    };
    ignore_unwind(|| drop(payload));
    Box::new(Self { message })
  }
}

impl fmt::Display for TaskPanicked {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.message)
  }
}

impl Error for TaskPanicked {}

/// What the end of a task does to its phase.
enum Verdict {
  /// The phase has ended or timed out; the end changes nothing.
  Ignored,
  /// The phase waits for other tasks.
  Counted,
  /// The last task of the phase has ended.
  Settles,
  /// The task failed in a phase that does not recover: the run fails.
  Fails,
}

/// The state of the run. Only the thread that drives the run, the one that
/// set `driving`, takes inputs; another thread queues its input and leaves.
#[derive(Default)]
struct Driver {
  driving: bool,
  inputs: VecDeque<Input>,
  remaining: VecDeque<String>,
  phase: Option<ActivePhase>,
  started: BTreeMap<(u64, usize), StartedTask>,
  epoch: u64,
  ended: bool,
}

impl Driver {
  fn is_current(&self, epoch: u64) -> bool {
    !self.ended && self.phase.as_ref().is_some_and(|phase| phase.epoch == epoch)
  }

  /// Counts the end of a task of the phase opened as `epoch`, in the same
  /// lock that takes the task out, so a timeout queued after the end does not
  /// win over it. A failure in a phase that recovers counts as an end
  /// (`CoordinatedShutdown.scala:436-441`); in a phase that does not
  /// recover, it ends the run.
  fn count_end(&mut self, epoch: u64, recover: bool, succeeded: bool) -> Verdict {
    if !self.is_current_and_open(epoch) {
      return Verdict::Ignored;
    }
    if !succeeded && !recover {
      return Verdict::Fails;
    }
    match self.phase.as_mut() {
      | Some(active) => {
        active.outstanding -= 1;
        if active.outstanding == 0 {
          Verdict::Settles
        } else {
          Verdict::Counted
        }
      },
      | None => Verdict::Ignored,
    }
  }

  /// Whether the phase opened as `epoch` is current and its timeout has not
  /// fired.
  fn is_current_and_open(&self, epoch: u64) -> bool {
    self.is_current(epoch) && self.phase.as_ref().is_some_and(|phase| !phase.expired)
  }
}

struct Shared {
  this: Weak<Shared>,
  settings: CoordinatedShutdownSettings,
  registry: Arc<TaskRegistry>,
  reason: LockCell<Option<Arc<dyn Reason>>>,
  completion: CoordinatedShutdownFuture,
  driver: LockCell<Driver>,
  scheduler: Arc<dyn Scheduler>,
  executor: Arc<dyn TaskExecutor>,
  log: ShutdownLog,
  terminates_system: AtomicBool,
  /// The unwind of the system's end, kept for the call that drives the run.
  termination_panic: LockCell<Option<PanicPayload>>,
  system: WeakActorSystem,
  platform: SystemPlatform,
  termination_watcher: Arc<TerminationWatcher>,
  actor_system_jvm_hook: LockCell<Option<Arc<dyn Cancellable>>>,
  hook_seq: AtomicUsize,
  active_hooks: Arc<AtomicUsize>,
}

impl Shared {
  fn log(&self, level: LogLevel, message: String) {
    (self.log)(level, message);
  }

  fn total_timeout(&self) -> Duration {
    let phases = self.settings.phases();
    self
      .registry
      .phases()
      .iter()
      .filter_map(|phase| phases.get(phase))
      .map(ShutdownPhase::timeout)
      .fold(Duration::ZERO, Duration::saturating_add)
  }

  #[cfg(feature = "blocking-api")]
  fn await_jvm_hook_run(&self, mut future: CoordinatedShutdownFuture, timeout: Duration) {
    let deadline = WaitDeadline::after(timeout);
    let sleeper = execution_host().new_wait_signal().map(|signal| Arc::new(SignalWaker::new(signal)));
    let waker = sleeper.as_ref().map_or_else(|| Waker::noop().clone(), |sleeper| Waker::from(Arc::clone(sleeper)));
    let mut context = Context::from_waker(&waker);
    loop {
      if let Poll::Ready(outcome) = Pin::new(&mut future).poll(&mut context) {
        if let Err(error) = outcome {
          self.log(LogLevel::Warning, format!("CoordinatedShutdown from JVM shutdown failed: {error}"));
        }
        return;
      }
      if deadline.passed() {
        self.log(LogLevel::Warning, format!("CoordinatedShutdown from JVM shutdown timed out after {timeout:?}"));
        return;
      }
      match &sleeper {
        | Some(sleeper) => deadline.pause(Some(sleeper.signal()), Duration::MAX),
        | None => return,
      }
    }
  }

  #[cfg(not(feature = "blocking-api"))]
  fn await_jvm_hook_run(&self, mut future: CoordinatedShutdownFuture, _timeout: Duration) {
    let waker = Waker::noop();
    let mut context = Context::from_waker(waker);
    if let Poll::Ready(Err(error)) = Pin::new(&mut future).poll(&mut context) {
      self.log(LogLevel::Warning, format!("CoordinatedShutdown from JVM shutdown failed: {error}"));
    }
  }

  fn run_from_reporting_start<R: Reason>(
    &self,
    reason: R,
    from_phase: Option<&str>,
  ) -> (CoordinatedShutdownFuture, bool) {
    let reason: Arc<dyn Reason> = Arc::new(reason);
    let (first, replaced) =
      self.reason.with(
        |started| {
          if started.is_none() {
            (true, started.replace(Arc::clone(&reason)))
          } else {
            (false, None)
          }
        },
      );
    drop(replaced);
    if first {
      self.log(LogLevel::Info, format!("Running CoordinatedShutdown with reason [{reason:?}]"));
      let ordered = self.settings.ordered_phases();
      let remaining: VecDeque<String> = match from_phase {
        | None => ordered.iter().cloned().collect(),
        | Some(from) => ordered.iter().skip_while(|phase| *phase != from).cloned().collect(),
      };
      self.driver.with(|driver| driver.remaining = remaining);
      self.submit(Input::Open);
    }
    (self.completion.clone(), first)
  }

  /// Removes the system's process shutdown hook when the actor system
  /// terminates, unless a process shutdown hook is currently running
  /// (`cleanupActorSystemJvmHook`, `CoordinatedShutdown.scala:224-231`).
  fn cleanup_actor_system_jvm_hook(&self) {
    if is_running_jvm_hook() {
      return;
    }
    let hook = self.actor_system_jvm_hook.with(Option::take);
    if let Some(cancellable) = hook {
      if !cancellable.is_cancelled() {
        cancellable.cancel();
      }
    }
  }

  /// Queues `input` and, unless a drive is already queued or running,
  /// dispatches [`drive`](Self::drive) on `self.executor`.
  ///
  /// Tasks, futures, the scheduler and the log are never called on the
  /// submitting thread when `self.executor` is asynchronous or queued
  /// (as the system's internal dispatcher is, mirroring Pekko's
  /// `system.dispatchers.internalDispatcher`, `CoordinatedShutdown.scala:717`).
  fn submit(&self, input: Input) {
    let closed = matches!(input, Input::Deadline { .. }) && self.system.scheduler_is_closed();
    let already_driving = self.driver.with(|driver| {
      if let Input::Deadline { epoch } = input {
        let early = closed
          && driver
            .phase
            .as_ref()
            .is_some_and(|active| active.epoch == epoch && active.name == PHASE_ACTOR_SYSTEM_TERMINATE);
        if early {
          return true;
        }
        if let Some(active) = driver.phase.as_mut().filter(|active| active.epoch == epoch) {
          active.expired = true;
        }
      }
      driver.inputs.push_back(input);
      mem::replace(&mut driver.driving, true)
    });
    if already_driving {
      return;
    }
    self.schedule_drive();
  }

  /// Dispatches [`drive`](Self::drive) onto `self.executor`, resetting
  /// `driver.driving` if `execute` itself unwinds before accepting the task or
  /// if the executor drops the queued task without running it (e.g. during
  /// shutdown).
  fn schedule_drive(&self) {
    struct DroppedTaskGuard {
      this: Weak<Shared>,
      ran: bool,
    }
    impl Drop for DroppedTaskGuard {
      fn drop(&mut self) {
        if !self.ran {
          if let Some(shared) = self.this.upgrade() {
            shared.driver.with(|driver| driver.driving = false);
          }
        }
      }
    }
    let mut guard = DrivingGuard { driver: &self.driver, armed: true };
    let mut task_guard = DroppedTaskGuard { this: self.this.clone(), ran: false };
    self.executor.execute(Box::new(move || {
      task_guard.ran = true;
      if let Some(shared) = task_guard.this.upgrade() {
        shared.drive();
      }
    }));
    guard.armed = false;
  }

  /// Takes queued inputs one at a time until none is left. Tasks, futures,
  /// the scheduler and the log are called with no lock held, so any of them
  /// may add, cancel or run again; what they cause is queued for the same loop.
  fn drive(&self) {
    let mut guard = DrivingGuard { driver: &self.driver, armed: true };
    loop {
      let next = self.driver.with(|driver| {
        let next = driver.inputs.pop_front();
        if next.is_none() {
          driver.driving = false;
        }
        next
      });
      if next.is_none() {
        guard.armed = false;
      }
      match next {
        | Some(Input::Open) => self.open_phases(),
        | Some(Input::Poll { epoch, index }) => self.poll_task(epoch, index),
        | Some(Input::Deadline { epoch }) => self.expire(epoch),
        | None => {
          let unwound = self.termination_panic.with(Option::take);
          if let Some(payload) = unwound {
            resume_panic(payload);
          }
          return;
        },
      }
    }
  }

  /// Opens the remaining phases in order until one has a task to wait for,
  /// and ends the run when none is left (`loop`, `CoordinatedShutdown.scala:722-768`).
  fn open_phases(&self) {
    loop {
      let next = self.driver.with(|driver| {
        if driver.ended || driver.phase.is_some() {
          None
        } else {
          Some(driver.remaining.pop_front())
        }
      });
      let Some(next) = next else {
        return;
      };
      let Some(name) = next else {
        self.finish(Ok(()));
        return;
      };
      let Some(phase) = self.settings.phases().get(&name) else {
        self.finish(Err(Arc::new(CoordinatedShutdownError::UndefinedPhase { phase: name })));
        return;
      };
      let tasks = self.registry.tasks(&name);
      if !phase.enabled() {
        if let Some(tasks) = tasks {
          self.log(
            LogLevel::Info,
            format!("Phase [{name}] disabled through configuration, skipping [{}] tasks.", tasks.len()),
          );
        }
        continue;
      }
      let Some(tasks) = tasks else {
        continue;
      };
      let epoch = self.driver.with(|driver| {
        driver.epoch += 1;
        let epoch = driver.epoch;
        driver.phase = Some(ActivePhase {
          epoch,
          name: name.clone(),
          recover: phase.recover(),
          timeout: phase.timeout(),
          outstanding: 0,
          expired: false,
          deadline: None,
        });
        epoch
      });
      // The timeout is scheduled before the tasks start, so that a phase
      // whose task function panics still ends at its timeout.
      self.arm_deadline(epoch, phase.timeout());
      if !self.driver.with(|driver| driver.is_current(epoch)) {
        return;
      }
      for (index, task) in tasks.iter().enumerate() {
        let Some(factory) = task.start() else {
          continue;
        };
        let (future, thrown): (TaskFuture, bool) = match catch_unwind(factory) {
          | Ok(future) => (future, false),
          | Err(payload) => (Box::pin(ready(Err(TaskPanicked::boxed(payload)))), true),
        };
        let started = StartedTask {
          name: String::from(task.name()),
          phase: name.clone(),
          recover: phase.recover(),
          thrown,
          future: Some(future),
        };
        self.driver.with(|driver| {
          driver.started.insert((epoch, index), started);
          if let Some(active) = driver.phase.as_mut().filter(|active| active.epoch == epoch) {
            active.outstanding += 1;
          }
          driver.inputs.push_back(Input::Poll { epoch, index });
        });
      }
      drop(tasks);
      let waiting = self
        .driver
        .with(|driver| driver.phase.as_ref().is_some_and(|active| active.epoch == epoch && active.outstanding > 0));
      if waiting {
        return;
      }
      self.close_phase(epoch);
    }
  }

  /// Schedules the timeout of the phase opened as `epoch`
  /// (`after(timeout, system.scheduler)`, `CoordinatedShutdown.scala:740-761`).
  /// A scheduler that has shut down leaves the phase waiting for its tasks,
  /// as the original catches the `IllegalStateException` of `after`. A
  /// scheduler that shuts down after the timeout was scheduled runs it then,
  /// as the original's scheduler runs its pending tasks when it closes.
  fn arm_deadline(&self, epoch: u64, timeout: Duration) {
    let this = self.this.clone();
    let task = Arc::new(FnSchedulerTask::run_on_close(move || {
      if let Some(shared) = this.upgrade() {
        shared.submit(Input::Deadline { epoch });
      }
    }));
    match self.scheduler.schedule_once(timeout, task, Arc::clone(&self.executor)) {
      | Ok(handle) => {
        let stale = self.driver.with(|driver| match driver.phase.as_mut() {
          | Some(active) if active.epoch == epoch => active.deadline.replace(handle),
          | _ => Some(handle),
        });
        if let Some(stale) = stale {
          stale.cancel();
        }
      },
      | Err(ScheduleError::SchedulerShutDown(_)) => {},
      | Err(error) => self.finish(Err(Arc::new(error))),
    }
  }

  /// Polls the task at `index` of the phase opened as `epoch`.
  fn poll_task(&self, epoch: u64, index: usize) {
    let taken = self.driver.with(|driver| driver.started.get_mut(&(epoch, index)).and_then(|task| task.future.take()));
    let Some(mut future) = taken else {
      return;
    };
    let waker = Waker::from(Arc::new(TaskWaker { shared: self.this.clone(), epoch, index }));
    let polled = match catch_unwind(|| future.as_mut().poll(&mut Context::from_waker(&waker))) {
      | Ok(polled) => polled,
      | Err(payload) => Poll::Ready(Err(TaskPanicked::boxed(payload))),
    };
    drop(waker);
    match polled {
      | Poll::Pending => {
        let unused = self.driver.with(|driver| match driver.started.get_mut(&(epoch, index)) {
          | Some(task) => {
            task.future = Some(future);
            None
          },
          | None => Some(future),
        });
        drop(unused);
      },
      | Poll::Ready(result) => {
        let succeeded = result.is_ok();
        let (ended, verdict) = self.driver.with(|driver| {
          let ended = driver.started.remove(&(epoch, index));
          let verdict = match &ended {
            | Some(task) => driver.count_end(epoch, task.recover, succeeded),
            | None => Verdict::Ignored,
          };
          (ended, verdict)
        });
        drop(future);
        if let (Some(task), Err(error)) = (&ended, &result) {
          if task.recover && task.thrown {
            self.log(
              LogLevel::Warning,
              format!(
                "Task [{}] in phase [{}] threw an exception before its future could be constructed: {error}",
                task.name, task.phase
              ),
            );
          } else if task.recover {
            self.log(LogLevel::Warning, format!("Task [{}] failed in phase [{}]: {error}", task.name, task.phase));
          }
        }
        match (verdict, result) {
          | (Verdict::Fails, Err(error)) => self.finish(Err(Arc::from(error))),
          | (Verdict::Settles, _) => {
            self.close_phase(epoch);
            self.open_phases();
          },
          | _ => {},
        }
      },
    }
  }

  /// Ends the phase opened as `epoch` at its timeout: a phase that recovers
  /// logs a warning and the next phase opens, and one that does not ends
  /// the run with a `TimeoutException` (`CoordinatedShutdown.scala:745-757`).
  fn expire(&self, epoch: u64) {
    let expired = self.driver.with(|driver| match driver.phase.as_ref() {
      | Some(active) if driver.is_current(epoch) => Some((active.name.clone(), active.recover, active.timeout)),
      | _ => None,
    });
    let Some((name, recover, timeout)) = expired else {
      return;
    };
    let message = format!("Coordinated shutdown phase [{name}] timed out after {}", finite_duration(timeout));
    if recover {
      self.log(LogLevel::Warning, message);
      self.close_phase(epoch);
      self.open_phases();
    } else {
      self.finish(Err(Arc::new(TimeoutException::new(message))));
    }
  }

  /// Leaves the phase opened as `epoch` and cancels its timeout.
  fn close_phase(&self, epoch: u64) {
    let closed = self.driver.with(|driver| if driver.is_current(epoch) { driver.phase.take() } else { None });
    if let Some(deadline) = closed.and_then(|phase| phase.deadline) {
      deadline.cancel();
    }
  }

  /// Ends the run with `outcome`. Tasks that have started keep running.
  fn finish(&self, outcome: RunOutcome) {
    let closed = self.driver.with(|driver| {
      driver.ended = true;
      driver.remaining.clear();
      driver.phase.take()
    });
    if let Some(deadline) = closed.and_then(|phase| phase.deadline) {
      deadline.cancel();
    }
    self.completion.complete(outcome);
    self.registry.close();
  }
}

/// Wakes the run for the task at `index` of the phase opened as `epoch`.
///
/// The wake only queues `Input::Poll` and dispatches the drive on the
/// shutdown's executor, so the waking thread does not poll the task
/// synchronously.
struct TaskWaker {
  shared: Weak<Shared>,
  epoch: u64,
  index: usize,
}

impl Wake for TaskWaker {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    if let Some(shared) = self.shared.upgrade() {
      shared.submit(Input::Poll { epoch: self.epoch, index: self.index });
    }
  }
}

/// Writes `duration` as Scala's `FiniteDuration.toString` writes a duration
/// in milliseconds, which is the unit the phase timeouts are read in.
fn finite_duration(duration: Duration) -> String {
  match duration.as_millis() {
    | 1 => String::from("1 millisecond"),
    | millis => format!("{millis} milliseconds"),
  }
}

/// Calls `final_terminate` on `system` and awaits `when_terminated`, recording
/// any unwind payload for the driving call to resume.
async fn terminate_system(
  system: &WeakActorSystem,
  shared: &Weak<Shared>,
  when_terminated: TerminationFuture,
) -> Result<(), Box<dyn Error + Send + Sync>> {
  if let Err(payload) = catch_unwind(|| system.final_terminate()) {
    if let Some(shared) = shared.upgrade() {
      let replaced = shared.termination_panic.with(|slot| slot.replace(payload));
      drop(replaced);
    }
  }
  when_terminated.await.map(drop).map_err(|failure| Box::new(failure) as Box<dyn Error + Send + Sync>)
}

#[derive(Clone)]
struct ProcessExitContext {
  exit_code: i32,
  #[cfg(feature = "blocking-api")]
  phase_timeout: Duration,
  process_exit: Option<Arc<dyn ProcessExit>>,
  #[cfg(feature = "blocking-api")]
  thread_factory: Option<Arc<dyn ThreadFactory>>,
  exited: Arc<AtomicBool>,
}

impl ProcessExitContext {
  fn exit_now(&self) {
    if let Some(process_exit) = self.process_exit.as_ref().filter(|_| !self.exited.swap(true, Ordering::AcqRel)) {
      process_exit.exit(self.exit_code);
    }
  }

  #[cfg(feature = "blocking-api")]
  /// Starts no waiter without a wait clock, which the phase timeout needs.
  fn spawn_timeout_exit_waiter(&self, when_terminated: &TerminationFuture, wait_clock: Option<Duration>) {
    let Some(thread_factory) = wait_clock.and(self.process_exit.as_ref()).and(self.thread_factory.clone()) else {
      return;
    };
    let (exit, when_terminated) = (self.clone(), when_terminated.clone());
    thread_factory.spawn(Box::new(move || {
      if when_terminated.try_await_result(exit.phase_timeout).is_err()
        && SystemTerminateDecision::should_exit_now(true, is_running_jvm_hook())
      {
        exit.exit_now();
      }
    }));
  }
}
