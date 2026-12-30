// SPDX-License-Identifier: Apache-2.0

//! A task of the coordinated shutdown whose future another thread completes
//! and wakes, while the shutdown's run is driven (#1229, #1286).
//!
//! The shutdown is the kernel's own, with its locks on [`LoomLockFactory`],
//! so loom tries every order of the run's driving against the wake. The
//! wake drives the run on the waking thread when no other call is driving
//! it, and polls the task's future there.

use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::string::String;
use core::error::Error;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use core::time::Duration;

use loom::sync::Mutex;

use crate::kernel::actor::actor_system::coordinated_shutdown::{
  settings::{CoordinatedShutdownConfig, CoordinatedShutdownSettings},
  CoordinatedShutdown, ShutdownPhaseConfig, UnknownReason,
};
use crate::kernel::actor::actor_system::{SystemPlatform, WeakActorSystem};
use crate::kernel::actor::logging::LogLevel;
use crate::kernel::actor::scheduler::{
  Cancellable, InlineTaskExecutor, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use crate::kernel::executor::ShardBoundary;
use crate::kernel::sync::{Arc, Weak};
use crate::loom_lock_factory::LoomLockFactory;

/// How the completer of the task's future wakes it.
use loom::sync::MutexGuard;
use loom::thread;
use loom::thread::ThreadId;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Version {
  /// It records the result, releases the future's lock, then wakes, as the
  /// shutdown asks of a waker.
  Current,
  /// The form of #1229: it wakes while it still holds the lock that the
  /// future's poll takes.
  WakeUnderTheLock,
}

/// What the task's future and its completer share.
#[derive(Default)]
struct Slot {
  done: bool,
  waker: Option<Waker>,
}

/// The future's lock, and the thread that holds it. A poll on the thread
/// that holds the lock would wait for itself forever; the future panics
/// instead, so that loom reports the order without the deadlock unwinding
/// through the shutdown's own locks.
#[derive(Default)]
struct Shared {
  slot: Mutex<Slot>,
  holder: Mutex<Option<ThreadId>>,
}

impl Shared {
  fn hold(&self) -> MutexGuard<'_, Slot> {
    let slot = self.slot.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    *self.holder.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(thread::current().id());
    slot
  }

  fn release(&self, slot: MutexGuard<'_, Slot>) {
    *self.holder.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
    drop(slot);
  }
}

struct TaskFuture {
  shared: Arc<Shared>,
}

impl Future for TaskFuture {
  type Output = Result<(), Box<dyn Error + Send + Sync>>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let holder = *self.shared.holder.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    assert!(holder != Some(loom::thread::current().id()), "the wake polls under the lock its own thread holds");
    let mut slot = self.shared.hold();
    let polled = if slot.done {
      Poll::Ready(Ok(()))
    } else {
      slot.waker = Some(context.waker().clone());
      Poll::Pending
    };
    self.shared.release(slot);
    polled
  }
}

/// A scheduler that has shut down: a phase then waits for its tasks without
/// a timeout, so the run ends only when the task's future does.
struct ShutDownScheduler;

impl Scheduler for ShutDownScheduler {
  fn schedule_once(
    &self,
    _delay: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::SchedulerShutDown(String::from("the model's scheduler has no time")))
  }

  fn schedule_with_fixed_delay(
    &self,
    _initial_delay: Duration,
    _delay: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::SchedulerShutDown(String::from("the model's scheduler has no time")))
  }

  fn schedule_at_fixed_rate(
    &self,
    _initial_delay: Duration,
    _interval: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::SchedulerShutDown(String::from("the model's scheduler has no time")))
  }

  fn max_frequency(&self) -> f64 {
    1000.0
  }
}

/// A platform that supplies nothing.
struct SilentBoundary;

impl ShardBoundary for SilentBoundary {
  fn close(&self) {}
}

fn shutdown() -> CoordinatedShutdown {
  let phase = ShutdownPhaseConfig {
    depends_on: BTreeSet::new(),
    timeout: Some(Duration::from_secs(1)),
    recover: Some(false),
    enabled: Some(true),
  };
  let config = CoordinatedShutdownConfig {
    phases: BTreeMap::from([(String::from("only"), phase)]),
    ..CoordinatedShutdownConfig::default()
  };
  let settings = CoordinatedShutdownSettings::try_from(config).expect("one phase is valid");
  let scheduler: Arc<dyn Scheduler> = Arc::new(ShutDownScheduler);
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
  let log: Arc<dyn Fn(LogLevel, String) + Send + Sync> = Arc::new(|_, _| {});
  let boundary: Arc<dyn ShardBoundary> = Arc::new(SilentBoundary);
  let weak_boundary = Arc::downgrade(&boundary);
  let platform = SystemPlatform::read(&weak_boundary, "loom");
  let system = WeakActorSystem::new(
    String::from("loom"),
    Weak::new(),
    weak_boundary,
    Weak::new(),
    Weak::new(),
    Arc::downgrade(&executor),
  );
  CoordinatedShutdown::new(settings, scheduler, executor, log, system, platform, &LoomLockFactory)
}

/// The run starts the task, whose future waits, while another thread
/// completes the future and wakes it. The run ends in every order.
pub fn complete_a_task_while_the_run_is_driven(version: Version) {
  let shutdown = shutdown();
  let shared = Arc::new(Shared::default());
  let task_shared = Arc::clone(&shared);
  shutdown
    .add_task("only", "wait", move || TaskFuture { shared: task_shared })
    .expect("the phase is defined and the name is not empty");
  let completer = thread::spawn(move || {
    let mut held = shared.hold();
    held.done = true;
    let waker = held.waker.take();
    match version {
      | Version::Current => {
        shared.release(held);
        if let Some(waker) = waker {
          waker.wake();
        }
      },
      | Version::WakeUnderTheLock => {
        if let Some(waker) = waker {
          waker.wake();
        }
        shared.release(held);
      },
    }
  });

  let run = shutdown.run(UnknownReason);
  completer.join().expect("the completer");

  let result = run.result();
  assert!(matches!(result, Some(Ok(()))), "the run ends once the task's future is done: {result:?}");
}
