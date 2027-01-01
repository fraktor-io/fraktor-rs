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

//! A fixed pool of named threads whose workers keep what they submit close.

use std::{
  cell::{Cell, RefCell},
  io,
  num::NonZeroUsize,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Condvar, Mutex, MutexGuard, Weak,
  },
  thread,
  time::Duration,
};

use fraktor_actor_port::{
  thread::ThreadNumbers, DispatcherExecutor, ExecutionFailure, PanicPayload, RejectedExecution,
};

use super::{
  fork_join_config::ForkJoinConfig,
  fork_join_decision::calls_for_worker,
  fork_join_state::ForkJoinState,
  pool_gate::PoolGate,
  task_queues::{Queued, TaskQueues},
  worker_loop::{report_uncaught, run_tasks, Failed, Task},
};
use crate::thread_numbers::OwnThreadNumbers;

#[cfg(test)]
#[path = "fork_join_executor_test.rs"]
mod tests;

/// Tells the pools of a process apart, so that a worker of one pool counts as
/// outside another.
static NEXT_POOL: AtomicU64 = AtomicU64::new(0);

struct WorkerContext {
  pool_id: u64,
  slot: usize,
  pool: Weak<Shared>,
  blocking_depth: usize,
}

thread_local! {
  /// The pool this thread works for, its slot, and its managed blocking depth.
  static WORKER: RefCell<Option<WorkerContext>> = const { RefCell::new(None) };
}

/// Makes this thread the worker of a slot until it is dropped, which must
/// happen no later than the thread gives the slot up. A panic payload dropped
/// afterwards would otherwise block or fill the slot of another thread.
struct WorkerRegistration;

impl WorkerRegistration {
  fn enter(pool: &Arc<Shared>, slot: usize) -> Self {
    let context = WorkerContext { pool_id: pool.id, slot, pool: Arc::downgrade(pool), blocking_depth: 0 };
    WORKER.with(|cell| {
      *cell.borrow_mut() = Some(context);
    });
    Self
  }
}

impl Drop for WorkerRegistration {
  fn drop(&mut self) {
    WORKER
      .try_with(|cell| {
        *cell.borrow_mut() = None;
      })
      .unwrap_or(());
  }
}

struct BlockingGuard {
  pool: Option<(Arc<Shared>, usize)>,
}

impl BlockingGuard {
  fn enter() -> Self {
    let entered = WORKER
      .try_with(|cell| {
        let mut guard = cell.borrow_mut();
        let ctx = guard.as_mut()?;
        let first = ctx.blocking_depth == 0;
        ctx.blocking_depth += 1;
        if first {
          ctx.pool.upgrade().map(|pool| (pool, ctx.slot))
        } else {
          None
        }
      })
      .ok()
      .flatten();
    if let Some((ref pool, slot)) = entered {
      pool.enter_blocking(slot);
    }
    Self { pool: entered }
  }
}

impl Drop for BlockingGuard {
  fn drop(&mut self) {
    WORKER
      .try_with(|cell| {
        if let Some(ctx) = cell.borrow_mut().as_mut() {
          ctx.blocking_depth = ctx.blocking_depth.saturating_sub(1);
        }
      })
      .unwrap_or(());
    if let Some((pool, slot)) = self.pool.take() {
      pool.exit_blocking(slot);
    }
  }
}

/// Executes `f` inside a managed blocking section for the current
/// [`ForkJoinExecutor`] worker thread, or directly when called off-pool.
pub(super) fn run_blocking<F, R>(f: F) -> R
where
  F: FnOnce() -> R,
{
  let _guard = BlockingGuard::enter();
  f()
}

/// A [`DispatcherExecutor`] with a fixed number of threads, each with a queue
/// of its own for the tasks its callbacks submit.
///
/// Plays the part of the `fork-join-executor` of Pekko's default and internal
/// dispatchers with `task-peeking-mode = "FIFO"` (`reference.conf:388-400`,
/// `476-490`, `641-651`). A task submitted from outside the pool waits in a
/// queue all workers share. Every queue is first in, first out, and every
/// task can run on every worker:
///
/// - A worker claims from its own queue first. While other work waits it does so at most three
///   times in a row, and then claims the oldest task of the other queues, so that neither outside
///   tasks nor the ones a blocked worker submitted starve behind actors that keep telling
///   themselves.
/// - A submission wakes a sleeping worker, also when it comes from a callback that goes on to wait
///   for it. It wakes none when as many woken workers are still on their way as tasks wait.
///
/// Every queue has a lock of its own. While all workers are busy, tasks are
/// submitted and claimed under these locks alone. The pool's lock is for the
/// workers that sleep, start, end, block, or panic.
///
/// Threads are named, replaced after a panic, and ended by
/// [`shutdown`](DispatcherExecutor::shutdown) or the drop of the pool as those
/// of a [`ThreadPoolExecutor`](super::ThreadPoolExecutor) are. The replacement
/// of a thread takes over its queue.
pub struct ForkJoinExecutor {
  shared: Arc<Shared>,
}

/// The lock of `state` may be held while one of a queue is taken, and never the
/// other way round. Whoever changes `state` shows it at the `gate` before the
/// lock is released.
struct Shared {
  id: u64,
  name: String,
  keep_alive_time: Duration,
  queues: TaskQueues,
  gate: PoolGate,
  state: Mutex<ForkJoinState>,
  available: Condvar,
  /// Gives each new thread its number.
  numbers: Arc<dyn ThreadNumbers>,
}

impl ForkJoinExecutor {
  /// Creates a fork-join pool with up to `threads` worker threads, 60-second
  /// idle keep-alive (`ForkJoinPoolConstants.scala:22`), and `FIFO` peeking
  /// (`reference.conf:488-490`). No thread starts until a task is submitted.
  ///
  /// # Panics
  ///
  /// Panics when `name` contains a NUL byte, which a thread's name cannot hold.
  pub fn new(name: &str, threads: NonZeroUsize) -> Self {
    Self::with_config(name, ForkJoinConfig::new(threads))
  }

  /// Creates a fork-join pool configured by `config`. No thread starts until a
  /// task is submitted; idle threads end after `config.keep_alive_time()`.
  ///
  /// # Panics
  ///
  /// Panics when `name` contains a NUL byte, which a thread's name cannot hold.
  pub fn with_config(name: &str, config: ForkJoinConfig) -> Self {
    Self::numbered(name, config, OwnThreadNumbers::shared())
  }

  /// As [`with_config`](Self::with_config), with threads that take their numbers
  /// from `numbers`.
  pub(crate) fn numbered(name: &str, config: ForkJoinConfig, numbers: Arc<dyn ThreadNumbers>) -> Self {
    assert!(!name.contains('\0'), "the name of a fork-join pool cannot contain a NUL byte: {name:?}");
    Self { shared: Arc::new(Shared::new(name, &config, numbers)) }
  }
}

impl DispatcherExecutor for ForkJoinExecutor {
  fn execute(&self, task: Task) -> Result<(), ExecutionFailure> {
    let origin = self.shared.current_slot();
    let queued = self.shared.queues.push(origin, task, &self.shared.gate).map_err(RejectedExecution::new)?;
    if calls_for_worker(&queued.view, queued.waiting) {
      return self.shared.summon(origin, &queued);
    }
    Ok(())
  }

  /// Mirrors `PekkoForkJoinPool.atFullThrottle`
  /// (`ForkJoinExecutorConfigurator.scala:72`). A worker that was woken and has
  /// not claimed its task yet is active; one inside
  /// [`blocking`](super::blocking) is not.
  fn is_at_full_throttle(&self) -> bool {
    self.shared.gate.view().full
  }

  fn shutdown(&self) {
    let mut state = self.shared.lock();
    state.shut_down();
    self.shared.settle(state);
    self.shared.available.notify_all();
  }
}

impl Drop for ForkJoinExecutor {
  fn drop(&mut self) {
    self.shutdown();
  }
}

impl Shared {
  fn new(name: &str, config: &ForkJoinConfig, numbers: Arc<dyn ThreadNumbers>) -> Self {
    let parallelism = config.parallelism().get();
    let state = ForkJoinState::with_limits(parallelism, config.max_pool_size().get(), config.minimum_runnable());
    Self {
      id: NEXT_POOL.fetch_add(1, Ordering::Relaxed),
      name: name.to_owned(),
      keep_alive_time: config.keep_alive_time(),
      queues: TaskQueues::new(parallelism, config.task_peeking_mode()),
      gate: PoolGate::new(&state.view()),
      state: Mutex::new(state),
      available: Condvar::new(),
      numbers,
    }
  }

  fn lock(&self) -> MutexGuard<'_, ForkJoinState> {
    self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }

  /// Shows `state` at the gate and releases its lock.
  fn settle(&self, state: MutexGuard<'_, ForkJoinState>) {
    self.gate.publish(&state.view());
  }

  /// Counts the tasks that wait, and says so at the gate beforehand.
  ///
  /// A submission reads the gate inside the lock of its queue. If it comes
  /// before this look, the look counts its task. If it comes after, it finds
  /// the note at the gate, or what the look led to, and waits for the pool's
  /// lock. No task falls between the two.
  ///
  /// A signal and a starting thread each promise a look to the submissions
  /// that count on them. So a look follows whenever a worker answers one.
  fn look(&self, state: &ForkJoinState) -> usize {
    self.gate.note_look();
    self.queues.waiting(state.slots_with_tasks())
  }

  /// Finds a worker for the task that was just queued.
  ///
  /// A worker that looked meanwhile may have taken this task in place of an
  /// equally old one that it had counted, and then hands on one too few. So a
  /// submission that has found a look under way counts all queues again.
  ///
  /// The lock stays held while a lazy worker thread starts, matching
  /// [`ThreadPoolExecutor`](super::ThreadPoolExecutor): if the OS refuses the
  /// thread and no worker is live, the task is taken back and handed to the
  /// caller, and no other submission is stranded.
  fn summon(self: &Arc<Self>, origin: Option<usize>, queued: &Queued) -> Result<(), ExecutionFailure> {
    let mut state = self.lock();
    let queue = self.queues.queue(origin);
    let waiting = if queued.view.looking { self.queues.waiting(state.slots_with_tasks()) } else { queue.lock().len() };
    let summoned = state.summon(waiting, |slot| Self::start_thread(self, slot));
    let refused = summoned.as_ref().err().and_then(|_| queue.lock().withdraw(queued.stamp));
    self.settle(state);
    match (summoned, refused) {
      | (Err(error), Some(task)) => return Err(RejectedExecution::new(task).with_cause(Box::new(error)).into()),
      | (Ok(true), _) => self.available.notify_one(),
      | _ => {},
    }
    Ok(())
  }

  /// The slot of the current thread, when it works for this pool. A thread
  /// that ends has no slot any more once its locals are gone.
  fn current_slot(&self) -> Option<usize> {
    WORKER
      .try_with(|cell| cell.borrow().as_ref().filter(|ctx| ctx.pool_id == self.id).map(|ctx| ctx.slot))
      .ok()
      .flatten()
  }

  fn start_thread(shared: &Arc<Self>, slot: usize) -> io::Result<()> {
    let number = shared.numbers.next_number();
    let worker = Arc::clone(shared);
    let work = move || {
      let registration = Cell::new(Some(WorkerRegistration::enter(&worker, slot)));
      let or_end = |task: Option<Task>| {
        if task.is_none() {
          registration.set(None);
        }
        task
      };
      let take = || or_end(worker.take(slot));
      // The task itself calls the handler of the thread in Pekko, so it comes before the replacement
      // (`ForkJoinExecutorConfigurator.scala:82-96`).
      let fail = |payload: PanicPayload| {
        let left = report_uncaught(&*worker.numbers, payload);
        registration.set(None);
        let ends = worker.replace_after_panic(slot);
        if !ends {
          registration.set(Some(WorkerRegistration::enter(&worker, slot)));
        }
        Failed { ends, left }
      };
      run_tasks(or_end(worker.take_first(slot)), take, fail);
    };
    thread::Builder::new().name(format!("{}-{number}", shared.name)).spawn(work).map(drop)
  }

  fn enter_blocking(self: &Arc<Self>, slot: usize) {
    let mut state = self.lock();
    let waiting = self.look(&state);
    let wakes = state.enter_blocking(slot, waiting, |new_slot| Self::start_thread(self, new_slot));
    self.settle(state);
    if wakes {
      self.available.notify_one();
    }
  }

  fn exit_blocking(&self, slot: usize) {
    let mut state = self.lock();
    let wakes = state.exit_blocking(slot);
    self.settle(state);
    if wakes {
      self.available.notify_all();
    }
  }

  /// Replaces a panicked worker thread on `slot` if the pool still needs
  /// workers, or retires `slot` immediately when the pool has surplus workers.
  /// Returns `true` when this panicked thread should exit `run_tasks`.
  fn replace_after_panic(self: &Arc<Self>, slot: usize) -> bool {
    let mut state = self.lock();
    let waiting = self.look(&state);
    let (stop, wakes) = state.replace(slot, waiting, |slot| Self::start_thread(self, slot));
    self.settle(state);
    if wakes {
      self.available.notify_one();
    }
    stop
  }

  /// Takes the first task of the thread that has just started for `slot`.
  fn take_first(self: &Arc<Self>, slot: usize) -> Option<Task> {
    let mut state = self.lock();
    state.arrive(slot);
    self.take_or_sleep(state, slot)
  }

  /// Takes the next task of the worker `slot`. Without one it waits, and
  /// returns `None` once the pool is shut down, has surplus workers above
  /// `effective_limit`, or the worker stays idle past `keep_alive_time` with no
  /// task waiting.
  fn take(self: &Arc<Self>, slot: usize) -> Option<Task> {
    self.queues.claim(slot, &self.gate).or_else(|| self.take_or_sleep(self.lock(), slot))
  }

  fn take_or_sleep(self: &Arc<Self>, mut state: MutexGuard<'_, ForkJoinState>, slot: usize) -> Option<Task> {
    let mut idled = false;
    loop {
      let waiting = self.look(&state);
      let surplus = state.is_surplus();
      let task = if surplus || waiting == 0 { None } else { self.queues.claim(slot, &self.gate) };
      if surplus || task.is_some() {
        if surplus {
          state.leave(slot, waiting);
        } else {
          state.go_on(slot);
        }
        // The submissions counted on this worker, and each only for its own
        // queue. What it leaves behind needs another one.
        let left = waiting - usize::from(task.is_some());
        let wakes = state.summon(left, |slot| Self::start_thread(self, slot)).unwrap_or(false);
        self.settle(state);
        if wakes {
          self.available.notify_one();
        }
        return task;
      }
      if waiting > 0 {
        // Workers that hold no pool lock were faster.
        continue;
      }
      if idled || state.is_shutdown() {
        state.leave(slot, waiting);
        self.settle(state);
        return None;
      }
      self.queues.end_streak(slot);
      state.fall_asleep(slot);
      self.gate.publish(&state.view());
      let (guard, waited) = self
        .available
        .wait_timeout_while(state, self.keep_alive_time, |state| state.keeps_sleeping())
        .unwrap_or_else(|poisoned| poisoned.into_inner());
      state = guard;
      state.wake_up();
      idled = waited.timed_out();
    }
  }
}
