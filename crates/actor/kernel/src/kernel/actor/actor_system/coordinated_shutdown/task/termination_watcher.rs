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

//! The watcher that the actor termination tasks of the coordinated shutdown
//! wait on.

use alloc::boxed::Box;
use alloc::format;
use alloc::vec::Vec;
use core::error::Error;
use core::future::{poll_fn, Future};
use core::task::{Poll, Waker};
use core::time::Duration;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::WeakActorSystem;
use crate::kernel::actor::scheduler::{Cancellable, FnSchedulerTask, ScheduleError, SchedulerTask};
use crate::kernel::actor::Terminated;
use crate::kernel::message::Message;
use crate::kernel::routing::TimeoutError;
use crate::kernel::sync::{Arc, LockCell};
use fraktor_actor_port::sync::LockFactory;

#[cfg(test)]
#[path = "termination_watcher_test.rs"]
mod tests;

/// One task's wait for the end of an actor.
use alloc::vec;
use core::mem;
#[derive(Default)]
struct Waiting {
  outcome: Option<Result<(), TimeoutError>>,
  waker: Option<Waker>,
  timer: Option<Arc<dyn Cancellable>>,
}

type Waiter = Arc<LockCell<Waiting>>;

/// Ends `waiter` with `outcome` unless it has ended, and wakes its task
/// after the lock is released. Returns whether `outcome` was kept.
fn settle(waiter: &Waiter, outcome: Result<(), TimeoutError>) -> bool {
  let taken = waiter.with(|waiting| {
    if waiting.outcome.is_some() {
      return None;
    }
    waiting.outcome = Some(outcome);
    Some((waiting.waker.take(), waiting.timer.take()))
  });
  let Some((waker, timer)) = taken else {
    return false;
  };
  if let Some(timer) = timer {
    timer.cancel();
  }
  if let Some(waker) = waker {
    waker.wake();
  }
  true
}

/// Fails `waiter` when `timeout` passes before `actor` ends
/// (`WatchedTimedOut`, `CoordinatedShutdown.scala:948-952`).
fn arm_timeout(system: &WeakActorSystem, actor: &ActorRef, timeout: Duration, waiter: &Waiter) {
  let expired = Arc::clone(waiter);
  let message = format!(
    "Actor [{actor}] termination timed out after [{} milliseconds] during coordinated shutdown",
    timeout.as_millis()
  );
  let timed_out = TimeoutError::new(message);
  let cause = timed_out.clone();
  let task = Arc::from(Box::new(FnSchedulerTask::new(move || {
    settle(&expired, Err(cause.clone()));
  })) as Box<dyn SchedulerTask>);
  match system.scheduler().schedule_once(timeout, task, system.default_task_executor()) {
    | Ok(timer) => {
      let unused =
        waiter.with(|waiting| if waiting.outcome.is_none() { Err(waiting.timer.replace(timer)) } else { Ok(timer) });
      match unused {
        | Ok(timer) => {
          timer.cancel();
        },
        | Err(replaced) => drop(replaced),
      }
    },
    // A timeout of zero has passed, although no dispatcher ran its task.
    | Err(ScheduleError::TaskRefused(_) | ScheduleError::TaskKeptWithoutThread(_)) => {
      settle(waiter, Err(timed_out));
    },
    | Err(_) => {},
  }
}

/// The tasks waiting for each actor, and the waited actors that have ended
/// (`alreadySeenTerminated` in the original).
#[derive(Default)]
struct Watched {
  waiting: Vec<(ActorRef, Vec<Waiter>)>,
  terminated: Vec<ActorRef>,
}

impl Watched {
  /// Takes the tasks waiting for `actor`, which has ended, and remembers it
  /// when it was waited for.
  fn ended(&mut self, actor: &ActorRef) -> Vec<Waiter> {
    let position = self.waiting.iter().position(|(waited, _)| waited == actor);
    let waiters = position.map(|index| self.waiting.swap_remove(index).1).unwrap_or_default();
    if !waiters.is_empty() && !self.terminated.contains(actor) {
      self.terminated.push(actor.clone());
    }
    waiters
  }
}

/// The name of the watcher of other systems' actors under `/system`
/// (`coordinatedShutdownTerminationWatcher`, `CoordinatedShutdown.scala:541-542`).
const REMOTE_WATCHER_NAME: &str = "coordinatedShutdownTerminationWatcher";

/// Ends the tasks waiting for `actor`, after the table's lock is released.
fn actor_ended(watched: &LockCell<Watched>, actor: &ActorRef) {
  let waiters = watched.with(|watched| watched.ended(actor));
  for waiter in &waiters {
    settle(waiter, Ok(()));
  }
}

/// The watcher of the actor termination tasks.
///
/// Mirrors `CoordinatedShutdownTerminationWatcher`
/// (`CoordinatedShutdown.scala:902-956`): a task waits until the actor it
/// names ends, or fails with a [`TimeoutError`] when its phase's timeout
/// passes first. An actor that has already ended lets a task end at once.
/// The original is an actor under `/system` that watches the actors. Here the
/// watcher hears of every actor of its system that stops through the system's
/// termination callbacks, registered when the first task runs, so it keeps
/// hearing while the end of the system stops the actors of `/system`
/// together. An actor of another system is watched as the original watches
/// it, by a function reference under `/system` that receives its
/// `Terminated`.
pub(crate) struct TerminationWatcher {
  locks: &'static dyn LockFactory,
  watched: Arc<LockCell<Watched>>,
  listening: LockCell<bool>,
  remote_watcher: LockCell<Option<ActorRef>>,
}

impl TerminationWatcher {
  pub(crate) fn new(locks: &'static dyn LockFactory) -> Self {
    Self {
      locks,
      watched: Arc::new(LockCell::new(locks.new_lock(), "TerminationWatcher::watched", Watched::default())),
      listening: LockCell::new(locks.new_lock(), "TerminationWatcher::listening", false),
      remote_watcher: LockCell::new(locks.new_lock(), "TerminationWatcher::remote_watcher", None),
    }
  }

  /// Returns a future that ends when `actor` has ended, or fails when
  /// `timeout` passes first.
  pub(crate) fn watch(
    &self,
    system: &WeakActorSystem,
    actor: &ActorRef,
    timeout: Duration,
  ) -> impl Future<Output = Result<(), Box<dyn Error + Send + Sync>>> + Send + 'static {
    self.listen(system);
    let waiter: Waiter =
      Arc::new(LockCell::new(self.locks.new_lock(), "TerminationWatcher::waiter", Waiting::default()));
    let seen = self.watched.with(|watched| {
      let seen = watched.terminated.contains(actor);
      if !seen {
        match watched.waiting.iter_mut().find(|(waited, _)| waited == actor) {
          | Some((_, waiters)) => waiters.push(Arc::clone(&waiter)),
          | None => watched.waiting.push((actor.clone(), vec![Arc::clone(&waiter)])),
        }
      }
      seen
    });
    if seen {
      settle(&waiter, Ok(()));
    } else {
      arm_timeout(system, actor, timeout, &waiter);
      if system.owns(actor) {
        // An actor that ended before its wait was registered is not
        // reported to the callbacks again.
        if system.is_actor_terminated(actor) {
          actor_ended(&self.watched, actor);
        }
      } else {
        // The system knows only its own actors: whether another system's
        // actor has ended is told by that system, through a watch.
        let watcher = self.remote_watcher(system);
        system.watch(&watcher, actor);
      }
    }
    poll_fn(move |context| {
      let waker = context.waker().clone();
      let (outcome, unused) = waiter.with(|waiting| match waiting.outcome.take() {
        | Some(outcome) => (Some(outcome), Some(waker)),
        | None => (None, waiting.waker.replace(waker)),
      });
      drop(unused);
      match outcome {
        | Some(outcome) => Poll::Ready(outcome.map_err(|timeout| Box::new(timeout) as Box<dyn Error + Send + Sync>)),
        | None => Poll::Pending,
      }
    })
  }

  /// Returns the function reference that watches the actors of other
  /// systems, creating it on the first use. A waker that panics fails in this
  /// system, as it does for an actor of its own, and not in the system that
  /// stops the actor.
  fn remote_watcher(&self, system: &WeakActorSystem) -> ActorRef {
    if let Some(watcher) = self.remote_watcher.with(|watcher| watcher.clone()) {
      return watcher;
    }
    let watched = Arc::clone(&self.watched);
    let home = system.clone();
    let watcher = system.function_ref(REMOTE_WATCHER_NAME, move |_: Option<&ActorRef>, message: Message| {
      if let Some(terminated) = message.downcast_ref::<Terminated>() {
        home.run_termination_callback(|| actor_ended(&watched, terminated.target()));
      }
    });
    let (kept, unused) = self.remote_watcher.with(|slot| match slot {
      | Some(kept) => (kept.clone(), Some(watcher)),
      | None => (slot.insert(watcher).clone(), None),
    });
    drop(unused);
    kept
  }

  /// Registers the termination callback on the first use.
  fn listen(&self, system: &WeakActorSystem) {
    if self.listening.with(|listening| mem::replace(listening, true)) {
      return;
    }
    let watched = Arc::clone(&self.watched);
    system.on_termination(move |actor: &ActorRef| actor_ended(&watched, actor));
  }
}
