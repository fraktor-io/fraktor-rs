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

//! The drive of a shutdown's run: the inputs it takes one at a time, the phases
//! it opens and closes, and the tasks it polls.

use alloc::boxed::Box;
use alloc::format;
use alloc::string::String;
use core::error::Error;
use core::fmt;
use core::future::ready;
use core::mem;
use core::task::{Context, Poll};
use core::time::Duration;

use crate::kernel::actor::actor_system::coordinated_shutdown::coordinated_shutdown_future::RunOutcome;
use crate::kernel::actor::actor_system::coordinated_shutdown::coordinated_shutdown_value::{
  finite_duration, ActivePhase, Driver, Input, Shared, StartedTask, Verdict, PHASE_ACTOR_SYSTEM_TERMINATE,
};
use crate::kernel::actor::actor_system::coordinated_shutdown::task::TaskFuture;
use crate::kernel::actor::actor_system::coordinated_shutdown::CoordinatedShutdownError;
use crate::kernel::actor::logging::LogLevel;
use crate::kernel::actor::scheduler::{FnSchedulerTask, ScheduleError, SchedulerTask};
use crate::kernel::execution_context::SubmitFailure;
use crate::kernel::execution_host::{catch_unwind, ignore_unwind, resume_panic};
use crate::kernel::routing::TimeoutError;
use crate::kernel::sync::{into_waker, Arc, ArcWake, LockCell, Weak};
use fraktor_actor_port::PanicPayload;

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

impl Shared {
  /// Queues `input` and, unless a drive is already queued or running,
  /// dispatches [`drive`](Self::drive) on `self.executor`.
  ///
  /// Tasks, futures, the scheduler and the log are never called on the
  /// submitting thread when `self.executor` is asynchronous or queued
  /// (as the system's internal dispatcher is, mirroring Pekko's
  /// `system.dispatchers.internalDispatcher`, `CoordinatedShutdown.scala:717`).
  pub(super) fn submit(&self, input: Input) {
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
  /// if the executor drops the task without running it (e.g. during shutdown). An executor
  /// that fails reports that, as the step of a Scala `Future` does. One that keeps the task
  /// without a thread still drives the run later.
  ///
  /// A panic of the report ends here. Pekko has no such report, because a `flatMap` of
  /// `CoordinatedShutdown.run` that is refused only fails its future
  /// (`CoordinatedShutdown.scala:720-768`), and the caller is whatever wakes a task of the phase.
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
    let handed_over = self.executor.execute(Box::new(move || {
      task_guard.ran = true;
      if let Some(shared) = task_guard.this.upgrade() {
        shared.drive();
      }
    }));
    guard.armed = false;
    if let Err(failure) = handed_over {
      ignore_unwind(|| SubmitFailure::Refused(failure).report_to(&self.executor));
    }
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
  /// and ends the run when none is left (`loop`, `CoordinatedShutdown.scala:720-768`).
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
        self.finish(Err(Arc::from(
          Box::new(CoordinatedShutdownError::UndefinedPhase { phase: name }) as Box<dyn Error + Send + Sync>
        )));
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
    let task = Arc::from(Box::new(FnSchedulerTask::run_on_close(move || {
      if let Some(shared) = this.upgrade() {
        shared.submit(Input::Deadline { epoch });
      }
    })) as Box<dyn SchedulerTask>);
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
      | Err(error) => self.finish(Err(Arc::from(Box::new(error) as Box<dyn Error + Send + Sync>))),
    }
  }

  /// Polls the task at `index` of the phase opened as `epoch`.
  fn poll_task(&self, epoch: u64, index: usize) {
    let taken = self.driver.with(|driver| driver.started.get_mut(&(epoch, index)).and_then(|task| task.future.take()));
    let Some(mut future) = taken else {
      return;
    };
    let waker = into_waker(Arc::new(TaskWaker { shared: self.this.clone(), epoch, index }));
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
  /// the run with a `TimeoutError` (`CoordinatedShutdown.scala:745-757`).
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
      self.finish(Err(Arc::from(Box::new(TimeoutError::new(message)) as Box<dyn Error + Send + Sync>)));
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

impl ArcWake for TaskWaker {
  fn wake_by_ref(&self) {
    if let Some(shared) = self.shared.upgrade() {
      shared.submit(Input::Poll { epoch: self.epoch, index: self.index });
    }
  }
}
