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

//! Receive-timeout indexing, scheduling, cancellation, and firing for
//! [`SharedTables`].

use alloc::{
  boxed::Box,
  collections::BTreeMap,
  string::{String, ToString},
};
use core::{any::TypeId, mem, time::Duration};

use fraktor_actor_port::{supervision::RunOutcome, PanicPayload};

use crate::kernel::actor::actor_ref::{ActorRef, WeakActorRef};
use crate::kernel::actor::actor_system::configuration::check_max_delay;
use crate::kernel::actor::receive_timeout::ReceiveTimeout;
use crate::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use crate::kernel::actor::receive_timeout::ReceiveTimeoutState;
use crate::kernel::actor::scheduler::wheel_deadline_rounded;
use crate::kernel::actor::scheduler::ScheduleError;
use crate::kernel::actor::scheduler::Scheduler;
use crate::kernel::actor::scheduler::SchedulerTask;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::supervision::ErrorCause;
use crate::kernel::actor::timer::NotInfluenceReceiveTimeoutTimerMsg;
use crate::kernel::actor::Identify;
use crate::kernel::execution_context::run_past;
use crate::kernel::execution_host::{catch_unwind, resume_panic};
use crate::kernel::executor::executor_value::{ActorKey, ExecutorState, SharedTables};
use crate::kernel::executor::ActorCell;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::sync::Weak;

/// Ordered index of scheduled receive timeouts by `(deadline, seq)`.
pub(in super::super) type ReceiveTimeoutIndex = BTreeMap<(Duration, u64), (ActorKey, u32)>;

/// The reverse of [`ReceiveTimeoutIndex`]: the row an actor stands in.
pub(in super::super) type ReceiveTimeoutIndexed = BTreeMap<ActorKey, (Duration, u64)>;

impl ExecutorState {
  pub(in super::super) fn sync_receive_timeout_index(&mut self, key: ActorKey) {
    if let Some((old_deadline, old_seq)) = self.receive_timeout_indexed.remove(&key) {
      self.receive_timeout_index.remove(&(old_deadline, old_seq));
    }
    if let Some((state, _, _)) = self.receive_timeouts.get(&key) {
      if let Some((deadline, _)) = state.scheduled() {
        self.timer_seq += 1;
        let seq = self.timer_seq;
        self.timer_floor.lower(deadline);
        self.receive_timeout_index.insert((deadline, seq), (key, state.version()));
        self.receive_timeout_indexed.insert(key, (deadline, seq));
      }
    }
  }

  /// Takes the row of a receive timeout that has come, and returns its weak
  /// actor reference and the timeout to send, or `None` when the row is out of
  /// date. Upgrades and drops occur outside `SharedTables::inner` (#401).
  pub(super) fn take_receive_timeout(&mut self, (deadline, seq): (Duration, u64)) -> Option<DueReceiveTimeout> {
    let (key, version) = self.receive_timeout_index.remove(&(deadline, seq))?;
    self.receive_timeout_indexed.remove(&key);
    let (state, weak_target, _) = self.receive_timeouts.get_mut(&key)?;
    let (_, timeout) = state.scheduled().filter(|&(at, _)| at == deadline && state.version() == version)?;
    state.mark_fired();
    Some(DueReceiveTimeout { target: weak_target.clone(), timeout })
  }
}

/// A receive timeout whose deadline has come.
pub(super) struct DueReceiveTimeout {
  target: WeakActorRef,
  timeout: Duration,
}

impl SharedTables {
  /// Panics when a finite receive timeout cannot be timed.
  pub(crate) fn require_receive_timeout_clock(&self) {
    if self.scheduler.supplied().is_some() {
      return;
    }
    assert!(self.now_opt().is_some(), "a finite receive timeout needs a monotonic clock, but this system has none");
  }

  /// Registers a payload type whose messages do not influence the receive
  /// timeout, as `register_dead_letter_suppression` does for its table.
  pub(crate) fn register_not_influence_receive_timeout(&self, id: TypeId) {
    self.not_influence_receive_timeout.register(id);
  }

  /// Returns whether `message` does not influence the receive timeout.
  #[cfg(feature = "test-support")]
  pub(crate) fn is_not_influence_receive_timeout(&self, message: &Message) -> bool {
    Self::is_not_influence_kind(message)
      || self.not_influence_receive_timeout.contains(message.receive_timeout_type_id())
  }

  /// Returns whether a message whose payload is of `payload_type` influences
  /// the receive timeout of `cell`'s actor, looking the registered types up
  /// in the cell's own snapshot.
  fn influences_receive_timeout(&self, cell: &mut ActorCell, payload_type: TypeId) -> bool {
    !(payload_type == TypeId::of::<Identify>()
      || payload_type == TypeId::of::<NotInfluenceReceiveTimeoutTimerMsg>()
      || self.not_influence_receive_timeout.contains_in(cell.not_influence_snapshot(), payload_type))
  }

  fn is_not_influence_kind(message: &Message) -> bool {
    message.is::<Identify>() || message.is::<NotInfluenceReceiveTimeoutTimerMsg>()
  }

  /// Returns a shared predicate checking whether a user message does not
  /// influence the receive timeout.
  pub(crate) fn not_influence_check(&self) -> Arc<dyn Fn(&Message) -> bool + Send + Sync> {
    let registry = Arc::clone(&self.not_influence_receive_timeout);
    Arc::from(Box::new(move |message: &Message| {
      Self::is_not_influence_kind(message) || registry.contains(message.receive_timeout_type_id())
    }) as Box<dyn Fn(&Message) -> bool + Send + Sync>)
  }

  /// Asks `message` for the type that says whether it influences the receive
  /// timeout, when `cell`'s actor has set one. No other actor needs the
  /// answer: one that sets its first timeout while it handles `message` has
  /// changed it, which starts the timeout whatever the message is. Pekko asks
  /// then too, to the same end (`ReceiveTimeout.scala:50-54`).
  ///
  /// A user's envelope may panic. Pekko asks outside the `try` of
  /// `ActorCell.invoke` (`ActorCell.scala:568-585`), so an exception there
  /// loses the message and does not fail the actor. It leaves `Mailbox.run`,
  /// whose `finally` schedules the mailbox again (`Mailbox.scala:262-272`), and
  /// is logged as [`report_uncaught_error`](Self::report_uncaught_error) does.
  /// Without a failure catcher the panic unwinds as any actor's does.
  ///
  /// # Errors
  ///
  /// Returns `Err(())` after it has logged the panic of the envelope and
  /// dropped the lost message under the failure catcher (so a panicking `Drop`
  /// on the lost envelope cannot unwind out of the mailbox run either).
  pub(in super::super) fn receive_timeout_type(
    &self,
    cell: &ActorCell,
    message: Message,
  ) -> Result<(Message, Option<TypeId>), ()> {
    if !cell.activity().receive_timeout_set() {
      return Ok((message, None));
    }
    let Some(catcher) = self.failure_catcher() else {
      let payload_type = message.receive_timeout_type_id();
      return Ok((message, Some(payload_type)));
    };
    let mut asked = None;
    match catcher.run(&mut || asked = Some(message.receive_timeout_type_id())) {
      | RunOutcome::Completed => Ok((message, asked)),
      | failure => {
        self.report_uncaught_error(failure, catcher);
        let mut lost = Some(message);
        if let RunOutcome::Failed { payload: Some(payload), .. } = catcher.run(&mut || drop(lost.take())) {
          Self::drop_caught(payload, catcher);
        }
        Err(())
      },
    }
  }

  /// Runs `cancelReceiveTimeoutIfNeeded` before `cell` handles a message
  /// whose payload is of `payload_type`, or one that always influences the
  /// timeout when it is `None`, and returns what
  /// [`receive_timeout_end`](Self::receive_timeout_end) compares against. An
  /// actor that never set a receive timeout has nothing to cancel, so no
  /// table is read for it.
  pub(in super::super) fn receive_timeout_begin(
    &self,
    cell: &mut ActorCell,
    payload_type: Option<TypeId>,
  ) -> Option<(bool, u32)> {
    if !cell.activity().receive_timeout_set() {
      return None;
    }
    let influences = payload_type.is_none_or(|payload_type| self.influences_receive_timeout(cell, payload_type));
    Some((influences, self.receive_timeout_before(cell.key(), influences)))
  }

  /// Runs `checkReceiveTimeoutIfNeeded` after `cell` handled the message
  /// [`receive_timeout_begin`](Self::receive_timeout_begin) began, given what
  /// it returned. A handler that set the timeout for the first time is
  /// checked as one that changed the version from 0, as an actor without
  /// state reads.
  pub(in super::super) fn receive_timeout_end(
    &self,
    cell: &mut ActorCell,
    payload_type: Option<TypeId>,
    begun: Option<(bool, u32)>,
  ) {
    let (influences, before) = match begun {
      | Some(begun) => begun,
      | None if cell.activity().receive_timeout_set() => {
        (payload_type.is_none_or(|payload_type| self.influences_receive_timeout(cell, payload_type)), 0)
      },
      | None => return,
    };
    if let Err(rejection) = self.receive_timeout_after(cell.key(), influences, before) {
      self.report_receive_timeout_rejection(cell, rejection);
    }
  }

  /// Records the receive timeout `actor` set last.
  pub(crate) fn set_receive_timeout(&self, actor: &ActorRef, timeout: ReceiveTimeoutSetting) {
    if !self.is_local(actor) {
      return;
    }
    let key = actor.key();
    if let Some(activity) = actor.actor_node().filter(|node| node.is_active()).and_then(|node| node.activity()) {
      activity.note_receive_timeout_set();
    }
    let runs_on_threads =
      actor.mailbox_endpoint().is_some_and(|mailbox| mailbox.pool_slot().is_some() || mailbox.runs_on_calling_thread());
    let weak = actor.downgrade();
    let displaced = self.inner.with(|s| {
      let displaced = match s.receive_timeouts.get_mut(&key) {
        | Some((state, target, on_threads)) => {
          state.set_receive_timeout(timeout);
          *on_threads = runs_on_threads;
          Some(mem::replace(target, weak))
        },
        | None => {
          s.receive_timeouts.insert(key, (ReceiveTimeoutState::new(timeout), weak, runs_on_threads));
          None
        },
      };
      if self.scheduler.supplied().is_none() {
        s.sync_receive_timeout_index(key);
      }
      displaced
    });
    drop(displaced);
  }

  /// Returns the receive timeout `key`'s actor set last, or
  /// [`ReceiveTimeoutSetting::Undefined`] when it never set one.
  pub(crate) fn receive_timeout_setting(&self, key: ActorKey) -> ReceiveTimeoutSetting {
    self
      .inner
      .with(|s| s.receive_timeouts.get(&key).map_or(ReceiveTimeoutSetting::Undefined, |(state, _, _)| state.setting()))
  }

  /// Runs `cancelReceiveTimeoutIfNeeded` for the handling of one message
  /// of `key`'s actor and returns the version from before the handling.
  fn receive_timeout_before(&self, key: ActorKey, influences: bool) -> u32 {
    let (version, cancelled) = self.inner.with(|s| {
      let mut cancelled = None;
      let version = match s.receive_timeouts.get_mut(&key) {
        | Some((state, _, _)) => {
          if influences {
            state.cancel_task();
            cancelled = s.receive_timeout_tasks.remove(&key);
          }
          state.version()
        },
        | None => 0,
      };
      if self.scheduler.supplied().is_none() {
        s.sync_receive_timeout_index(key);
      }
      (version, cancelled)
    });
    if let Some((_, Some(handle))) = cancelled {
      handle.cancel();
    }
    version
  }

  /// Runs `checkReceiveTimeoutIfNeeded` after one handling of `key`'s actor.
  fn receive_timeout_after(&self, key: ActorKey, influences: bool, before: u32) -> Result<(), ScheduleError> {
    let (present, changed) = self.inner.with(|s| {
      let changed = s.receive_timeouts.get(&key).map_or(0, |(state, _, _)| state.version()) != before;
      (s.receive_timeouts.contains_key(&key), changed)
    });
    if present || changed {
      self.check_receive_timeout(key, influences || changed)
    } else {
      Ok(())
    }
  }

  /// Runs `checkReceiveTimeout` once `cell`'s actor has started or
  /// restarted. An actor that never set a receive timeout has nothing to
  /// schedule, so no table is read for it.
  pub(in super::super) fn start_receive_timeout(&self, cell: &ActorCell) -> Result<(), String> {
    if cell.activity().receive_timeout_set() {
      self.check_receive_timeout(cell.key(), true).map_err(|rejection| rejection.to_string())
    } else {
      Ok(())
    }
  }

  /// Runs `checkReceiveTimeout` for `key`'s actor.
  fn check_receive_timeout(&self, key: ActorKey, reschedule: bool) -> Result<(), ScheduleError> {
    if let Some(scheduler) = self.scheduler.supplied() {
      return self.check_receive_timeout_with_custom_scheduler(key, reschedule, scheduler);
    }
    let (zero_timeout, finite) = self.inner.with(|s| {
      let setting = s.receive_timeouts.get(&key).map(|(state, _, _)| state.setting());
      (
        matches!(setting, Some(ReceiveTimeoutSetting::Finite(timeout)) if timeout == Duration::ZERO),
        matches!(setting, Some(ReceiveTimeoutSetting::Finite(_))),
      )
    });
    if zero_timeout {
      let weak_target = self.inner.with(|s| {
        let (state, weak_target, _) = s.receive_timeouts.get_mut(&key)?;
        let send_now = state.check_zero_timeout(reschedule);
        let weak = send_now.then(|| weak_target.clone());
        s.sync_receive_timeout_index(key);
        weak
      });
      if let Some(target) = weak_target
        .and_then(|weak| weak.upgrade())
        .filter(|target| self.is_local(target) && target.actor_node().is_some_and(|node| node.is_active()))
      {
        let sender = self.dead_letters();
        target.send_message(Message::new(ReceiveTimeout::new(Duration::ZERO)), sender);
      }
      return Ok(());
    }
    let now = if finite {
      match self.now_opt() {
        | Some(now) => now,
        | None => return Ok(()),
      }
    } else {
      Duration::ZERO
    };
    let request = self.inner.with(|s| {
      let mut rejection = None;
      let mut scheduled_timeout = None;
      let tick_duration = s.scheduler_tick_duration;
      if let Some((state, _, _)) = s.receive_timeouts.get_mut(&key) {
        if state.needs_schedule(reschedule) {
          state.clear_scheduled();
          let timeout = match state.setting() {
            | ReceiveTimeoutSetting::Finite(timeout) => timeout,
            | _ => Duration::ZERO,
          };
          if let Err(message) = check_max_delay(tick_duration, timeout) {
            rejection = Some(ScheduleError::DelayTooLong(message));
          } else {
            scheduled_timeout = Some(timeout);
          }
        }
      }
      if let Some(rejection) = rejection {
        s.sync_receive_timeout_index(key);
        return Err(rejection);
      }
      let deadline = scheduled_timeout.and_then(|timeout| {
        let origin = self.scheduler.wheel()?.wheel_origin_nanos(now);
        wheel_deadline_rounded(origin, now, timeout, tick_duration)
      });
      if let Some((state, _, _)) = s.receive_timeouts.get_mut(&key) {
        state.check(reschedule, deadline);
      }
      s.sync_receive_timeout_index(key);
      Ok(self.request_look_for(s, key, now))
    })?;
    if let Some(request) = request {
      self.book_look(request);
    }
    Ok(())
  }

  /// Reports a receive timeout the scheduler rejected after `cell` handled
  /// a message.
  pub(in super::super) fn report_receive_timeout_rejection(&self, cell: &ActorCell, rejection: ScheduleError) {
    if self.has_failure_catcher() {
      let error = ActorError::from(rejection);
      let (cause_name, message) = (error.cause_type(), error.to_string());
      let cause = ErrorCause::from_actor_error(error);
      self.publish_child_failure(&cell.self_ref(), cause_name, Some(&message), Some(cause));
    } else {
      panic!("{rejection}");
    }
  }

  /// Drops the receive timeout state of `cell`'s actor, which has none when it
  /// never set a receive timeout.
  pub(in super::super) fn clear_receive_timeout(&self, cell: &ActorCell) {
    if !cell.activity().receive_timeout_set() {
      return;
    }
    let key = cell.key();
    let (removed, cancelled) = self.inner.with(|s| {
      let removed = s.receive_timeouts.remove(&key);
      if self.scheduler.supplied().is_none() {
        s.sync_receive_timeout_index(key);
      }
      (removed, s.receive_timeout_tasks.remove(&key))
    });
    drop(removed);
    if let Some((_, Some(handle))) = cancelled {
      handle.cancel();
    }
  }

  fn check_receive_timeout_with_custom_scheduler(
    &self,
    key: ActorKey,
    reschedule: bool,
    scheduler: &Arc<dyn Scheduler>,
  ) -> Result<(), ScheduleError> {
    let (old, plan) = self.inner.with(|s| {
      let Some((state, weak_target, _)) = s.receive_timeouts.get_mut(&key) else {
        return (s.receive_timeout_tasks.remove(&key), None);
      };
      let ReceiveTimeoutSetting::Finite(timeout) = state.setting() else {
        state.check(reschedule, None);
        return (s.receive_timeout_tasks.remove(&key), None);
      };
      if !state.needs_schedule(reschedule) {
        return (None, None);
      }
      state.check(reschedule, Some(Duration::ZERO));
      let weak_target = weak_target.clone();
      s.timer_seq += 1;
      let token = s.timer_seq;
      let old = s.receive_timeout_tasks.insert(key, (token, None));
      let shared = s.self_shared.clone();
      (old, Some((token, timeout, weak_target, shared)))
    });
    if let Some((_, Some(handle))) = old {
      handle.cancel();
    }
    let Some((token, timeout, weak_target, shared)) = plan else {
      return Ok(());
    };
    let Some(target) = weak_target
      .upgrade()
      .filter(|target| self.is_local(target) && target.actor_node().is_some_and(|node| node.is_active()))
    else {
      let stale = self.inner.with(|s| {
        if s.receive_timeout_tasks.get(&key).is_some_and(|entry| entry.0 == token) {
          s.receive_timeout_tasks.remove(&key)
        } else {
          None
        }
      });
      if let Some((_, Some(handle))) = stale {
        handle.cancel();
      }
      return Ok(());
    };
    let own = target.mailbox_endpoint().and_then(|mailbox| mailbox.dispatcher());
    let task: Arc<dyn SchedulerTask> = Arc::from(Box::new(ReceiveTimeoutSchedulerTask {
      shared,
      key,
      token,
      timeout,
      target,
    }) as Box<dyn SchedulerTask>);
    let dispatcher = match own {
      | Some(own) => Arc::from(Box::new(self.dispatcher_execution_context.on_dispatcher(own)) as Box<dyn TaskExecutor>),
      | None => Arc::clone(&self.default_task_executor),
    };
    match scheduler.schedule_once(timeout, task, dispatcher) {
      | Ok(cancellable) => {
        let stale = self.inner.with(|s| match s.receive_timeout_tasks.get_mut(&key) {
          | Some(entry) if entry.0 == token => entry.1.replace(cancellable),
          | _ => Some(cancellable),
        });
        if let Some(stale) = stale {
          stale.cancel();
        }
        Ok(())
      },
      | Err(error) => {
        let removed = self.inner.with(|s| {
          if !s.receive_timeout_tasks.get(&key).is_some_and(|e| e.0 == token) {
            return None;
          }
          if let Some((state, _, _)) = s.receive_timeouts.get_mut(&key) {
            state.clear_scheduled();
          }
          s.receive_timeout_tasks.remove(&key)
        });
        drop(removed);
        match error {
          | ScheduleError::DelayTooLong(_)
          | ScheduleError::InvalidPeriod(_)
          | ScheduleError::TaskRefused(_)
          | ScheduleError::TaskKeptWithoutThread(_) => Err(error),
          | ScheduleError::SchedulerShutDown(_) => Ok(()),
        }
      },
    }
  }

  /// Sends the `ReceiveTimeout` of a task that the supplied scheduler runs.
  ///
  /// The task sends whatever has become of the actor and its timeout since the
  /// scheduler handed it over, because a cancel that comes later is too late
  /// (`LightArrayRevolverScheduler.scala:403-424`).
  fn fire_scheduled_receive_timeout(&self, key: ActorKey, token: u64, timeout: Duration, target: &ActorRef) {
    let fired = self.inner.with(|s| {
      if !s.receive_timeout_tasks.get(&key).is_some_and(|entry| entry.0 == token) {
        return None;
      }
      if let Some((state, _, _)) = s.receive_timeouts.get_mut(&key) {
        state.mark_fired();
      }
      s.receive_timeout_tasks.remove(&key)
    });
    drop(fired);
    let sender = self.dead_letters();
    target.send_message(Message::new(ReceiveTimeout::new(timeout)), sender);
  }

  /// Fires the earliest receive timeout when it is due by `latest`.
  pub(in super::super) fn fire_one_receive_timeout(&self, latest: Duration) -> bool {
    let outcome = self.inner.with(|s| {
      let (&row, _) = s.receive_timeout_index.iter().next()?;
      (row.0 <= latest).then(|| s.take_receive_timeout(row))
    });
    let Some(timeout) = outcome else {
      return false;
    };
    if let Err(payload) = self.send_receive_timeout(timeout) {
      resume_panic(payload);
    }
    true
  }

  /// Sends the `ReceiveTimeout` of a deadline that has come, from no sender.
  ///
  /// In a system that drives itself, the dispatcher of the actor sends it, as
  /// the task of `scheduleOnce(...)(this.dispatcher)` does
  /// (`ReceiveTimeout.scala:74-78`): a send runs the code of the mailbox, and
  /// can wait for room in it. Elsewhere the thread that found the deadline sends it, which may
  /// have taken it out of a run of any actor. What comes out of the send is reported as that
  /// task reports it, and fails nobody there.
  ///
  /// # Errors
  ///
  /// Returns the panic of the log handler that got the refusal of the dispatcher. It ends the
  /// timer thread in Pekko (`LightArrayRevolverScheduler.scala:403-414`).
  pub(super) fn send_receive_timeout(&self, due: Option<DueReceiveTimeout>) -> Result<(), PanicPayload> {
    let Some(DueReceiveTimeout { target, timeout }) = due else {
      return Ok(());
    };
    let Some(target) = target
      .upgrade()
      .filter(|target| self.is_local(target) && target.actor_node().is_some_and(|node| node.is_active()))
    else {
      return Ok(());
    };
    let own = target.mailbox_endpoint().and_then(|mailbox| mailbox.dispatcher());
    let sender = self.dead_letters();
    let send = move || target.send_message(Message::new(ReceiveTimeout::new(timeout)), sender);
    match own {
      | Some(own) if self.scheduler.drives_itself() => {
        let context = self.dispatcher_execution_context.on_dispatcher(own);
        catch_unwind(|| context.execute_or_report(Box::new(send)))
      },
      | own => {
        let bound = own.map(|own| self.dispatcher_execution_context.on_dispatcher(own));
        run_past(bound.as_ref().unwrap_or(&*self.dispatcher_execution_context), send);
        Ok(())
      },
    }
  }
}

struct ReceiveTimeoutSchedulerTask {
  shared: Weak<SharedTables>,
  key: ActorKey,
  token: u64,
  timeout: Duration,
  target: ActorRef,
}

impl SchedulerTask for ReceiveTimeoutSchedulerTask {
  fn run(&self) {
    if let Some(shared) = self.shared.upgrade() {
      shared.fire_scheduled_receive_timeout(self.key, self.token, self.timeout, &self.target);
    }
  }
}
