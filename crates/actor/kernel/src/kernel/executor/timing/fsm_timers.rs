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

//! FSM state timer scheduling, cancellation, and firing for
//! [`SharedTables`].

use alloc::{
  boxed::Box,
  string::{self, ToString},
  vec::Vec,
};
#[cfg(feature = "test-support")]
use core::iter;
use core::time::Duration;

use super::super::executor_value::{ActorKey, ExecutorState, SharedTables};
use super::ClockGeneration;
use crate::kernel::{
  actor::actor_ref::ActorRef,
  actor::fsm::FsmTimerMark,
  actor::scheduler::{wheel_deadline_rounded, Cancellable, Scheduler, SchedulerTask},
  message::Message,
  sync::{Arc, Weak},
};

/// The slot of one state timer of one actor in the executor's FSM table.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(in super::super) enum FsmTimerSlot {
  /// The state timer.
  State,
  /// One more state timer armed beside the standing one by a
  /// synchronous `set_state`, told apart from every other such
  /// reservation by the number the executor handed it.
  #[cfg(feature = "test-support")]
  StateExtra {
    /// The number that tells this reservation apart.
    id: u64,
  },
}

/// One FSM timer the executor holds for an actor.
pub(in super::super) struct FsmScheduledTimer {
  pub(in super::super) deadline: Duration,
  pub(in super::super) seq: u64,
  pub(in super::super) generation: u64,
  /// The actor this timer fires at, kept so that a timer left behind
  /// by a stopped actor can still be sent to it once, which the
  /// system's dead letters then report.
  target: ActorRef,
  /// Handle returned by an injected custom scheduler, if one scheduled this timer.
  cancellable: Option<Arc<dyn Cancellable>>,
}

impl FsmScheduledTimer {
  pub(in super::super) fn take_cancellable(&mut self) -> Option<Arc<dyn Cancellable>> {
    self.cancellable.take()
  }
}

fn cancel_fsm_scheduled(old: Option<FsmScheduledTimer>) {
  if let Some(mut old) = old {
    if let Some(handle) = old.take_cancellable() {
      handle.cancel();
    }
    drop(old);
  }
}

impl ExecutorState {
  pub(in super::super) fn rebase_fsm_timers(
    &mut self,
    previous_now: Duration,
    installed_now: Duration,
    dropped: &mut Vec<FsmScheduledTimer>,
  ) {
    let rows: Vec<((ActorKey, FsmTimerSlot), Duration, u64)> =
      self.fsm_timers.iter().map(|(id, timer)| (id.clone(), timer.deadline, timer.seq)).collect();
    for ((key, slot), deadline, seq) in rows {
      let remaining = deadline.saturating_sub(previous_now);
      match installed_now.checked_add(remaining) {
        | Some(new_deadline) => {
          self.fsm_timer_index.remove(&(deadline, seq));
          if let Some(timer) = self.fsm_timers.get_mut(&(key, slot.clone())) {
            timer.deadline = new_deadline;
          }
          self.timer_floor.lower(new_deadline);
          self.fsm_timer_index.insert((new_deadline, seq), (key, slot));
        },
        | None => {
          if let Some(old) = self.remove_fsm_timer(key, &slot) {
            dropped.push(old);
          }
        },
      }
    }
  }

  pub(in super::super) fn remove_fsm_timer(&mut self, key: ActorKey, slot: &FsmTimerSlot) -> Option<FsmScheduledTimer> {
    let old = self.fsm_timers.remove(&(key, slot.clone()));
    if let Some(ref removed) = old {
      self.fsm_timer_index.remove(&(removed.deadline, removed.seq));
    }
    #[cfg(feature = "test-support")]
    if matches!(slot, FsmTimerSlot::StateExtra { .. }) {
      self.untrack_state_extra(key, slot);
    }
    old
  }

  #[cfg(feature = "test-support")]
  fn track_state_extra(&mut self, key: ActorKey, slot: &FsmTimerSlot) {
    let slots = self.fsm_state_extra_slots.entry(key).or_default();
    if !slots.contains(slot) {
      slots.push(slot.clone());
    }
  }

  #[cfg(feature = "test-support")]
  fn untrack_state_extra(&mut self, key: ActorKey, slot: &FsmTimerSlot) {
    let empty = match self.fsm_state_extra_slots.get_mut(&key) {
      | Some(slots) => {
        slots.retain(|held| held != slot);
        slots.is_empty()
      },
      | None => false,
    };
    if empty {
      self.fsm_state_extra_slots.remove(&key);
    }
  }
}

impl SharedTables {
  fn insert_fsm_timer(
    &self,
    key: ActorKey,
    slot: FsmTimerSlot,
    generation: u64,
    delay: Duration,
  ) -> Result<(), string::String> {
    let old = self.inner.with(|s| s.remove_fsm_timer(key, &slot));
    cancel_fsm_scheduled(old);
    if let Some(scheduler) = &self.custom_scheduler {
      return self.insert_fsm_timer_with_custom_scheduler(key, slot, generation, delay, scheduler);
    }
    let Some(now) = self.now_opt() else {
      return Err(string::String::from(
        "FSM timer: a finite FSM timer needs a monotonic clock, but this system has none",
      ));
    };
    if delay == Duration::ZERO {
      let target = self.inner.with(|s| s.actors.get(&key).map(|entry| entry.self_ref.clone()));
      if let Some(target) = target {
        deliver_fsm_timer(&target, target.clone(), generation);
      }
      return Ok(());
    }
    let replaced = self.inner.with(|s| {
      let entry = s.actors.get(&key)?;
      let target = entry.self_ref.clone();
      let origin = self.scheduler.wheel_origin_nanos(now);
      let deadline = wheel_deadline_rounded(origin, now, delay, s.scheduler_tick_duration)?;
      s.timer_seq += 1;
      let seq = s.timer_seq;
      let prev = s
        .fsm_timers
        .insert((key, slot.clone()), FsmScheduledTimer { deadline, seq, generation, target, cancellable: None });
      s.timer_floor.lower(deadline);
      s.fsm_timer_index.insert((deadline, seq), (key, slot.clone()));
      #[cfg(feature = "test-support")]
      if matches!(slot, FsmTimerSlot::StateExtra { .. }) {
        s.track_state_extra(key, &slot);
      }
      prev
    });
    drop(replaced);
    Ok(())
  }

  /// Registers the state timer of `key`'s actor.
  pub(crate) fn schedule_fsm_state_timer(
    &self,
    key: ActorKey,
    generation: u64,
    delay: Duration,
  ) -> Result<(), string::String> {
    self.insert_fsm_timer(key, FsmTimerSlot::State, generation, delay)
  }

  /// Registers one more state timer of `key`'s actor beside the one
  /// that already stands, for a synchronous `set_state`.
  #[cfg(feature = "test-support")]
  pub(crate) fn schedule_fsm_state_timer_additional(
    &self,
    key: ActorKey,
    generation: u64,
    delay: Duration,
  ) -> Result<(), string::String> {
    let id = self.inner.with(|s| {
      s.next_fsm_state_extra += 1;
      s.next_fsm_state_extra
    });
    self.insert_fsm_timer(key, FsmTimerSlot::StateExtra { id }, generation, delay)
  }

  /// Cancels the state timer of `key`'s actor.
  pub(crate) fn cancel_fsm_state_timer(&self, key: ActorKey) {
    let removed = self.inner.with(|s| {
      #[cfg(feature = "test-support")]
      if let Some(extras) = s.fsm_state_extra_slots.get(&key).cloned() {
        let mut latest: Option<(u64, FsmTimerSlot)> = None;
        for slot in iter::once(FsmTimerSlot::State).chain(extras) {
          if let Some(timer) = s.fsm_timers.get(&(key, slot.clone())) {
            if latest.as_ref().is_none_or(|(seq, _)| timer.seq > *seq) {
              latest = Some((timer.seq, slot));
            }
          }
        }
        return latest.and_then(|(_, slot)| s.remove_fsm_timer(key, &slot));
      }
      s.remove_fsm_timer(key, &FsmTimerSlot::State)
    });
    cancel_fsm_scheduled(removed);
  }

  /// Fires the earliest state timer when it is due by `latest`, a moment on the
  /// clock of `generation`. Nothing fires when the clock has been replaced
  /// since, because the deadlines have moved with it.
  pub(in super::super) fn fire_one_fsm_timer(&self, latest: Duration, generation: ClockGeneration) -> bool {
    let outcome = self.inner.with(|s| {
      if s.clock_generation != generation {
        return None;
      }
      let (&(deadline, seq), _) = s.fsm_timer_index.iter().next()?;
      if deadline > latest {
        return None;
      }
      let (key, slot) = s.fsm_timer_index.remove(&(deadline, seq))?;
      #[cfg(feature = "test-support")]
      if matches!(slot, FsmTimerSlot::StateExtra { .. }) {
        s.untrack_state_extra(key, &slot);
      }
      Some(s.fsm_timers.remove(&(key, slot)))
    });
    let Some(timer) = outcome else {
      return false;
    };
    if let Some(timer) = timer {
      deliver_fsm_timer(&timer.target, timer.target.clone(), timer.generation);
    }
    true
  }

  fn insert_fsm_timer_with_custom_scheduler(
    &self,
    key: ActorKey,
    slot: FsmTimerSlot,
    generation: u64,
    delay: Duration,
    scheduler: &Arc<dyn Scheduler>,
  ) -> Result<(), string::String> {
    let armed = self.inner.with(|s| {
      let entry = s.actors.get(&key)?;
      let target = entry.self_ref.clone();
      s.timer_seq += 1;
      let seq = s.timer_seq;
      let prev = s.fsm_timers.insert(
        (key, slot.clone()),
        FsmScheduledTimer { deadline: Duration::ZERO, seq, generation, target, cancellable: None },
      );
      #[cfg(feature = "test-support")]
      if matches!(slot, FsmTimerSlot::StateExtra { .. }) {
        s.track_state_extra(key, &slot);
      }
      Some((seq, s.self_shared.clone(), prev))
    });
    let Some((seq, shared, replaced)) = armed else {
      return Ok(());
    };
    cancel_fsm_scheduled(replaced);
    let task: Arc<dyn SchedulerTask> =
      Arc::from(Box::new(FsmSchedulerTask { shared, key, slot: slot.clone(), seq }) as Box<dyn SchedulerTask>);
    let executor = Arc::clone(&self.default_task_executor);
    match scheduler.schedule_once(delay, task, executor) {
      | Ok(cancellable) => {
        let stale = self.inner.with(|s| match s.fsm_timers.get_mut(&(key, slot.clone())) {
          | Some(timer) if timer.seq == seq => timer.cancellable.replace(cancellable),
          | _ => Some(cancellable),
        });
        if let Some(stale) = stale {
          stale.cancel();
        }
        Ok(())
      },
      | Err(error) => {
        let removed = self.inner.with(|s| {
          s.fsm_timers
            .get(&(key, slot.clone()))
            .is_some_and(|t| t.seq == seq)
            .then(|| s.remove_fsm_timer(key, &slot))?
        });
        cancel_fsm_scheduled(removed);
        Err(error.to_string())
      },
    }
  }

  fn fire_scheduled_fsm_timer(&self, key: ActorKey, slot: &FsmTimerSlot, seq: u64) {
    let fired = self.inner.with(|s| {
      let stands = s.fsm_timers.get(&(key, slot.clone())).is_some_and(|timer| timer.seq == seq);
      if stands {
        s.remove_fsm_timer(key, slot)
      } else {
        None
      }
    });
    if let Some(timer) = fired {
      deliver_fsm_timer(&timer.target, timer.target.clone(), timer.generation);
    }
  }
}

/// Sends the mark of a state timer to `target`. Its sender is the machine
/// itself, as `makeTransition` schedules it (`FSM.scala:901-904`).
fn deliver_fsm_timer(target: &ActorRef, sender: ActorRef, generation: u64) {
  target.send_message(Message::new(FsmTimerMark::StateTimeout { generation }), sender);
}

struct FsmSchedulerTask {
  shared: Weak<SharedTables>,
  key: ActorKey,
  slot: FsmTimerSlot,
  seq: u64,
}

impl SchedulerTask for FsmSchedulerTask {
  fn run(&self) {
    if let Some(shared) = self.shared.upgrade() {
      shared.fire_scheduled_fsm_timer(self.key, &self.slot, self.seq);
    }
  }
}
