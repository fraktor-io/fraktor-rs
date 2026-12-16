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

//! FSM state and named timer scheduling, cancellation, and firing for
//! [`SharedTables`].

use alloc::{
  boxed::Box,
  string::{self, String, ToString},
  vec::Vec,
};
#[cfg(feature = "test-support")]
use core::iter;
use core::time::Duration;

use super::clock_generation::ClockGeneration;
use super::executor_value::{ActorKey, ExecutorState, SharedTables};
use super::ShardBoundary;
use crate::kernel::{
  actor::actor_ref::ActorRef,
  actor::scheduler::{
    fixed_rate_next_deadline, wheel_deadline_rounded, Cancellable, RepeatControl, Scheduler, SchedulerTask,
  },
  actor::{FsmTimerMark, FsmTimerMode, Identify, Kill, PoisonPill, StateTimeout},
  message::Message,
  sync::{Arc, Weak},
};
use fraktor_actor_port::Clock;

/// The slot of one FSM timer of one actor in the executor's FSM table.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum FsmTimerSlot {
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
  /// A named timer, keyed by the instance that armed it as well as
  /// by its name: a restarted instance's timers run apart from the
  /// old instance's timers of the same name, as Pekko's `timers`
  /// table is per instance.
  Named {
    /// The instance that armed the timer.
    instance_id: u64,
    /// The name the timer runs under.
    name: String,
  },
}

impl FsmTimerSlot {
  /// Returns the name of a named timer, and `None` for a state timer.
  fn timer_name(&self) -> Option<&str> {
    match self {
      | Self::State => None,
      #[cfg(feature = "test-support")]
      | Self::StateExtra { .. } => None,
      | Self::Named { name, .. } => Some(name),
    }
  }
}

/// The monotonic time source of an executor, read by a handler that
/// wants to record when it asked for a timer.
///
/// It holds only the cloned handles of the executor's clock and
/// boundary, so reading it takes no lock and needs no `std`. The read
/// order is the one the executor itself uses when it arms a timer:
/// the installed clock first, the boundary otherwise, and nothing when
/// neither exists.
#[derive(Clone)]
pub(crate) struct FsmClockSource {
  clock: Option<Arc<dyn Clock>>,
  boundary: Arc<dyn ShardBoundary>,
}

impl FsmClockSource {
  pub(crate) fn now_opt(&self) -> Option<Duration> {
    self.clock.as_ref().map(|clock| clock.monotonic()).or_else(|| self.boundary.monotonic_time())
  }
}

/// One FSM timer registration, before the executor assigns its
/// deadline and sequence.
pub(crate) struct FsmTimerRequest {
  pub(crate) mode: FsmTimerMode,
  pub(crate) message: Message,
  pub(crate) delay: Duration,
  /// When the handler asked for the timer, when it recorded it: the
  /// deadline counts from here instead of from the moment the request
  /// reaches the executor. A state timer arms at once and leaves it
  /// empty.
  pub(crate) started_at: Option<Duration>,
  pub(crate) instance_id: u64,
  pub(crate) generation: u64,
}

/// One FSM timer the executor holds for an actor.
pub(super) struct FsmScheduledTimer {
  pub(super) deadline: Duration,
  delay: Duration,
  expected_run_nanos: i128,
  pub(super) seq: u64,
  mode: FsmTimerMode,
  message: Message,
  instance_id: u64,
  pub(super) generation: u64,
  /// The actor this timer fires at, kept so that a timer left behind
  /// by a stopped actor can still be sent to it once, which the
  /// system's dead letters then report.
  target: ActorRef,
  /// Handle returned by an injected custom scheduler, if one scheduled this timer.
  cancellable: Option<Arc<dyn Cancellable>>,
}

impl FsmScheduledTimer {
  pub(super) fn take_cancellable(&mut self) -> Option<Arc<dyn Cancellable>> {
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
  pub(super) fn rebase_fsm_timers(
    &mut self,
    previous_now: Duration,
    installed_now: Duration,
    delta_nanos: i128,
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
            timer.expected_run_nanos = timer.expected_run_nanos.saturating_add(delta_nanos);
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

  pub(super) fn remove_fsm_timer(&mut self, key: ActorKey, slot: &FsmTimerSlot) -> Option<FsmScheduledTimer> {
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
  /// Returns the time source a handler reads to record when it asked
  /// for a timer.
  pub(crate) fn fsm_clock_source(&self) -> FsmClockSource {
    let (clock, _) = self.clock_sample();
    FsmClockSource { clock, boundary: self.boundary.clone() }
  }

  fn insert_fsm_timer(
    &self,
    key: ActorKey,
    slot: FsmTimerSlot,
    request: FsmTimerRequest,
  ) -> Result<(), string::String> {
    if let Some(scheduler) = &self.custom_scheduler {
      let old = self.inner.with(|s| s.remove_fsm_timer(key, &slot));
      cancel_fsm_scheduled(old);
      return self.insert_fsm_timer_with_custom_scheduler(key, slot, request, scheduler);
    }
    let FsmTimerRequest { mode, message, delay, started_at, instance_id, generation } = request;
    let old = self.inner.with(|s| s.remove_fsm_timer(key, &slot));
    cancel_fsm_scheduled(old);
    let Some(now) = self.now_opt() else {
      return Err(string::String::from(
        "FSM timer: a finite FSM timer needs a monotonic clock, but this system has none",
      ));
    };
    if delay == Duration::ZERO {
      let target = self.inner.with(|s| s.actors.get(&key).map(|entry| entry.self_ref.clone()));
      let Some(target) = target else {
        return Ok(());
      };
      if message.is::<PoisonPill>() || message.is::<Kill>() || message.is::<Identify>() {
        let sender = self.dead_letters();
        target.send_message(message, sender);
        return Ok(());
      }
      let mark = match slot.timer_name() {
        | None => FsmTimerMark::StateTimeout { instance_id, generation },
        | Some(name) => FsmTimerMark::Named { instance_id, name: String::from(name), generation },
      };
      let sender = match slot.timer_name() {
        | None => target.clone(),
        | Some(_) => self.dead_letters(),
      };
      target.send_message(Message::new(mark), sender);
      return Ok(());
    }
    let base_time = started_at.unwrap_or(now);
    let expected_run_nanos = (base_time.as_nanos() as i128).saturating_add(delay.as_nanos() as i128);
    let replaced = self.inner.with(|s| {
      let entry = s.actors.get(&key)?;
      let target = entry.self_ref.clone();
      let origin = self.scheduler.wheel_origin_nanos(base_time);
      let deadline = wheel_deadline_rounded(origin, base_time, delay, s.scheduler_tick_duration)?;
      s.timer_seq += 1;
      let seq = s.timer_seq;
      let prev = s.fsm_timers.insert(
        (key, slot.clone()),
        FsmScheduledTimer {
          deadline,
          delay,
          expected_run_nanos,
          seq,
          mode,
          message,
          instance_id,
          generation,
          target,
          cancellable: None,
        },
      );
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

  /// Registers a named FSM timer of `key`'s actor.
  pub(crate) fn schedule_fsm_named_timer(
    &self,
    key: ActorKey,
    name: &str,
    request: FsmTimerRequest,
  ) -> Result<(), string::String> {
    let slot = FsmTimerSlot::Named { instance_id: request.instance_id, name: name.to_string() };
    self.insert_fsm_timer(key, slot, request)
  }

  /// Registers the state timer of `key`'s actor.
  pub(crate) fn schedule_fsm_state_timer(
    &self,
    key: ActorKey,
    generation: u64,
    delay: Duration,
    instance_id: u64,
  ) -> Result<(), string::String> {
    let request = FsmTimerRequest {
      mode: FsmTimerMode::Single,
      message: Message::new(StateTimeout),
      delay,
      started_at: None,
      instance_id,
      generation,
    };
    self.insert_fsm_timer(key, FsmTimerSlot::State, request)
  }

  /// Registers one more state timer of `key`'s actor beside the one
  /// that already stands, for a synchronous `set_state`.
  #[cfg(feature = "test-support")]
  pub(crate) fn schedule_fsm_state_timer_additional(
    &self,
    key: ActorKey,
    generation: u64,
    delay: Duration,
    instance_id: u64,
  ) -> Result<(), string::String> {
    let request = FsmTimerRequest {
      mode: FsmTimerMode::Single,
      message: Message::new(StateTimeout),
      delay,
      started_at: None,
      instance_id,
      generation,
    };
    let id = self.inner.with(|s| {
      s.next_fsm_state_extra += 1;
      s.next_fsm_state_extra
    });
    self.insert_fsm_timer(key, FsmTimerSlot::StateExtra { id }, request)
  }

  /// Returns the names of the named FSM timers of `target`'s actor that the
  /// executor holds a deadline for, sorted, whichever instance armed them.
  #[cfg(feature = "test-support")]
  pub(crate) fn scheduled_fsm_timer_names(&self, target: &ActorRef) -> Vec<String> {
    let key = target.key();
    let mut names: Vec<String> = self.inner.with(|s| {
      s.fsm_timers
        .keys()
        .filter(|(owner, _)| *owner == key)
        .filter_map(|(_, slot)| slot.timer_name().map(String::from))
        .collect()
    });
    names.sort();
    names.dedup();
    names
  }

  /// Cancels a named FSM timer of `key`'s actor.
  pub(crate) fn cancel_fsm_named_timer(&self, key: ActorKey, name: &str, instance_id: u64) {
    let removed =
      self.inner.with(|s| s.remove_fsm_timer(key, &FsmTimerSlot::Named { instance_id, name: name.to_string() }));
    cancel_fsm_scheduled(removed);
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

  /// Fires the earliest FSM timer when its deadline has come by `now`, read
  /// from the clock of `generation`. Nothing fires when the clock has been
  /// replaced since, because the deadlines have moved with it.
  pub(super) fn fire_one_fsm_timer(&self, now: Duration, generation: ClockGeneration) -> bool {
    let outcome = self.inner.with(|s| {
      if s.clock_generation != generation {
        return None;
      }
      let (&(deadline, seq), _) = s.fsm_timer_index.iter().next()?;
      if deadline > now {
        return None;
      }
      let (key, slot) = s.fsm_timer_index.remove(&(deadline, seq))?;
      #[cfg(feature = "test-support")]
      if matches!(slot, FsmTimerSlot::StateExtra { .. }) {
        s.untrack_state_extra(key, &slot);
      }
      let Some(timer) = s.fsm_timers.remove(&(key, slot.clone())) else {
        return Some(None);
      };
      let alive = s.actors.contains_key(&key);
      if alive {
        let origin = self.scheduler.wheel_origin_nanos(now);
        let tick_duration = s.scheduler_tick_duration;
        let next_schedule = match timer.mode {
          | FsmTimerMode::Single => None,
          | FsmTimerMode::FixedDelay => {
            wheel_deadline_rounded(origin, now, timer.delay, tick_duration).map(|d| (d, timer.expected_run_nanos))
          },
          | FsmTimerMode::FixedRate => {
            fixed_rate_next_deadline(origin, now, timer.delay, timer.expected_run_nanos, tick_duration)
          },
        };
        if let Some((next, next_expected_run_nanos)) = next_schedule {
          s.timer_seq += 1;
          let new_seq = s.timer_seq;
          s.timer_floor.lower(next);
          s.fsm_timer_index.insert((next, new_seq), (key, slot.clone()));
          s.fsm_timers.insert(
            (key, slot.clone()),
            FsmScheduledTimer {
              deadline: next,
              delay: timer.delay,
              expected_run_nanos: next_expected_run_nanos,
              seq: new_seq,
              mode: timer.mode,
              message: timer.message.clone(),
              instance_id: timer.instance_id,
              generation: timer.generation,
              target: timer.target.clone(),
              cancellable: None,
            },
          );
          #[cfg(feature = "test-support")]
          if matches!(slot, FsmTimerSlot::StateExtra { .. }) {
            s.track_state_extra(key, &slot);
          }
        }
      }
      Some(Some((slot, timer)))
    });
    let Some(entry) = outcome else {
      return false;
    };
    let Some((slot, timer)) = entry else {
      return true;
    };
    self.deliver_fsm_timer(&slot, timer.target, timer.message, timer.instance_id, timer.generation);
    true
  }

  fn deliver_fsm_timer(
    &self,
    slot: &FsmTimerSlot,
    target: ActorRef,
    message: Message,
    instance_id: u64,
    generation: u64,
  ) {
    let mark = match slot.timer_name() {
      | None => FsmTimerMark::StateTimeout { instance_id, generation },
      | Some(name) => FsmTimerMark::Named { instance_id, name: String::from(name), generation },
    };
    if message.is::<PoisonPill>() || message.is::<Kill>() || message.is::<Identify>() {
      let sender = self.dead_letters();
      target.send_message(message, sender);
      return;
    }
    let sender = match slot.timer_name() {
      | None => target.clone(),
      | Some(_) => self.dead_letters(),
    };
    target.send_message(Message::new(mark), sender);
  }

  fn insert_fsm_timer_with_custom_scheduler(
    &self,
    key: ActorKey,
    slot: FsmTimerSlot,
    request: FsmTimerRequest,
    scheduler: &Arc<dyn Scheduler>,
  ) -> Result<(), string::String> {
    let FsmTimerRequest { mode, message, delay, started_at, instance_id, generation } = request;
    let effective_mode = if delay == Duration::ZERO { FsmTimerMode::Single } else { mode };
    let initial_delay = match (started_at, self.now_opt()) {
      | (Some(started), Some(now)) => delay.saturating_sub(now.saturating_sub(started)),
      | _ => delay,
    };
    let armed = self.inner.with(|s| {
      let entry = s.actors.get(&key)?;
      let target = entry.self_ref.clone();
      s.timer_seq += 1;
      let seq = s.timer_seq;
      let prev = s.fsm_timers.insert(
        (key, slot.clone()),
        FsmScheduledTimer {
          deadline: Duration::ZERO,
          delay,
          expected_run_nanos: 0,
          seq,
          mode: effective_mode,
          message,
          instance_id,
          generation,
          target,
          cancellable: None,
        },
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
    let scheduled = match effective_mode {
      | FsmTimerMode::Single => scheduler.schedule_once(initial_delay, task, executor),
      | FsmTimerMode::FixedDelay => scheduler.schedule_with_fixed_delay(initial_delay, delay, task, executor),
      | FsmTimerMode::FixedRate => scheduler.schedule_at_fixed_rate(initial_delay, delay, task, executor),
    };
    match scheduled {
      | Ok(cancellable) => {
        let stale = self.inner.with(|s| {
          if let Some(timer) = s.fsm_timers.get_mut(&(key, slot.clone())) {
            if timer.seq == seq {
              return timer.cancellable.replace(cancellable);
            }
          }
          Some(cancellable)
        });
        if let Some(stale) = stale {
          stale.cancel();
        }
        Ok(())
      },
      | Err(error) => {
        let removed = self.inner.with(|s| {
          if s.fsm_timers.get(&(key, slot.clone())).is_some_and(|timer| timer.seq == seq) {
            s.remove_fsm_timer(key, &slot)
          } else {
            None
          }
        });
        cancel_fsm_scheduled(removed);
        Err(error.to_string())
      },
    }
  }

  fn fire_scheduled_fsm_timer(&self, key: ActorKey, slot: &FsmTimerSlot, seq: u64) -> RepeatControl {
    let outcome = self.inner.with(|s| {
      let matches = s.fsm_timers.get(&(key, slot.clone())).is_some_and(|timer| timer.seq == seq);
      if !matches {
        return None;
      }
      let alive = s.actors.contains_key(&key);
      let repeating =
        s.fsm_timers.get(&(key, slot.clone())).is_some_and(|timer| !matches!(timer.mode, FsmTimerMode::Single));
      if alive && repeating {
        let timer = s.fsm_timers.get(&(key, slot.clone()))?;
        Some((
          timer.target.clone(),
          timer.message.clone(),
          timer.instance_id,
          timer.generation,
          None,
          RepeatControl::Continue,
        ))
      } else {
        let removed = s.remove_fsm_timer(key, slot)?;
        Some((
          removed.target.clone(),
          removed.message.clone(),
          removed.instance_id,
          removed.generation,
          Some(removed),
          RepeatControl::Stop,
        ))
      }
    });
    let Some((target, message, instance_id, generation, removed, control)) = outcome else {
      return RepeatControl::Stop;
    };
    drop(removed);
    self.deliver_fsm_timer(slot, target, message, instance_id, generation);
    control
  }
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

  fn run_repeating(&self) -> RepeatControl {
    match self.shared.upgrade() {
      | Some(shared) => shared.fire_scheduled_fsm_timer(self.key, &self.slot, self.seq),
      | None => RepeatControl::Stop,
    }
  }
}
