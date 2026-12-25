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

use core::mem;
use portable_atomic::{AtomicBool, Ordering};

use fraktor_actor_kernel_domain::executor::FatalDeliveryState;

use crate::kernel::executor::{end_stage::EndStage, settle_attention::SettleAttention};
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;

/// One of the three built-in guardians.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in super::super) enum Guardian {
  /// The user guardian, `/user`.
  User,
  /// The system guardian, `/system`.
  System,
  /// The root guardian, `/`.
  Root,
}

/// The phase of the system guardian: it registers hooks while active, waits for
/// them while terminating, and has nothing left to do once stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in super::super) enum SystemGuardianPhase {
  /// The user guardian still runs; termination hooks may register.
  Active,
  /// The user guardian has ended and the registered hooks are being waited on.
  Terminating,
  /// Every hook has finished; the system branch and the root branch may stop.
  Stopped,
}

/// How far the ordinary end has gone: the stage it is at, whether that
/// stage has begun, and the order the branches stop in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in super::super) struct EndProgress {
  /// The stage the end is at.
  pub(in super::super) stage: EndStage,
  /// Whether the stage has begun.
  pub(in super::super) entered: bool,
  /// The order the branches stop in.
  pub(in super::super) order: TerminationOrder,
}

/// The order in which the branches below `/user`, `/system` and the root
/// guardian are stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in super::super) enum TerminationOrder {
  /// Ordinary termination and a failure or stop of `/user`: `/user`, then
  /// `/system`, then the root.
  UserFirst,
  /// A failure or stop of `/system` or the root: `/system`, then `/user`,
  /// then the root.
  SystemFirst,
}

/// How far the system has gone towards its end: the guardians that are
/// stopping, told or down, the phase of the system guardian, a reserved or
/// running end, a fatal delivery, and the completion that waits for the
/// permit to be given back.
///
/// It lives in the executor's state table and changes only under its lock.
pub(in super::super) struct SystemLifecycle {
  user_guardian_stopping: bool,
  system_guardian_stopping: bool,
  user_guardian_told: bool,
  system_guardian_told: bool,
  root_guardian_told: bool,
  user_guardian_down: bool,
  system_guardian_down: bool,
  root_guardian_down: bool,
  system_guardian_phase: SystemGuardianPhase,
  // The end of `/user`, while `/system` has yet to take that message.
  user_end: Option<Message>,
  // Whether the one-time snapshot of hand-driven boundary envelopes waiting
  // for `/user` has been started (#2611).
  user_boundary_drained: bool,
  // Whether the one-time boundary snapshot has been moved and marked in the
  // manual queue (#2611).
  user_boundary_snapshot_ready: bool,
  termination_order: TerminationOrder,
  termination_reserved: bool,
  end_requested: bool,
  terminating_system: bool,
  // Whether that drive has unwound, so that nobody goes on with it.
  drive_unwound: bool,
  // The context that drives the end while `terminating_system` is set, when
  // the host can name it.
  drive_context: Option<usize>,
  // Whether another context gave up a settle while the end was driven.
  drive_owed: bool,
  // Whether the end may be able to move on from where its last drive left it.
  drive_due: bool,
  // The context that drives the termination callbacks, when the host can
  // name it.
  callbacks_context: Option<usize>,
  // Whether another context gave up a settle while the termination
  // callbacks were driven.
  callbacks_owed: bool,
  fatal_delivery: FatalDeliveryState,
  pending_termination_completion: bool,
  end: Option<EndProgress>,
  finish_ready: bool,
  // Whether the last handle of the system is dropped.
  abandoned: bool,
  // Set before the system first asks its boundary to close, so the
  // boundary's `close` is tried once and an unwind out of it is not fatal.
  boundary_close_attempted: bool,
  scheduler_stopped: bool,
  // Announces outside the executor's lock what a settle can act on.
  attention: Arc<SettleAttention>,
  // Mirror flags read on lock-free hot paths in `SharedTables`.
  user_down_flag: Arc<AtomicBool>,
  user_refuses_flag: Arc<AtomicBool>,
  guardian_stopping_flag: Arc<AtomicBool>,
}

impl SystemLifecycle {
  /// A running system: no guardian is going down and no end has begun. Each
  /// change a settle acts on is announced on `attention`.
  pub(in super::super) fn new(
    attention: Arc<SettleAttention>,
    user_down_flag: Arc<AtomicBool>,
    user_refuses_flag: Arc<AtomicBool>,
    guardian_stopping_flag: Arc<AtomicBool>,
  ) -> Self {
    Self {
      user_guardian_stopping: false,
      system_guardian_stopping: false,
      user_guardian_told: false,
      system_guardian_told: false,
      root_guardian_told: false,
      user_guardian_down: false,
      system_guardian_down: false,
      root_guardian_down: false,
      system_guardian_phase: SystemGuardianPhase::Active,
      user_end: None,
      user_boundary_drained: false,
      user_boundary_snapshot_ready: false,
      termination_order: TerminationOrder::UserFirst,
      termination_reserved: false,
      end_requested: false,
      terminating_system: false,
      drive_unwound: false,
      drive_context: None,
      drive_owed: false,
      drive_due: false,
      callbacks_context: None,
      callbacks_owed: false,
      fatal_delivery: FatalDeliveryState::Idle,
      pending_termination_completion: false,
      end: None,
      finish_ready: false,
      abandoned: false,
      boundary_close_attempted: false,
      scheduler_stopped: false,
      attention,
      user_down_flag,
      user_refuses_flag,
      guardian_stopping_flag,
    }
  }

  /// Returns whether `guardian` has told its watchers that it ended.
  pub(in super::super) const fn is_told(&self, guardian: Guardian) -> bool {
    match guardian {
      | Guardian::User => self.user_guardian_told,
      | Guardian::System => self.system_guardian_told,
      | Guardian::Root => self.root_guardian_told,
    }
  }

  /// Records that `guardian` tells its watchers, and returns whether it had
  /// told them already.
  pub(in super::super) const fn mark_told(&mut self, guardian: Guardian) -> bool {
    let told = match guardian {
      | Guardian::User => &mut self.user_guardian_told,
      | Guardian::System => &mut self.system_guardian_told,
      | Guardian::Root => &mut self.root_guardian_told,
    };
    mem::replace(told, true)
  }

  /// Returns whether `guardian` is down: it takes no more children or
  /// watches.
  pub(in super::super) const fn is_down(&self, guardian: Guardian) -> bool {
    match guardian {
      | Guardian::User => self.user_guardian_down,
      | Guardian::System => self.system_guardian_down,
      | Guardian::Root => self.root_guardian_down,
    }
  }

  /// Records that `guardian` is down.
  pub(in super::super) fn mark_down(&mut self, guardian: Guardian) {
    match guardian {
      | Guardian::User => {
        self.user_guardian_down = true;
        self.user_down_flag.store(true, Ordering::Release);
        self.user_refuses_flag.store(true, Ordering::Release);
      },
      | Guardian::System => self.system_guardian_down = true,
      | Guardian::Root => self.root_guardian_down = true,
    }
  }

  /// Returns whether `guardian` takes no new child any more: it is down, or
  /// has been asked to stop (Pekko's `isTerminating`). The system guardian goes
  /// down when it is asked to stop.
  pub(in super::super) const fn refuses_children(&self, guardian: Guardian) -> bool {
    self.is_down(guardian) || (matches!(guardian, Guardian::User) && self.user_guardian_stopping)
  }

  /// Returns whether the user guardian has been asked to stop.
  pub(in super::super) const fn is_user_guardian_stopping(&self) -> bool {
    self.user_guardian_stopping
  }

  /// Records that the user guardian is asked to stop, and returns whether
  /// this is the first time.
  pub(in super::super) fn begin_stopping_user_guardian(&mut self) -> bool {
    let first = !mem::replace(&mut self.user_guardian_stopping, true);
    self.user_refuses_flag.store(true, Ordering::Release);
    self.guardian_stopping_flag.store(true, Ordering::Release);
    first
  }

  /// Returns whether the system guardian has been asked to stop.
  pub(in super::super) const fn is_system_guardian_stopping(&self) -> bool {
    self.system_guardian_stopping
  }

  /// Records that the system guardian is asked to stop, which also takes it
  /// down, and returns whether this is the first time.
  pub(in super::super) fn begin_stopping_system_guardian(&mut self) -> bool {
    if self.system_guardian_stopping {
      return false;
    }
    self.system_guardian_stopping = true;
    self.system_guardian_down = true;
    self.guardian_stopping_flag.store(true, Ordering::Release);
    true
  }

  /// Returns the phase of the system guardian.
  pub(in super::super) const fn system_guardian_phase(&self) -> SystemGuardianPhase {
    self.system_guardian_phase
  }

  /// Moves the system guardian to `phase`.
  pub(in super::super) const fn set_system_guardian_phase(&mut self, phase: SystemGuardianPhase) {
    self.system_guardian_phase = phase;
  }

  /// Keeps `end`, the message that brings the system guardian the end of
  /// `/user`, or nothing once the guardian has taken it. Returns what it kept
  /// before, for the caller to drop outside the lock.
  pub(in super::super) const fn keep_user_end(&mut self, end: Option<Message>) -> Option<Message> {
    mem::replace(&mut self.user_end, end)
  }

  /// Records that `/user`'s end has started taking its one-time boundary
  /// snapshot, returning `true` only on the first call (#2611).
  pub(in super::super) const fn start_user_boundary_drain(&mut self) -> bool {
    if self.user_boundary_drained {
      return false;
    }
    self.user_boundary_drained = true;
    true
  }

  /// Records that `/user`'s one-time boundary snapshot has been moved into the
  /// manual queue and marked for delivery (#2611).
  pub(in super::super) const fn finish_user_boundary_snapshot(&mut self) {
    self.user_boundary_snapshot_ready = true;
  }

  /// Returns whether `/user`'s one-time boundary snapshot has been moved and
  /// marked in the manual queue (#2611).
  pub(in super::super) const fn is_user_boundary_snapshot_ready(&self) -> bool {
    self.user_boundary_snapshot_ready
  }

  /// Returns whether the end of `/user` is on its way to the system guardian.
  /// A full boundary drops the message, and then nobody else holds it.
  pub(in super::super) fn is_user_end_queued(&self) -> bool {
    self.user_end.as_ref().is_some_and(Message::is_shared)
  }

  /// Returns the order in which the branches stop.
  pub(in super::super) const fn termination_order(&self) -> TerminationOrder {
    self.termination_order
  }

  /// Stops the system branch first, as a failure or stop of `/system` or
  /// the root does.
  pub(in super::super) const fn order_system_first(&mut self) {
    self.termination_order = TerminationOrder::SystemFirst;
  }

  /// Returns whether an end of the system is reserved for the end of the
  /// outermost run.
  pub(in super::super) const fn is_reserved(&self) -> bool {
    self.termination_reserved
  }

  /// Reserves the end of the system for the end of the outermost run.
  pub(in super::super) fn reserve(&mut self) {
    self.attention.raise_end();
    self.termination_reserved = true;
    self.drive_due |= self.end.is_none();
  }

  /// Records an explicit request to end the system, which the next drive
  /// starts without waiting for the work queued before it.
  pub(in super::super) fn request_end(&mut self) {
    self.attention.raise_end();
    self.end_requested = true;
    self.drive_due |= self.end.is_none();
  }

  /// Returns whether an explicit request to end the system waits to start.
  pub(in super::super) const fn is_end_requested(&self) -> bool {
    self.end_requested
  }

  /// Drops a reserved end.
  pub(in super::super) const fn clear_reservation(&mut self) {
    self.termination_reserved = false;
    self.end_requested = false;
  }

  /// Returns whether the ordinary end is being driven right now.
  pub(in super::super) const fn is_terminating(&self) -> bool {
    self.terminating_system
  }

  /// Returns whether a drive of the ordinary end is under way that has not
  /// unwound. After one that has, the next call closes the system, or nobody
  /// ever would (#2612).
  pub(in super::super) const fn is_end_driven(&self) -> bool {
    self.terminating_system && !self.drive_unwound
  }

  /// Records that the drive of the ordinary end has unwound.
  pub(in super::super) const fn leave_unwound_drive(&mut self) {
    self.drive_unwound = true;
  }

  /// Returns whether `context` itself drives the ordinary end right now, so
  /// that it cannot wait for the drive. A context is the driver's as in
  /// [`owe_drive`](Self::owe_drive).
  pub(in super::super) fn is_driven_by(&self, context: Option<usize>) -> bool {
    self.terminating_system && self.drive_context == context
  }

  /// Records that a run of `context` has ended, or the termination callbacks it
  /// ran. Either may let the end move on from where its last drive left it. What
  /// the driver does while it drives, it sees by itself.
  ///
  /// A caller that waits for the end waits for both, and reads this afterwards
  /// to tell an end it can drive on from one that waits for an answer from
  /// outside.
  pub(in super::super) fn mark_due(&mut self, context: Option<usize>) {
    self.drive_due |= !self.is_driven_by(context);
  }

  /// Returns whether the end may be able to move on since its last drive
  /// began.
  pub(in super::super) const fn is_due(&self) -> bool {
    self.drive_due
  }

  /// Records that `context` drives the ordinary end. What happens from here on
  /// may make another drive due.
  pub(in super::super) fn begin_terminating(&mut self, context: Option<usize>) {
    self.attention.raise_end();
    self.terminating_system = true;
    self.drive_unwound = false;
    self.drive_context = context;
    self.drive_owed = false;
    self.drive_due = false;
  }

  /// Records that the ordinary end is no longer being driven.
  pub(in super::super) const fn end_terminating(&mut self) {
    self.terminating_system = false;
    self.drive_owed = false;
  }

  /// Records that `context` gave up a settle because the end is being
  /// driven. A settle of the driving context itself, made from a call nested
  /// in its drive, is left to that drive: owing it would make the drive go
  /// round for as long as the stage waits. A context is the driver's when
  /// both name the same one, or neither is named: two contexts that can be
  /// live at once never share a value, and a host that names none has one
  /// context alone driving the system (`ShardBoundary::reentry_context_id`;
  /// a `std` host names every thread).
  pub(in super::super) fn owe_drive(&mut self, context: Option<usize>) {
    if self.terminating_system && context != self.drive_context {
      self.drive_owed = true;
    }
  }

  /// Lets go of the drive of the ordinary end, and returns whether another
  /// context gave up a settle while it was driven, so that the driver
  /// settles once more (#2317). `unsettled` tells that the drive stopped
  /// where another one may find more to do.
  pub(in super::super) const fn finish_drive(&mut self, unsettled: bool) -> bool {
    let owed = self.drive_owed;
    self.end_terminating();
    self.drive_due |= unsettled;
    owed
  }

  /// Returns whether `context` drives the termination callbacks, while they
  /// are driven.
  pub(in super::super) fn callbacks_are_driven_by(&self, context: Option<usize>) -> bool {
    self.callbacks_context == context
  }

  /// Records that `context` drives the termination callbacks.
  pub(in super::super) fn begin_callbacks(&mut self, context: Option<usize>) {
    self.attention.set_callbacks(true);
    self.callbacks_context = context;
    self.callbacks_owed = false;
  }

  /// Records that `context` gave up a settle because the termination
  /// callbacks are being driven (#2336). A settle of the driving context
  /// itself, made from a call nested in a callback, is left to the drive
  /// outside the callback, as a callback never moves the end on (#707). A
  /// context is the driver's as in [`owe_drive`](Self::owe_drive).
  pub(in super::super) fn owe_callbacks(&mut self, context: Option<usize>) {
    if context != self.callbacks_context {
      self.callbacks_owed = true;
    }
  }

  /// Lets go of the drive of the termination callbacks, and returns whether
  /// the context that drove them must settle once more because a settle was
  /// given up meanwhile (#2336). While the end is driven the debt goes to
  /// that drive, also when the callbacks ran nested in it, since a settle of
  /// the driving context itself is left to the drive and would be lost.
  pub(in super::super) fn finish_callbacks(&mut self) -> bool {
    self.attention.set_callbacks(false);
    self.mark_due(self.callbacks_context);
    let owed = self.callbacks_owed;
    self.callbacks_owed = false;
    if owed && self.terminating_system {
      self.drive_owed = true;
      return false;
    }
    owed
  }

  /// Records a delivery panic that has not reached an executor caller yet.
  /// Only the first one counts.
  pub(in super::super) fn mark_delivery_escaped(&mut self) {
    let (next, _) = self.fatal_delivery.record_escape();
    self.fatal_delivery = next;
  }

  /// Takes an escaped delivery to handle it, and returns where it stood
  /// before.
  pub(in super::super) fn claim_escaped_delivery(&mut self) -> FatalDeliveryState {
    let previous = self.fatal_delivery;
    let (next, _) = previous.begin_handling();
    self.fatal_delivery = next;
    previous
  }

  /// Asks for the fatal shutdown once the delivery being handled has applied
  /// the system's policy.
  pub(in super::super) fn request_fatal_shutdown(&mut self) {
    self.attention.raise_end();
    let (next, _) = self.fatal_delivery.request_shutdown();
    self.fatal_delivery = next;
  }

  /// Returns whether the fatal shutdown waits to be driven.
  pub(in super::super) const fn is_fatal_shutdown_requested(&self) -> bool {
    self.fatal_delivery.is_shutdown_requested()
  }

  /// Takes the requested fatal shutdown to drive it, and returns whether one
  /// was requested.
  pub(in super::super) fn take_fatal_shutdown_request(&mut self) -> bool {
    let (next, taken) = self.fatal_delivery.begin_shutdown();
    self.fatal_delivery = next;
    taken
  }

  /// Returns whether a fatal delivery is still unwinding, being handled, or
  /// driving its fatal shutdown (#2612).
  pub(in super::super) const fn has_active_fatal_delivery(&self) -> bool {
    !matches!(self.fatal_delivery, FatalDeliveryState::Idle)
  }

  /// Forgets the fatal delivery.
  pub(in super::super) const fn reset_fatal_delivery(&mut self) {
    self.fatal_delivery = FatalDeliveryState::Idle;
  }

  /// Leaves the completion of the end to the outermost call, which publishes
  /// it after it has given the permit back.
  pub(in super::super) const fn defer_completion(&mut self) {
    self.pending_termination_completion = true;
  }

  /// Returns whether a completion is left to the outermost call.
  pub(in super::super) const fn has_deferred_completion(&self) -> bool {
    self.pending_termination_completion
  }

  /// Takes a completion left to the outermost call, and returns whether one
  /// was left.
  pub(in super::super) const fn take_deferred_completion(&mut self) -> bool {
    mem::replace(&mut self.pending_termination_completion, false)
  }

  /// Records the first attempt to close the boundary, and returns whether
  /// this is it.
  pub(in super::super) const fn claim_boundary_close(&mut self) -> bool {
    !mem::replace(&mut self.boundary_close_attempted, true)
  }

  /// Returns whether the system has tried to close its boundary.
  pub(in super::super) const fn boundary_close_attempted(&self) -> bool {
    self.boundary_close_attempted
  }

  /// Records that the scheduler stops, and returns whether this call is the
  /// one that stops it.
  pub(in super::super) const fn claim_scheduler_stop(&mut self) -> bool {
    !mem::replace(&mut self.scheduler_stopped, true)
  }

  /// Returns how far the ordinary end has gone, or `None` before it starts.
  pub(in super::super) const fn end(&self) -> Option<EndProgress> {
    self.end
  }

  /// Starts the ordinary end at `stage`.
  pub(in super::super) fn start_end(&mut self, stage: EndStage, order: TerminationOrder) {
    self.attention.raise_end();
    self.end = Some(EndProgress { stage, entered: false, order });
  }

  /// Records that the current stage has begun.
  pub(in super::super) const fn enter_stage(&mut self) {
    if let Some(end) = &mut self.end {
      end.entered = true;
    }
  }

  /// Moves the end to `stage`, which has not begun yet.
  pub(in super::super) const fn move_to(&mut self, stage: EndStage) {
    if let Some(end) = &mut self.end {
      end.stage = stage;
      end.entered = false;
    }
  }

  /// Records that the last handle of the system is dropped.
  pub(in super::super) const fn abandon(&mut self) {
    self.abandoned = true;
  }

  /// Returns whether the last handle of the system is dropped.
  pub(in super::super) const fn is_abandoned(&self) -> bool {
    self.abandoned
  }

  /// Records that every stage is done and the system may close.
  pub(in super::super) fn ready_to_finish(&mut self) {
    self.attention.raise_end();
    self.finish_ready = true;
  }

  /// Returns whether every stage is done and the system is ready to close.
  pub(in super::super) const fn is_finish_ready(&self) -> bool {
    self.finish_ready
  }

  /// Takes the readiness to close, and returns whether the system was ready.
  pub(in super::super) const fn take_finish_ready(&mut self) -> bool {
    mem::replace(&mut self.finish_ready, false)
  }
}
