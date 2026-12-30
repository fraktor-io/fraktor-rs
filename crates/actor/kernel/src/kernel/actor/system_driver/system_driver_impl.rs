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

//! Weak-reference driver for an actor system on a cooperative host.

use core::fmt;
use core::task::{Context, Poll};

use super::{DriveEnd, DriveStep, DriverAttachError};
use crate::kernel::actor::actor_system::termination::{finish_handed_over_termination, TerminationFuture};
use crate::kernel::actor::actor_system::WeakActorSystem;
use crate::kernel::actor::ClassicActorSystemProvider;
use crate::kernel::execution_host;
use crate::kernel::executor::Executor;

/// Drives an actor system cooperatively without owning it.
///
/// The driver holds only a [`WeakActorSystem`] and the system's
/// [`TerminationFuture`]. Each [`step`](Self::step) upgrades the weak
/// reference, runs at most one turn, and releases the reference before
/// returning. Between turns the driver keeps nothing alive, so there is no
/// reference cycle with the system.
///
/// A system accepts at most one driver at a time. While attached, manual drive
/// calls (`run_one`, `run_until_idle`) are refused, and blocking waits and
/// `terminate_and_run` leave the work to the driver. When the owner drops its
/// `ActorSystem` while a driver is attached, the system transfers its
/// self-keep-alive reference under `Executor::inner` so the driver can finish
/// termination. Dropping the driver detaches and settles any stored reference
/// outside the lock.
pub struct SystemDriver {
  weak: WeakActorSystem,
  when_terminated: TerminationFuture,
}

impl SystemDriver {
  /// Attaches a cooperative driver to `system` without taking ownership.
  ///
  /// Accepts either a classic `ActorSystem` or a typed `ActorSystem<T>`
  /// through [`ClassicActorSystemProvider`].
  ///
  /// # Errors
  ///
  /// Returns [`DriverAttachError`] when another driver is already attached,
  /// when the system runs on its own threads, or while a caller runs the work
  /// of the system: in a manual drive call, in a step of a blocking wait, or in
  /// `terminate_and_run`.
  pub fn attach(system: &(impl ClassicActorSystemProvider + ?Sized)) -> Result<Self, DriverAttachError> {
    let classic = system.classic_system();
    classic.attach_driver()?;
    Ok(Self { weak: classic.downgrade(), when_terminated: classic.when_terminated() })
  }

  /// Runs at most one cooperative turn of the actor system and releases its
  /// temporary strong reference before returning.
  ///
  /// Returns [`DriveStep::Ready`] when the turn ran work or stopped at the
  /// scheduler's catch-up tick budget, [`DriveStep::Idle`] with the next
  /// timer deadline when no work is ready, or [`DriveStep::Finished`] once
  /// the system has terminated or been forcibly released.
  pub fn step(&mut self) -> DriveStep {
    if let Some(outcome) = self.when_terminated.result() {
      return DriveStep::Finished(DriveEnd::Terminated(outcome));
    }
    let Some(executor) = self.weak.upgrade_optional() else {
      return DriveStep::Finished(match self.when_terminated.result() {
        | Some(outcome) => DriveEnd::Terminated(outcome),
        | None => DriveEnd::Released,
      });
    };
    if executor.is_released_without_completion() {
      return DriveStep::Finished(DriveEnd::Released);
    }
    let progressed = WeakActorSystem::take_turn(&executor);
    let catching_up = executor.scheduler_is_catching_up();
    if let Some(outcome) = self.when_terminated.result() {
      return DriveStep::Finished(DriveEnd::Terminated(outcome));
    }
    if executor.is_released_without_completion() {
      return DriveStep::Finished(DriveEnd::Released);
    }
    if progressed || catching_up {
      return DriveStep::Ready;
    }
    DriveStep::Idle(executor.next_async_wait())
  }

  /// Polls whether the driven system has finished, registering `context`'s
  /// waker in replaceable, unregisterable driver slots for both normal
  /// termination and forced release while the system is still alive.
  pub fn poll_end(&mut self, context: &mut Context<'_>) -> Poll<DriveEnd> {
    if let Some(outcome) = self.when_terminated.register_driver_waker(context.waker()) {
      return Poll::Ready(DriveEnd::Terminated(outcome));
    }
    let Some(executor) = self.weak.upgrade_optional() else {
      self.when_terminated.clear_driver_waker();
      return Poll::Ready(match self.when_terminated.result() {
        | Some(outcome) => DriveEnd::Terminated(outcome),
        | None => DriveEnd::Released,
      });
    };
    if executor.register_driver_end_waker(context.waker()) {
      self.when_terminated.clear_driver_waker();
      return Poll::Ready(DriveEnd::Released);
    }
    if let Some(outcome) = self.when_terminated.result() {
      return Poll::Ready(DriveEnd::Terminated(outcome));
    }
    Poll::Pending
  }

  /// Returns a handle to the driven system's termination future.
  #[must_use]
  pub fn when_terminated(&self) -> TerminationFuture {
    self.when_terminated.clone()
  }
}

impl Drop for SystemDriver {
  fn drop(&mut self) {
    self.when_terminated.clear_driver_waker();
    let Some(executor) = self.weak.upgrade_optional() else {
      return;
    };
    let Some((kept_executor, extensions)) = executor.detach_driver() else {
      return;
    };
    drop(executor);
    execution_host::settle_unwind(
      || finish_handed_over_termination(&kept_executor, extensions, &self.weak),
      || {
        kept_executor.abandon();
        Executor::lend(&kept_executor, |_| ());
        kept_executor.clear_self_keep_alive();
        kept_executor.release_waiting_work();
      },
    );
  }
}

impl fmt::Debug for SystemDriver {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter
      .debug_struct("SystemDriver")
      .field("alive", &self.weak.upgrade_optional().is_some())
      .field("terminated", &self.when_terminated.is_completed())
      .finish()
  }
}
