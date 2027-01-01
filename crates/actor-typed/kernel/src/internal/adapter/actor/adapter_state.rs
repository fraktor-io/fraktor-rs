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

//! What a typed actor keeps across its messages for its context.

use alloc::boxed::Box;
use core::cell::OnceCell;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    supervision::{ActorKind, Directive, FailureCause, SupervisionContext, SupervisorStrategy},
    ActorContext as ClassicActorContext,
  },
  drop_one_by_one::DropOneByOne,
};
use fraktor_actor_port::execution_host;
use fraktor_actor_typed_domain::supervision::ChildFailureDecision;

use crate::internal::{
  adapter::{actor::ActorAdapterColdState, logger::KernelActorLogger},
  supervision::TypedActorFailedError,
  timer::actor::ActorTimersHandle,
};

#[cfg(test)]
#[path = "adapter_state_test.rs"]
mod tests;

/// Lazy handle to the per-incarnation cold state of one typed actor.
///
/// Mirrors Pekko's lazy `_ctx: ActorContextAdapter[T]` (`ActorAdapter.scala:71-77`):
/// `OnceCell<Box<ActorAdapterColdState<T>>>` occupies a single pointer (8 bytes)
/// and performs zero heap allocations until the behavior actually touches context
/// state (timers, message adapters, logger, system view, `self_ref`, receive
/// timeout, stash failure recovery, or effector scopes).
///
/// Per-incarnation child failure records for `ChildFailed` signals are recorded
/// lazily on the supervising kernel cell by the stateless supervision decider
/// (`ActorAdapter.scala:83,272-277`), avoiding any eager per-actor lock or
/// closure allocation.
pub(crate) struct ActorAdapterState<T: 'static> {
  cold: OnceCell<Box<ActorAdapterColdState<T>>>,
}

impl<T: 'static> ActorAdapterState<T> {
  /// The state of an incarnation that has registered nothing yet.
  pub(crate) const fn new() -> Self {
    Self { cold: OnceCell::new() }
  }

  /// Borrows the cold state if it has been allocated.
  #[inline]
  pub(crate) fn cold(&self) -> Option<&ActorAdapterColdState<T>> {
    self.cold.get().map(Box::as_ref)
  }

  /// Mutably borrows the cold state if it has been allocated.
  #[inline]
  pub(crate) fn cold_mut(&mut self) -> Option<&mut ActorAdapterColdState<T>> {
    self.cold.get_mut().map(Box::as_mut)
  }

  /// Returns the cold state, allocating it on first use.
  #[inline]
  pub(crate) fn ensure_cold(&self) -> &ActorAdapterColdState<T> {
    self.cold.get_or_init(|| Box::new(ActorAdapterColdState::new())).as_ref()
  }

  /// Returns the logger of the actor, which it makes the first time it is asked for.
  pub(crate) fn logger(&self, classic: &ClassicActorContext<'_>) -> &KernelActorLogger {
    self.ensure_cold().logger.get_or_init(|| Box::new(KernelActorLogger::from_classic(classic)))
  }

  /// Mutably returns the cold state, allocating it on first use.
  #[inline]
  pub(crate) fn ensure_cold_mut(&mut self) -> &mut ActorAdapterColdState<T> {
    if self.cold.get_mut().is_none() {
      self.cold = OnceCell::from(Box::new(ActorAdapterColdState::new()));
    }
    self.cold.get_mut().expect("cold state was initialized").as_mut()
  }

  /// Returns the strategy the actor supervises its children with, with zero
  /// heap allocations.
  ///
  /// Mirrors `ActorAdapter.supervisorStrategy` (`ActorAdapter.scala:236-270`):
  /// the failure of a watched child (queried directly from the kernel's
  /// `ActorCell.isWatching`) is returned to be recorded on the supervising
  /// cell for its `ChildFailed` signal, a typed child (queried from the child's
  /// [`ActorKind`]) is stopped since it has already applied its own
  /// supervision, and a classic child is decided by `classicSupervisorDecider`
  /// (`:55-58`), which stops it when the classic `defaultDecider` does, as
  /// after a failure to start, and restarts it after any other failure
  /// ([`ChildFailureDecision`]). The kernel logs the failure at `Error`, as
  /// the original logs it before it decides, except a `TypedActorFailedError`,
  /// which the child's typed supervision has already logged
  /// (`ActorAdapter.scala:240-243`).
  pub(crate) const fn supervisor_strategy() -> SupervisorStrategy {
    SupervisorStrategy::stopping_strategy_with_fn(decide_child_failure, should_log_child_failure)
  }
}

impl<T: 'static> Drop for ActorAdapterState<T> {
  fn drop(&mut self) {
    if let Some(cold) = self.cold.get_mut() {
      if let Some(timers) = cold.timers.take() {
        // The failure of a start may unwind here, and nobody is left to hear of a task that panics.
        if let Err(refused) = execution_host().catch(&mut || timers.cancel_every_timer()) {
          drop(DropOneByOne(Some(refused)));
        }
      }
    }
  }
}

fn should_log_child_failure(cause: &FailureCause) -> bool {
  ChildFailureDecision::should_parent_log(is_typed_actor_failed(cause))
}

fn decide_child_failure(
  ctx: SupervisionContext,
  child: &ClassicActorRef,
  cause: &FailureCause,
) -> (Directive, Option<FailureCause>) {
  let recorded =
    if ctx.is_watching() { Some(unwrap_typed_actor_failed(cause).unwrap_or_else(|| cause.clone())) } else { None };
  let default_decider_stops = SupervisorStrategy::default_decider(child, cause) == Directive::Stop;
  let typed_child = ctx.child_kind() == ActorKind::Typed;
  let directive = match ChildFailureDecision::decide(is_typed_actor_failed(cause), typed_child, default_decider_stops) {
    | ChildFailureDecision::Stop => Directive::Stop,
    | ChildFailureDecision::Restart => Directive::Restart,
  };
  (directive, recorded)
}

/// Returns whether `cause` is a failure the child's typed supervision has
/// already handled, directly or inside the wrapper of a failure to start.
fn is_typed_actor_failed(cause: &FailureCause) -> bool {
  cause.is::<TypedActorFailedError>() || cause.cause().is_some_and(FailureCause::is::<TypedActorFailedError>)
}

/// Returns the cause a `TypedActorFailedError` carries.
fn unwrap_typed_actor_failed(cause: &FailureCause) -> Option<FailureCause> {
  cause.with_ref::<TypedActorFailedError, _>(|wrapped| FailureCause::from(wrapped.cause().clone())).ok().flatten()
}
