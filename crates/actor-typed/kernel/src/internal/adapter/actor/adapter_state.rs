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

use alloc::{boxed::Box, sync::Arc, vec::Vec};
use core::{
  any::{Any, TypeId},
  cell::OnceCell,
  mem,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    supervision::{ActorKind, Directive, FailureCause, SupervisionContext, SupervisorStrategy},
  },
  message::Message,
};
use spin::Mutex;

use crate::{
  actor_ref::ActorRef,
  behavior::Behavior,
  context::{EffectorScope, ErasedMessageAdapter},
  internal::{
    adapter::{logger::KernelActorLogger, KernelActorSystemView},
    supervision::{ChildFailureDecision, TypedActorFailedError},
    timer::{
      actor::{ActorTimers, ActorTimersHandle},
      ErasedTimerPayload,
    },
  },
};

/// The type of a message, and what turns one into the payload that its message
/// adapter takes.
pub(crate) type MessageAdapterExtractor = (TypeId, fn(Message) -> Result<Box<dyn Any + Send>, Message>);

/// What the typed context of one actor incarnation keeps between its inputs:
/// the logger, the system view, the registered message adapters, their shared
/// reference, the timers, the behavior a failed unstash leaves behind, and the
/// child failure records.
///
/// Mirrors the state Pekko's `ActorContextImpl` keeps for an actor:
/// `messageAdapters`, `_messageAdapterRef` and the lazily made `timer`
/// (`ActorContextImpl.scala:109-126`), and the per-incarnation `failures` map
/// that `ActorAdapter` records for watched children (`ActorAdapter.scala:83,272-277`).
///
/// Pekko's actor makes its `ActorContextAdapter` when it is first asked for and
/// keeps it (`ActorAdapter.scala:71-77`). The kernel lends a new classic context
/// for each input, which a kept value cannot borrow. So what Pekko's adapter
/// keeps is here, and an `ActorContextAdapter` only joins it to that loan.
pub(crate) struct ActorAdapterState<T: 'static> {
  pub(crate) message_adapters: Vec<(TypeId, ErasedMessageAdapter<Box<dyn Any + Send>>)>,
  pub(crate) message_adapter_extractors: Vec<MessageAdapterExtractor>,
  pub(crate) message_adapter_ref: Option<ActorRef<Box<dyn Any + Send>>>,
  pub(crate) timers: Option<Arc<ActorTimers<ErasedTimerPayload>>>,
  /// The message the behavior set last with `set_receive_timeout`, kept
  /// until it cancels the timeout, as `ActorContextAdapter.receiveTimeoutMsg`.
  pub(crate) receive_timeout_message: Option<ErasedTimerPayload>,
  pub(crate) child_failures: Arc<Mutex<Vec<(ClassicActorRef, FailureCause)>>>,
  pub(crate) nested_on_failure: Vec<(usize, Box<dyn Any + Send>)>,
  pub(crate) effector_scope: EffectorScope,
  /// The behavior a failed unstash leaves behind, until the actor moves on.
  pub(crate) on_failure: Option<Behavior<T>>,
  /// Made the first time the behavior asks for it.
  pub(crate) logger: OnceCell<KernelActorLogger>,
  /// Made the first time the behavior asks for it, so not before the system is
  /// ready (`ActorAdapter.scala:71-72`).
  pub(crate) system: OnceCell<KernelActorSystemView>,
  /// The typed reference to the actor itself, made the first time it is asked
  /// for. It goes with this state when the incarnation ends.
  pub(crate) self_ref: OnceCell<ActorRef<T>>,
  /// The same for a behavior inside an interceptor, whose view of the context
  /// restores the message type.
  pub(crate) erased_self_ref: OnceCell<ActorRef<Box<dyn Any + Send>>>,
}

impl<T: 'static> ActorAdapterState<T> {
  /// The state of an incarnation that has registered nothing yet.
  pub(crate) fn new() -> Self {
    Self {
      message_adapters: Vec::new(),
      message_adapter_extractors: Vec::new(),
      message_adapter_ref: None,
      timers: None,
      receive_timeout_message: None,
      child_failures: Arc::new(Mutex::new(Vec::new())),
      nested_on_failure: Vec::new(),
      effector_scope: EffectorScope::default(),
      on_failure: None,
      logger: OnceCell::new(),
      system: OnceCell::new(),
      self_ref: OnceCell::new(),
      erased_self_ref: OnceCell::new(),
    }
  }

  /// Returns the strategy the actor supervises its children with.
  ///
  /// Mirrors `ActorAdapter.supervisorStrategy` (`ActorAdapter.scala:236-270`):
  /// the failure of a watched child (queried directly from the kernel's
  /// `ActorCell.isWatching`) is kept for its `ChildFailed` signal, a typed
  /// child (queried from the child's [`ActorKind`]) is stopped since it has
  /// already applied its own supervision, and a classic child is decided by
  /// `classicSupervisorDecider` (`:55-58`), which stops it when the classic
  /// `defaultDecider` does, as after a failure to start, and restarts it after
  /// any other failure ([`ChildFailureDecision`]). The kernel logs the failure at `Error`,
  /// as the original logs it before it decides, except a `TypedActorFailedError`,
  /// which the child's typed supervision has already logged
  /// (`ActorAdapter.scala:240-243`).
  pub(crate) fn supervisor_strategy(&self) -> SupervisorStrategy {
    let failures = Arc::clone(&self.child_failures);
    let strategy = SupervisorStrategy::stopping_strategy().with_log_filter(|cause| !is_typed_actor_failed(cause));
    strategy.with_context_decider(move |ctx: SupervisionContext, child: &ClassicActorRef, cause: &FailureCause| {
      if ctx.is_watching() {
        let recorded_cause = unwrap_typed_actor_failed(cause).unwrap_or_else(|| cause.clone());
        let replaced = {
          let mut guard = failures.lock();
          if let Some(existing) = guard.iter_mut().find(|(c, _)| c == child) {
            Some(mem::replace(&mut existing.1, recorded_cause))
          } else {
            guard.push((child.clone(), recorded_cause));
            None
          }
        };
        drop(replaced);
      }
      let default_decider_stops = SupervisorStrategy::default_decider(child, cause) == Directive::Stop;
      let typed_child = ctx.child_kind() == ActorKind::Typed;
      match ChildFailureDecision::decide(is_typed_actor_failed(cause), typed_child, default_decider_stops) {
        | ChildFailureDecision::Stop => Directive::Stop,
        | ChildFailureDecision::Restart => Directive::Restart,
      }
    })
  }
}

impl<T: 'static> Drop for ActorAdapterState<T> {
  fn drop(&mut self) {
    if let Some(timers) = self.timers.take() {
      timers.cancel_every_timer();
    }
  }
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
