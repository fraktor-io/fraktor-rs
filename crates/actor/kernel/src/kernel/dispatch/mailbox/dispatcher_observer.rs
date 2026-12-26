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

//! The interceptor of a mailbox's dispatcher, with the actor it reports.

use fraktor_actor_kernel_domain::dispatch::ObserverLifecycle;
use portable_atomic::{AtomicU8, Ordering};

use crate::kernel::actor::actor_ref::{ActorRef, WeakActorRef};
use crate::kernel::dispatch::MessageDispatcherInterceptor;
use crate::kernel::execution_host;
use crate::kernel::sync::Weak;

/// The interceptor of the dispatcher a mailbox is attached to, and the actor
/// whose mailbox it is, once the actor has a handle (#1750). Unbound, as for a
/// dispatcher without an interceptor, every report does nothing.
///
/// The mailbox holds both the actor and the interceptor weakly: the actor's
/// handle holds the mailbox, and the dispatcher's `LazyDispatcherExecutor`
/// owns the strong interceptor reference so an interceptor that keeps
/// `ActorRef` keys cannot form an `Arc` cycle with the mailbox.
#[derive(Default)]
pub(crate) struct DispatcherObserver {
  bound: spin::Once<(Weak<dyn MessageDispatcherInterceptor>, WeakActorRef)>,
  lifecycle: AtomicU8,
}

impl DispatcherObserver {
  /// Attaches `interceptor` and `actor` to the observer so concurrent
  /// `dispatch` notifications are never lost once the actor reference becomes
  /// discoverable, without running the `register` callback yet (#1750).
  pub(crate) fn attach(&self, interceptor: Option<Weak<dyn MessageDispatcherInterceptor>>, actor: &ActorRef) {
    let Some(interceptor) = interceptor else {
      return;
    };
    self.bound.call_once(|| (interceptor, actor.downgrade()));
  }

  /// Reports `MessageDispatcher.register` once, outside every lock. Any
  /// concurrent `close`/`drop` while `register` is in flight defers
  /// `unregister` until `register` returns, preserving `register -> unregister`
  /// ordering (`ObserverLifecycle`).
  pub(crate) fn notify_registered(&self) {
    if self.bound.get().is_none() {
      return;
    }
    let started = self.lifecycle.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |raw| {
      ObserverLifecycle::from_u8(raw).begin_register().map(ObserverLifecycle::to_u8)
    });
    if started.is_err() {
      return;
    }
    execution_host::settle_unwind(
      || self.report(|interceptor, actor| interceptor.register(actor)),
      || {
        drop(execution_host::catch_unwind(|| self.finish_register()));
      },
    );
    self.finish_register();
  }

  fn finish_register(&self) {
    if let Ok(prev) = self.lifecycle.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |raw| {
      Some(ObserverLifecycle::from_u8(raw).finish_register().0.to_u8())
    }) {
      if ObserverLifecycle::from_u8(prev).finish_register().1 {
        self.report(|interceptor, actor| interceptor.unregister(actor));
      }
    }
  }

  /// Runs `report` with the interceptor and the actor, or its bare identity
  /// once no handle to it is left.
  fn report(&self, report: impl FnOnce(&dyn MessageDispatcherInterceptor, &ActorRef)) {
    if let Some((interceptor, actor)) = self.bound.get() {
      if let Some(interceptor) = interceptor.upgrade() {
        let actor = actor.upgrade().unwrap_or_else(|| actor.unreachable());
        report(interceptor.as_ref(), &actor);
      }
    }
  }

  pub(crate) fn unregister(&self) {
    if let Ok(prev) = self.lifecycle.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |raw| {
      Some(ObserverLifecycle::from_u8(raw).request_unregister().0.to_u8())
    }) {
      if ObserverLifecycle::from_u8(prev).request_unregister().1 {
        self.report(|interceptor, actor| interceptor.unregister(actor));
      }
    }
  }

  /// Returns whether an interceptor gets the reports. This is settled before
  /// anybody can send to the actor.
  pub(crate) fn is_bound(&self) -> bool {
    self.bound.get().is_some()
  }

  pub(crate) fn dispatch(&self, receiver: &ActorRef) {
    if let Some((interceptor, _)) = self.bound.get() {
      if let Some(interceptor) = interceptor.upgrade() {
        interceptor.dispatch(receiver);
      }
    }
  }

  pub(crate) fn suspend(&self) {
    self.report(|interceptor, actor| interceptor.suspend(actor));
  }

  pub(crate) fn resume(&self) {
    self.report(|interceptor, actor| interceptor.resume(actor));
  }
}

impl Drop for DispatcherObserver {
  fn drop(&mut self) {
    self.unregister();
  }
}
