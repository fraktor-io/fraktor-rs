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

//! A promise with an address that completes it.
//!
//! Mirrors `org.apache.pekko.pattern.PromiseRef` and `FutureRef` (`PromiseRef.scala`).

mod future_ref;
mod promise;
mod promise_future;
mod promise_ref_error;
mod promise_sink;

use core::error::Error;

use crate::kernel::actor::actor_path::RootActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::execution_host::ignore_unwind;
use crate::kernel::executor::{guardian::TempActorRegistration, ShardBoundary};
use crate::kernel::message::Message;
use crate::kernel::pattern::ask_protocol::dispatch_on_target;
use crate::kernel::pattern::temporary_reply::TemporaryReply;
use crate::kernel::routing::AskTimeoutError;
use crate::kernel::sync::Arc;
use crate::kernel::timing::timeout::Timeout;

pub use future_ref::FutureRef;
pub use promise::Promise;
pub use promise_future::PromiseFuture;
pub use promise_ref_error::PromiseRefError;
use promise_sink::PromiseSink;

#[cfg(test)]
#[path = "promise_ref_test.rs"]
mod tests;

/// What a promise is completed with, a value or the cause of a failure, as `Try` of Scala.
type Completion<T> = Result<T, Arc<dyn Error + Send + Sync>>;

/// A [`Promise`] and the address of an actor that completes it in the end.
///
/// Mirrors `PromiseRef[T]` (`PromiseRef.scala:43-65`).
pub struct PromiseRef<T> {
  actor_ref: ActorRef,
  promise: Promise<T>,
}

impl PromiseRef<Message> {
  /// Makes a promise and a temporary address, which completes it with the first message it
  /// gets.
  ///
  /// Mirrors `PromiseRef(system, timeout)` (`PromiseRef.scala:87-90, 164-173`). A
  /// [`Status`](crate::kernel::actor::Status) completes the promise with its value or fails
  /// it with its cause. The promise fails with an [`AskTimeoutError`] after `timeout`, and
  /// with an [`ActorKilledError`](crate::kernel::actor::error::ActorKilledError) when the
  /// address is stopped.
  ///
  /// The address stops as soon as the promise is completed, also when its owner does that.
  /// A later message is a dead letter.
  ///
  /// # Errors
  ///
  /// Returns [`PromiseRefError::NonPositiveTimeout`] when `timeout` is zero, and
  /// [`PromiseRefError::Unscheduled`] when the scheduler of `system` does not take the
  /// timeout. Both are exceptions of the call in Pekko.
  ///
  /// # Panics
  ///
  /// Panics when `system` has lost its tables, which it keeps as long as it exists.
  pub fn new(system: &ActorSystem, timeout: Timeout) -> Result<Self, PromiseRefError> {
    if timeout.duration().is_zero() {
      return Err(PromiseRefError::NonPositiveTimeout(timeout));
    }
    let dead_letters = system.dead_letters();
    let tables = dead_letters.system_tables().expect("the dead letters of a system know its tables");
    let promise = Promise::new();
    let reply = Arc::new(TemporaryReply::new(PromiseSink::new(promise.completer())));
    let root = RootActorPath::new(tables.root_address());
    let (actor_ref, boundary) = TemporaryReply::address(&reply, "deadLetters", root, Some(dead_letters.clone()));
    let timed_out = AskTimeoutError::timed_out(&"unknown", timeout.duration(), "unknown", Some(&dead_letters));
    let cause = move |_: &PromiseSink| Some(timed_out.clone());
    let timer = TemporaryReply::expire_after(&reply, &actor_ref, &*tables.scheduler(), timeout.duration(), cause)
      .map_err(PromiseRefError::Unscheduled)?;
    let name =
      TempActorRegistration::register(&tables.temp_container_tree(), actor_ref.path().name().into(), &actor_ref);

    // `result.future.onComplete` of `AskSupport.scala:742-745`. It holds the address weakly,
    // because the address holds the promise.
    let (reply, system) = (Arc::downgrade(&reply), Arc::downgrade(&tables));
    promise.on_complete(move |completion| {
      let timed_out = completion.as_ref().as_ref().is_err_and(|cause| cause.is::<AskTimeoutError>());
      if let Some(boundary) = boundary.upgrade() {
        boundary.close();
      }
      let watchers = reply.upgrade().map(|reply| reply.take_watchers()).unwrap_or_default();
      for (watchee, watcher) in watchers {
        let Some(watchee) = watchee.upgrade() else { continue };
        let target = watcher.clone();
        let notice = move || watchee.notify_temporary_reply_termination(&watcher);
        if timed_out {
          dispatch_on_target(&target, Some(&system), true, notice);
        } else {
          ignore_unwind(notice);
        }
      }
      name.release();
      timer.cancel();
    });
    Ok(Self::wrap(actor_ref, promise))
  }
}

impl<T> PromiseRef<T> {
  /// Puts an address and a promise together, which the actor there completes by itself.
  ///
  /// Mirrors `PromiseRef.wrap`, which is `private[pekko]` as well (`PromiseRef.scala:71-73`).
  pub(crate) fn wrap(actor_ref: ActorRef, promise: Promise<T>) -> Self {
    Self { actor_ref, promise }
  }

  /// Returns the address, `ref` of Pekko.
  pub fn actor_ref(&self) -> &ActorRef {
    &self.actor_ref
  }

  /// Returns the promise.
  pub fn promise(&self) -> &Promise<T> {
    &self.promise
  }

  /// Returns the future of the promise.
  pub fn future(&self) -> PromiseFuture<T> {
    self.promise.future()
  }

  /// Returns the address and the future without the promise.
  pub fn to_future_ref(&self) -> FutureRef<T> {
    FutureRef::wrap(self.actor_ref.clone(), self.future())
  }
}

impl<T> Clone for PromiseRef<T> {
  fn clone(&self) -> Self {
    Self::wrap(self.actor_ref.clone(), self.promise.clone())
  }
}
