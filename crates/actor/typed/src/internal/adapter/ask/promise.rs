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

//! The promise of an ask in a build without the kernel's own ask.

use alloc::{
  boxed::Box,
  format,
  sync::{Arc, Weak},
};
use core::{any::Any, convert::Infallible, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    actor_system::WeakActorSystem,
    scheduler::{Cancellable, InlineTaskExecutor, SchedulerTask},
    ActorContext as ClassicActorContext, FunctionRef,
  },
  routing::TimeoutException,
};
use spin::Mutex;

use crate::{actor_ref::ActorRef, internal::adapter::carried::CarriedMessage};

/// The erased reply of an ask, or why there is none.
type Outcome = Result<Box<dyn Any + Send>, TimeoutException>;

type Callback = Box<dyn FnOnce(Outcome) + Send>;

/// The promise of an ask whose reply reference is a function reference of the
/// asker and whose timeout is a task of the system's scheduler.
///
/// Mirrors `PromiseActorRef`: the first outcome wins, and the context that
/// brings it ends the reply reference, cancels the timeout and runs the
/// callback (`AskSupport.scala:615-630, 717-747`). The scheduler holds the
/// promise until then, so an ask that nobody waits for ends at its timeout.
pub(crate) struct AskPromise {
  system: WeakActorSystem,
  asker: ClassicActorRef,
  target: ActorRef<Infallible>,
  timeout: Duration,
  reply_to: FunctionRef,
  state: Mutex<AskState>,
}

impl AskPromise {
  /// Makes the promise of an ask that `asker`'s actor sends to `target`, starts
  /// its timeout, and returns the promise with its reply reference.
  ///
  /// A scheduler that takes no more tasks fails the ask and leaves no reply
  /// reference to make a question with, as `scheduleOnce` throws out of
  /// `PromiseActorRef.apply` before the question is made.
  pub(crate) fn start(
    asker: &mut ClassicActorContext<'_>,
    target: ActorRef<Infallible>,
    timeout: Duration,
  ) -> (Arc<Self>, Option<ClassicActorRef>) {
    let promise = Arc::new_cyclic(|promise| Self {
      system: asker.system(),
      asker: asker.self_ref(),
      target,
      timeout,
      reply_to: Self::reply_reference(asker, promise.clone()),
      state: Mutex::new(AskState::Waiting { question_type: "unknown", reservation: None, callback: None }),
    });
    // Pekko completes the promise on the scheduler's thread, through
    // `ExecutionContext.parasitic` (`AskSupport.scala:727-728`).
    let expiry = Arc::<Self>::clone(&promise);
    match asker.scheduler().schedule_once(timeout, expiry, Arc::new(InlineTaskExecutor::new())) {
      | Ok(reservation) => {
        let unused = promise.state.lock().keep_reservation(reservation);
        drop(unused);
        let reply_to = promise.reply_to.as_actor_ref();
        (promise, Some(reply_to))
      },
      | Err(error) => {
        let failure = format!("Ask could not be scheduled on [{:?}]: {error}", promise.target);
        promise.complete(Err(TimeoutException::new(failure))).ok();
        (promise, None)
      },
    }
  }

  /// The reference that completes `promise` with the first reply. A later one
  /// goes to dead letters, as `PromiseActorRef.!` sends what finds the promise
  /// completed (`AskSupport.scala:626-629`).
  fn reply_reference(asker: &mut ClassicActorContext<'_>, promise: Weak<Self>) -> FunctionRef {
    let dead_letters = asker.dead_letters();
    asker.add_function_ref(move |_, message| {
      let Some(reply) = message.downcast_ref::<CarriedMessage<Box<dyn Any + Send>>>().and_then(CarriedMessage::take)
      else {
        return;
      };
      let late = match promise.upgrade() {
        | Some(promise) => promise.complete(Ok(reply)).err(),
        | None => Some(Ok(reply)),
      };
      if let Some(Ok(reply)) = late {
        dead_letters.tell(CarriedMessage::new(reply).into_message(), dead_letters.clone());
      }
    })
  }

  /// Names the question in the failure of a timeout that comes from now on
  /// (`AskPattern.scala:181`).
  pub(crate) fn name_question(&self, name: &'static str) {
    if let AskState::Waiting { question_type, .. } = &mut *self.state.lock() {
      *question_type = name;
    }
  }

  /// Runs `callback` with the outcome on the context that completes the ask,
  /// or here when that has happened. A promise takes one callback.
  pub(crate) fn on_complete(&self, callback: impl FnOnce(Outcome) + Send + 'static) {
    let callback: Callback = Box::new(callback);
    let handed = self.state.lock().register(callback);
    if let Some((callback, outcome)) = handed {
      callback(outcome);
    }
  }

  /// Completes the ask with `outcome`, or hands `outcome` back when another
  /// one came first.
  fn complete(&self, outcome: Outcome) -> Result<(), Outcome> {
    let completed = self.state.lock().complete(outcome)?;
    self.system.remove_function_ref(&self.asker, &self.reply_to);
    if let Some(reservation) = completed.reservation {
      reservation.cancel();
    }
    if let Some((callback, outcome)) = completed.handed {
      callback(outcome);
    }
    Ok(())
  }
}

/// The timeout of the ask. As in Pekko, its failure is made before it tries to
/// complete the promise (`AskSupport.scala:728-741`).
impl SchedulerTask for AskPromise {
  fn run(&self) {
    let Some(question_type) = self.state.lock().question_type() else {
      return;
    };
    let failure = format!(
      "Ask timed out on [{:?}] after [{} ms]. Message of type [{question_type}]. A typical reason for \
       `AskTimeoutException` is that the recipient actor didn't send a reply.",
      self.target,
      self.timeout.as_millis()
    );
    self.complete(Err(TimeoutException::new(failure))).ok();
  }
}

enum AskState {
  Waiting {
    /// `unknown` until the question is made (`AskPattern.scala:160-161, 181`).
    question_type: &'static str,
    reservation: Option<Arc<dyn Cancellable>>,
    callback: Option<Callback>,
  },
  /// The ask is over. The outcome is here until the callback has it.
  Completed(Option<Outcome>),
}

/// The callback and what it runs with, once the lock on the state is released.
type Handed = (Callback, Outcome);

/// What the end of the wait leaves to do, once the lock on the state is
/// released.
struct Completion {
  reservation: Option<Arc<dyn Cancellable>>,
  handed: Option<Handed>,
}

impl AskState {
  fn question_type(&self) -> Option<&'static str> {
    match self {
      | Self::Waiting { question_type, .. } => Some(question_type),
      | Self::Completed(_) => None,
    }
  }

  /// Keeps what cancels the timeout, and returns what is of no use: the
  /// timeout can come on another thread before this.
  fn keep_reservation(&mut self, made: Arc<dyn Cancellable>) -> Option<Arc<dyn Cancellable>> {
    match self {
      | Self::Waiting { reservation, .. } => reservation.replace(made),
      | Self::Completed(_) => Some(made),
    }
  }

  fn register(&mut self, made: Callback) -> Option<Handed> {
    match self {
      | Self::Waiting { callback, .. } => {
        *callback = Some(made);
        None
      },
      | Self::Completed(outcome) => outcome.take().map(|outcome| (made, outcome)),
    }
  }

  fn complete(&mut self, outcome: Outcome) -> Result<Completion, Outcome> {
    let Self::Waiting { reservation, callback, .. } = self else {
      return Err(outcome);
    };
    let reservation = reservation.take();
    let (handed, kept) = match callback.take() {
      | Some(callback) => (Some((callback, outcome)), None),
      | None => (None, Some(outcome)),
    };
    *self = Self::Completed(kept);
    Ok(Completion { reservation, handed })
  }
}
