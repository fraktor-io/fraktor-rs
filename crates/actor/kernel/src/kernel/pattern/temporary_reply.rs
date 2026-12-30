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

mod reply_outcome;
mod reply_sink;

use alloc::boxed::Box;
use alloc::format;
use alloc::vec::Vec;
use core::time::Duration;

use fraktor_actor_port::sync::LockFactory;
use portable_atomic::Ordering;

use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_ref::{next_actor_id, ActorRef, SystemRoute, WeakActorRef};
use crate::kernel::actor::scheduler::{
  Cancellable, FnSchedulerTask, InlineTaskExecutor, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use crate::kernel::actor::Terminated;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::executor::FunctionBoundary;
use crate::kernel::message::Message;
use crate::kernel::routing::AskTimeoutError;
use crate::kernel::sync::{Arc, LockCell, SharedU64, SpinLockFactory, Weak};

pub(crate) use reply_outcome::ReplyOutcome;
pub(crate) use reply_sink::ReplySink;

#[cfg(test)]
#[path = "temporary_reply_test.rs"]
mod tests;

/// The counter that names each temporary reply address apart from the next.
static NEXT_REPLIER: SharedU64 = SharedU64::new(0);

/// The pairs of the watched address and its watcher. The address is held
/// weakly: the address's own route owns this state, so a strong one would keep
/// both alive.
pub(crate) type ReplyWatchers = Vec<(WeakActorRef, ActorRef)>;

/// The state of a temporary reply address, as Pekko's `PromiseActorRef`.
///
/// It ends once. Every way to end it, a reply, the deadline, or a stop, goes
/// through [`TemporaryReply::finish`], which decides the outcome, tells the
/// watchers once and hands the outcome to the sink, as `PromiseActorRef.stop`
/// does from the promise's `onComplete` (`pattern/AskSupport.scala` L654-678,
/// L742-745).
pub(crate) struct TemporaryReply<S: ReplySink> {
  /// The watchers while the address is alive, and none once it has ended.
  watchers: LockCell<Option<ReplyWatchers>>,
  sink: S,
}

impl<S: ReplySink> TemporaryReply<S> {
  pub(crate) fn new(sink: S) -> Self {
    Self { watchers: LockCell::new(SpinLockFactory.new_lock(), "TemporaryReply::watchers", Some(Vec::new())), sink }
  }

  /// Where the address hands its outcome.
  pub(crate) fn sink(&self) -> &S {
    &self.sink
  }

  /// Ends the address with `outcome`, unless it has ended already. Returns
  /// whether this call ended it.
  pub(crate) fn finish(&self, outcome: ReplyOutcome) -> bool {
    self.try_finish(outcome).is_ok()
  }

  /// Ends the address with `outcome`, or hands `outcome` back when the
  /// address has ended already, as Pekko's `PromiseActorRef.!` sees
  /// `alreadyCompleted` when the promise's `tryComplete` fails
  /// (`pattern/AskSupport.scala` L626-629).
  pub(crate) fn try_finish(&self, outcome: ReplyOutcome) -> Result<(), ReplyOutcome> {
    self.sink.try_deliver(outcome, &mut || self.watchers.with(Option::take))
  }

  /// Sends a termination notice to each watcher in `watchers`, guarding each
  /// call with `guard`.
  pub(crate) fn notify_watchers(watchers: ReplyWatchers, mut guard: impl FnMut(&mut dyn FnMut())) {
    for (watchee, watcher) in watchers {
      if let Some(watchee) = watchee.upgrade() {
        guard(&mut || watchee.notify_temporary_reply_termination(&watcher));
      }
    }
  }

  /// Ends the address as stopped, as `PromiseActorRef.stop`.
  pub(crate) fn stop(&self) -> bool {
    self.finish(ReplyOutcome::Stopped)
  }

  /// Takes the watchers of an address that has ended. A later one is answered at once.
  pub(crate) fn take_watchers(&self) -> ReplyWatchers {
    self.watchers.with(Option::take).unwrap_or_default()
  }

  /// Handles `Watch`, `Unwatch` and `DeathWatchNotification` sent to
  /// `recipient`, the address itself, whose state is `reply` while it is still
  /// held. A `Watch` that reaches an address that has ended is answered at once
  /// (L635-641), and a `DeathWatchNotification` reaches the address as
  /// `Terminated` whatever its state (L634).
  pub(crate) fn route_system_message(reply: Option<&Self>, message: SystemMessage, recipient: ActorRef) {
    match message {
      | SystemMessage::Watch { watchee, watcher } if watchee == recipient && watcher != recipient => {
        if !reply.is_some_and(|reply| reply.add_watcher(&watchee, &watcher)) {
          let mut notice = || watchee.notify_temporary_reply_termination(&watcher);
          match reply {
            | Some(reply) => reply.sink.guard(&mut notice),
            | None => notice(),
          }
        }
      },
      | SystemMessage::Unwatch { watchee, watcher } if watchee == recipient && watcher != recipient => {
        if let Some(reply) = reply {
          reply.remove_watcher(&watcher);
        }
      },
      | SystemMessage::DeathWatchNotification { actor, existence_confirmed, address_terminated } => {
        // `PromiseActorRef.sendSystemMessage` sends `Terminated` with `noSender`
        // (`AskSupport.scala:617, 634`).
        let no_sender = recipient.no_sender();
        recipient
          .send_message(Message::new(Terminated::new(actor, existence_confirmed, address_terminated)), no_sender);
      },
      | _ => {},
    }
  }

  fn add_watcher(&self, watchee: &ActorRef, watcher: &ActorRef) -> bool {
    self.watchers.with(|alive| {
      let Some(watchers) = alive else {
        return false;
      };
      if !watchers.iter().any(|(_, registered)| registered == watcher) {
        watchers.push((watchee.downgrade(), watcher.clone()));
      }
      true
    })
  }

  fn remove_watcher(&self, watcher: &ActorRef) {
    let removed = self.watchers.with(|alive| {
      let watchers = alive.as_mut()?;
      let index = watchers.iter().position(|(_, registered)| registered == watcher)?;
      Some(watchers.remove(index))
    });
    drop(removed);
  }
}

impl<S: ReplySink + 'static> TemporaryReply<S> {
  /// Makes the address of `reply`, `/temp/{prefix}$n` under `root`, and its function, which
  /// the end of the address closes. A message that comes later goes to `dead_letters`.
  pub(crate) fn address(
    reply: &Arc<Self>,
    prefix: &str,
    root: RootActorPath,
    dead_letters: Option<ActorRef>,
  ) -> (ActorRef, Weak<FunctionBoundary>) {
    let handler = {
      let reply = Arc::clone(reply);
      let dead_letters = dead_letters.clone();
      move |sender: &ActorRef, message: Message| {
        if let Err(ReplyOutcome::Reply(message)) = reply.try_finish(ReplyOutcome::Reply(message)) {
          if let Some(dead_letters) = &dead_letters {
            dead_letters.send_message(message, sender.clone());
          }
        }
      }
    };
    let function = Arc::new(match dead_letters {
      | Some(dead_letters) => {
        FunctionBoundary::new_naming_recipient(FunctionBoundary::sender_handler(handler), dead_letters)
      },
      | None => FunctionBoundary::new(handler),
    });
    let route_reply = Arc::clone(reply);
    let system_route: SystemRoute = Arc::new(move |message, recipient| match message {
      | SystemMessage::Terminate => {
        route_reply.stop();
      },
      | message => Self::route_system_message(Some(&*route_reply), message, recipient),
    });
    let name = format!("{prefix}${}", NEXT_REPLIER.fetch_add(1, Ordering::Relaxed));
    let path = ActorPath::from_root(root).with_child("temp").with_child(&name);
    let closes = Arc::downgrade(&function);
    (ActorRef::for_temporary_reply(next_actor_id(), path, function, system_route), closes)
  }

  /// Has `scheduler` end `reply` with the failure `cause` gives after `timeout`, unless it
  /// gives none (`AskSupport.scala:727-741`). The task keeps `address` alive until then.
  pub(crate) fn expire_after(
    reply: &Arc<Self>,
    address: &ActorRef,
    scheduler: &dyn Scheduler,
    timeout: Duration,
    cause: impl Fn(&S) -> Option<AskTimeoutError> + Send + Sync + 'static,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    let (reply, address) = (Arc::clone(reply), address.clone());
    let task: Arc<dyn SchedulerTask> = Arc::from(Box::new(FnSchedulerTask::new(move || {
      let _keep = &address;
      if let Some(cause) = cause(reply.sink()) {
        drop(reply.try_finish(ReplyOutcome::TimedOut(cause)));
      }
    })) as Box<dyn SchedulerTask>);
    let executor: Arc<dyn TaskExecutor> = Arc::from(Box::new(InlineTaskExecutor::new()) as Box<dyn TaskExecutor>);
    scheduler.schedule_once(timeout, task, executor)
  }
}
