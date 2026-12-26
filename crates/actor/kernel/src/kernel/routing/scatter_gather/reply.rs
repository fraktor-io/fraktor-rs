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

use alloc::{boxed::Box, format, string::String};
use core::time::Duration;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::{next_actor_id, ActorRef, SystemRoute};
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::dead_letter::SuppressedDeadLetter;
use crate::kernel::actor::error::ActorKilledException;
use crate::kernel::actor::error::IllegalStateException;
use crate::kernel::actor::Status;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::executor::{ScatterGatherTimeoutKey, ShardBoundary, SharedTables};
use crate::kernel::message::{Envelope, Message};
use crate::kernel::pattern::{
  temporary_reply::ReplyOutcome, temporary_reply::ReplySink, temporary_reply::ReplyWatchers,
  temporary_reply::TemporaryReply,
};
use crate::kernel::routing::{scatter_gather::ScatterGatherRequest, AskTimeoutException};
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory, Weak};
use fraktor_actor_port::sync::LockFactory;

/// Hands a routee's outcome to the shared request of the scatter-gather, and
/// lets go of the request once it has.
struct GatherSink {
  request: LockCell<Option<Arc<ScatterGatherRequest>>>,
  /// The dead letters of the request's system, whose failure catcher guards
  /// the notices.
  dead_letters: ActorRef,
}

impl ReplySink for GatherSink {
  fn deliver(&self, outcome: ReplyOutcome, watchers: ReplyWatchers) {
    let message = match outcome {
      | ReplyOutcome::Reply(message) => message,
      | ReplyOutcome::TimedOut(cause) => Message::new(Status::failure(cause)),
      | ReplyOutcome::Stopped => Message::new(Status::failure(ActorKilledException::new("Stopped"))),
    };
    let request = self.request.with(Option::take);
    let mut watchers = Some(watchers);
    let mut notify = || {
      if let Some(watchers) = watchers.take() {
        TemporaryReply::<Self>::notify_watchers(watchers, |notice| self.guard(notice));
      }
    };
    match request {
      | Some(request) => request.complete_with(message, &mut notify),
      | None => notify(),
    }
  }

  fn guard(&self, notice: &mut dyn FnMut()) {
    let system = self.dead_letters.dead_letters_owner().and_then(Weak::upgrade);
    match system.as_ref().and_then(|system| system.failure_catcher()) {
      | Some(catcher) => drop(catcher.run(notice)),
      | None => notice(),
    }
  }
}

/// The state of a routee's reply address. The address owns it, as a
/// `PromiseActorRef` owns its promise, so it stays pending after the routee's
/// system terminates; the deadline holds it too while it is armed. The
/// addresses held by the watch registrations only refer back to it weakly.
type PendingReply = TemporaryReply<GatherSink>;

/// A routee's temporary reply address. Its ask completes independently of
/// other routees' asks, even when the shared request already has a winner.
pub(crate) struct ScatterGatherReply {
  pending: Arc<PendingReply>,
  system: Weak<SharedTables>,
  timeout_key: ScatterGatherTimeoutKey,
  dead_letters: ActorRef,
}

impl ScatterGatherReply {
  pub(crate) fn start(
    system: &Arc<SharedTables>,
    request: &Arc<ScatterGatherRequest>,
    within: Duration,
    target: String,
    message_type: &'static str,
  ) -> Option<ActorRef> {
    let sink = GatherSink {
      request: LockCell::new(SpinLockFactory.new_lock(), "GatherSink::request", Some(request.clone())),
      dead_letters: request.dead_letters().clone(),
    };
    let pending = Arc::new(TemporaryReply::new(sink));
    let expire = {
      let pending = pending.clone();
      Box::new(move || {
        let millis = within.as_millis();
        let cause = AskTimeoutException::new(format!(
          "Ask timed out on [{target}] after [{millis} ms]. Message of type [{message_type}]. \
           A typical reason for `AskTimeoutException` is that the recipient actor didn't send a reply."
        ));
        pending.finish(ReplyOutcome::TimedOut(cause));
      })
    };
    let timeout_key = match system.arm_scatter_gather_timeout(within, expire) {
      | Ok(key) => key,
      | Err(error) => {
        let message = error.map_or_else(
          || String::from("Scatter-gather requires a running system with a clock"),
          |err| format!("{err}"),
        );
        request.complete(Message::new(Status::failure(IllegalStateException::new(message))));
        return None;
      },
    };
    let dead_letters = system.dead_letters();
    let id = next_actor_id();
    let path =
      ActorPath::from_root(dead_letters.path().root().clone()).with_child("temp").with_child(&format!("ask-${id}"));
    let route_pending = Arc::downgrade(&pending);
    let boundary: Box<dyn ShardBoundary> =
      Box::new(Self { pending, system: Arc::downgrade(system), timeout_key, dead_letters });
    let route: Box<dyn Fn(SystemMessage, ActorRef) + Send + Sync> =
      Box::new(move |message, recipient| Self::route_system_message(&route_pending, message, recipient));
    let route: SystemRoute = Arc::from(route);
    Some(ActorRef::for_temporary_reply(id, path, Arc::from(boundary), route))
  }

  fn route_system_message(pending: &Weak<PendingReply>, message: SystemMessage, recipient: ActorRef) {
    match message {
      | SystemMessage::Terminate => {
        if let Some(boundary) = recipient.boundary() {
          boundary.close();
        }
      },
      | message => TemporaryReply::route_system_message(pending.upgrade().as_deref(), message, recipient),
    }
  }

  /// Takes the deadline off the system before a reply or a stop ends the
  /// address. A deadline that is due runs its expiry instead, and the address
  /// has then ended as timed out. Once the routee's system is gone, its
  /// deadline can no longer run, and the address ends here.
  fn disarm(&self) -> Option<&PendingReply> {
    match self.system.upgrade() {
      | Some(system) => system.cancel_scatter_gather_timeout(self.timeout_key).then_some(&*self.pending),
      | None => Some(&*self.pending),
    }
  }
}

impl ShardBoundary for ScatterGatherReply {
  fn post(&self, envelope: Envelope) {
    let (recipient, message, sender) = envelope.into_parts();
    if let Some(pending) = self.disarm() {
      let success = message.downcast_ref::<Status>().and_then(Status::value).cloned();
      pending.finish(ReplyOutcome::Reply(success.unwrap_or(message)));
      return;
    }
    if message.is::<DeadLetter>() || message.is::<SuppressedDeadLetter>() {
      return;
    }
    if let Some(recipient) = recipient {
      let sender = sender.or_dead_letters(|| self.dead_letters.clone());
      self.dead_letters.tell(DeadLetter::from_message(message, sender, recipient), self.dead_letters.clone());
    }
  }

  fn poll(&self) -> Option<Envelope> {
    None
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    None
  }

  fn has_pending(&self) -> bool {
    false
  }

  fn close(&self) {
    if let Some(pending) = self.disarm() {
      pending.stop();
    }
  }
}
