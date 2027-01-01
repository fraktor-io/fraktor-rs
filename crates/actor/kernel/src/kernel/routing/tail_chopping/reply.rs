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

//! Temporary reply address for a single routee ask inside tail-chopping.

use alloc::{boxed::Box, format};

use fraktor_actor_port::sync::LockFactory;

use super::TailChoppingRequest;
use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::{next_actor_id, ActorRef, SystemRoute};
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::dead_letter::SuppressedDeadLetter;
use crate::kernel::actor::error::ActorKilledError;
use crate::kernel::actor::scheduler::InlineTaskExecutor;
use crate::kernel::actor::Status;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::execution_context::report_panic_of;
use crate::kernel::executor::{FunctionBoundary, SharedTables};
use crate::kernel::message::{Envelope, Message};
use crate::kernel::pattern::{
  temporary_reply::ReplyOutcome, temporary_reply::ReplySink, temporary_reply::ReplyWatchers,
  temporary_reply::TemporaryReply,
};
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory, Weak};

struct TailChoppingSink {
  request: LockCell<Option<Arc<TailChoppingRequest>>>,
  dead_letters: ActorRef,
}

impl ReplySink for TailChoppingSink {
  fn deliver(&self, outcome: ReplyOutcome, watchers: ReplyWatchers) {
    let message = match outcome {
      | ReplyOutcome::Reply(message) => message,
      | ReplyOutcome::TimedOut(cause) => Message::new(Status::failure(cause)),
      | ReplyOutcome::Stopped => Message::new(Status::failure(ActorKilledError::new("Stopped"))),
    };
    let request = self.request.with(Option::take);
    let mut watchers = Some(watchers);
    let mut notify = || {
      if let Some(watchers) = watchers.take() {
        TemporaryReply::<Self>::notify_watchers(watchers, |notice| self.guard(notice));
      }
    };
    match request {
      // `promise.completeWith` runs on the parasitic context (`routing/TailChopping.scala:95-98`).
      // Its reporter prints the panic of a report, and the routee that replies goes on.
      | Some(request) => report_panic_of(|| request.complete_with(message, &mut notify), &InlineTaskExecutor::new()),
      | None => notify(),
    }
  }

  fn guard(&self, notice: &mut dyn FnMut()) {
    let system = self.dead_letters.dead_letters_owner().and_then(Weak::upgrade);
    match system.as_ref().and_then(|system| system.failure_catcher()) {
      // Nobody hears of a notice that fails, and the other watchers get theirs.
      | Some(catcher) => drop(DropOneByOne(Some(catcher.run(notice)))),
      | None => notice(),
    }
  }
}

type PendingTailReply = TemporaryReply<TailChoppingSink>;

/// Temporary reply address passed as sender when tail-chopping asks one routee.
pub(crate) struct TailChoppingReply {
  pending: Arc<PendingTailReply>,
  dead_letters: ActorRef,
}

impl TailChoppingReply {
  pub(crate) fn start(system: &Arc<SharedTables>, request: &Arc<TailChoppingRequest>) -> ActorRef {
    let sink = TailChoppingSink {
      request: LockCell::new(SpinLockFactory.new_lock(), "TailChoppingSink::request", Some(Arc::clone(request))),
      dead_letters: request.dead_letters().clone(),
    };
    let pending = Arc::new(TemporaryReply::new(sink));
    let dead_letters = system.dead_letters();
    let id = next_actor_id();
    let path =
      ActorPath::from_root(dead_letters.path().root().clone()).with_child("temp").with_child(&format!("tail-${id}"));
    let reply = Arc::new(Self { pending, dead_letters });
    let routed = Arc::downgrade(&reply);
    let function = FunctionBoundary::taking_envelopes(move |envelope| reply.receive(envelope));
    let route: Box<dyn Fn(SystemMessage, ActorRef) + Send + Sync> =
      Box::new(move |message, recipient| Self::route_system_message(&routed, message, recipient));
    let route: SystemRoute = Arc::from(route);
    ActorRef::for_temporary_reply(id, path, Arc::new(function), route)
  }

  fn route_system_message(reply: &Weak<Self>, message: SystemMessage, recipient: ActorRef) {
    match message {
      | SystemMessage::Terminate => {
        if let Some(reply) = reply.upgrade() {
          reply.pending.stop();
        }
      },
      | message => {
        let reply = reply.upgrade();
        TemporaryReply::route_system_message(reply.as_ref().map(|reply| &*reply.pending), message, recipient);
      },
    }
  }

  /// Completes the ask with the message of `envelope`. One that comes after the
  /// first goes to the dead letters.
  fn receive(&self, envelope: Envelope) {
    let (recipient, message, sender) = envelope.into_parts();
    let success = message.downcast_ref::<Status>().and_then(Status::value).cloned();
    let Err(ReplyOutcome::Reply(rejected)) = self.pending.try_finish(ReplyOutcome::Reply(success.unwrap_or(message)))
    else {
      return;
    };
    if rejected.is::<DeadLetter>() || rejected.is::<SuppressedDeadLetter>() {
      return;
    }
    if let Some(recipient) = recipient {
      let sender = sender.or_dead_letters(|| self.dead_letters.clone());
      self.dead_letters.tell(DeadLetter::from_message(rejected, sender, recipient), self.dead_letters.clone());
    }
  }
}
