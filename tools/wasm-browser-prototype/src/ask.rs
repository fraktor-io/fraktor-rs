// SPDX-License-Identifier: Apache-2.0
//! Typed `AskPattern::ask` round trips whose deadlines run on the asked
//! system's scheduler (#3109).
//!
//! Nothing here blocks: the host calls [`AskDemo::observe`] between pumps, and
//! only a completed ask is read, with a zero wait. `await_result` cannot
//! work here: only a later pump of the same thread can deliver the reply.

use std::{
  mem,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::WeakActorRef, actor_system::ActorSystem},
  pattern::AskError,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::{classic::ClassicActorSystemOps, typed::TypedActorRefOps, ClassicSchedulerOps},
  behavior::Behaviors,
  pattern::{AskPattern, TypedAskFuture},
  props::Props,
  scheduler::Scheduler,
};

use crate::lock::lock;

const QUESTION: u32 = 41;
const ANSWER: u32 = QUESTION + 1;

#[derive(Clone)]
struct Question {
  value: u32,
  reply_to: ActorRef<u32>,
}

/// An answered ask whose scheduled timeout may still hold its reply address.
struct Answered {
  reply_address: Option<WeakActorRef>,
  deadline: Duration,
}

struct PendingAsk {
  future: TypedAskFuture<u32>,
  reply_address: Option<WeakActorRef>,
  asked_at: Duration,
  timeout: Duration,
}

/// How the asks observed so far have completed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AskCounts {
  /// Asks that completed with the expected reply.
  pub replies: u32,
  /// The part of `replies` whose scheduled timeout was cancelled before its
  /// deadline. The scheduled task holds the ask's reply address, so once the
  /// future is gone, the address ends early only if a cancellation drops the task.
  pub cancelled_timeouts: u32,
  /// Asks that completed with `AskError::AskTimedOut`.
  pub timeouts: u32,
  /// The part of `timeouts` that completed before the deadline.
  pub early_timeouts: u32,
  /// Asks that completed in any other way.
  pub failures: u32,
}

#[derive(Default)]
struct Observed {
  pending: Vec<PendingAsk>,
  answered: Vec<Answered>,
  counts: AskCounts,
}

/// One typed actor that never replies, one that always does, and their asks.
pub struct AskDemo {
  silent: ActorRef<Question>,
  answering: ActorRef<Question>,
  scheduler: Arc<dyn Scheduler>,
  observed: Mutex<Observed>,
}

impl AskDemo {
  /// Spawns both actors in `system`.
  pub fn new(system: &mut ActorSystem) -> Self {
    let silent = system.spawn_anonymous(Behaviors::receive_message(|_: Question| Behaviors::same()), &Props::empty());
    let answering = system.spawn_anonymous(
      Behaviors::receive_message(|question: Question| {
        question.reply_to.tell(question.value + 1);
        Behaviors::same()
      }),
      &Props::empty(),
    );
    Self { silent, answering, scheduler: system.scheduler().to_typed(), observed: Mutex::default() }
  }

  /// Asks the actor that never replies.
  pub fn ask_silent(&self, now: Duration, timeout: Duration) {
    self.ask(&self.silent, now, timeout);
  }

  /// Asks the actor that replies at once.
  pub fn ask_answering(&self, now: Duration, timeout: Duration) {
    self.ask(&self.answering, now, timeout);
  }

  fn ask(&self, target: &ActorRef<Question>, asked_at: Duration, timeout: Duration) {
    let mut reply_address = None;
    let future = AskPattern::ask(target, timeout, self.scheduler.as_ref(), |reply_to| {
      reply_address = reply_to.to_classic().map(|address| address.downgrade());
      Question { value: QUESTION, reply_to }
    });
    lock(&self.observed).pending.push(PendingAsk { future, reply_address, asked_at, timeout });
  }

  /// Counts the asks that have completed by `now`, without waiting for any.
  pub fn observe(&self, now: Duration) -> AskCounts {
    let (completed, mut answered, mut counts) = {
      let mut observed = lock(&self.observed);
      let (completed, pending): (Vec<_>, Vec<_>) =
        observed.pending.drain(..).partition(|ask| ask.future.is_completed());
      observed.pending = pending;
      (completed, mem::take(&mut observed.answered), observed.counts)
    };
    for ask in completed {
      match ask.future.try_await_result(Duration::ZERO) {
        | Ok(ANSWER) => {
          counts.replies += 1;
          answered.push(Answered { reply_address: ask.reply_address, deadline: ask.asked_at + ask.timeout });
        },
        | Err(AskError::AskTimedOut(_)) => {
          counts.timeouts += 1;
          counts.early_timeouts += u32::from(now.saturating_sub(ask.asked_at) < ask.timeout);
        },
        | Ok(_) | Err(_) => counts.failures += 1,
      }
    }
    answered.retain(|answer| {
      let held = answer.reply_address.as_ref().is_none_or(|address| address.upgrade().is_some());
      counts.cancelled_timeouts += u32::from(!held && now < answer.deadline);
      held
    });
    let mut observed = lock(&self.observed);
    observed.answered = answered;
    observed.counts = counts;
    counts
  }

  /// The counts of the last [`observe`](Self::observe).
  pub fn counts(&self) -> AskCounts {
    lock(&self.observed).counts
  }
}
