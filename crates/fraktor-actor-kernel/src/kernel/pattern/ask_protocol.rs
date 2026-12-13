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

//! The protocol of an `ask`: the reply slot, the deadlines, the temporary
//! reply handle and its watchers, and the blocking wait (#931 S9, #949).
//!
//! The kernel keeps the protocol, and the crate that assembles the actor
//! system keeps the public types that wrap it. The deadlines
//! are read on the execution host's wait clock and the waits sleep on its
//! signal, so the protocol uses no standard library. The real-time timer that
//! notifies a watcher at the deadline comes from the caller as an
//! [`AskTimer`]; the public asks pass [`AskTimer::LINKED`], the deadline timer
//! of the port that the final binary links (#948, #931 S10, A2).

use alloc::boxed::Box;
use alloc::format;
use alloc::vec::Vec;
use core::error::Error;
use core::fmt;
use core::mem;
use core::ops::ControlFlow;
use core::task::{Poll, Waker};
use core::time::Duration;

use fraktor_actor_kernel_domain::pattern::{
  AskAwaiter, AskCompletionAction, AskLifecycle, AskOutcomeKind, AskPipeDelivery, AwaiterPoll,
};
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::{deadline_timer, execution_host, DeadlineDecision};
use portable_atomic::{AtomicU64, Ordering};

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::{next_actor_id, ActorRef, SystemRoute};
use crate::kernel::actor::actor_system::{SignalWaker, WaitDeadline, WaitDrivers};
use crate::kernel::actor::scheduler::ScheduleError;
use crate::kernel::actor::{ActorKilledException, Status};
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::execution_host::ignore_unwind;
use crate::kernel::executor::{
  FunctionBoundary, ShardBoundary, SharedTables, SystemBoundDeadline, TempActorRegistration,
};
use crate::kernel::message::Message;
use crate::kernel::pattern::{ReplyOutcome, ReplySink, ReplyWatchers, StopOnUnwind, TemporaryReply};
use crate::kernel::routing::AskTimeoutException;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory, Weak};
use crate::kernel::timing::timeout::Timeout;

#[cfg(test)]
#[path = "ask_protocol_test.rs"]
mod tests;

/// A delivery the ask's timer runs once, outside its own context.
pub(crate) type TimerJob = Box<dyn FnOnce() + Send>;

/// Stops a timer decision that has not run yet.
pub(crate) type TimerCancel = Box<dyn FnOnce() + Send>;

/// What the ask's timer runs at a deadline: it only decides, and hands back
/// the delivery that may call user code.
pub(crate) type TimerDecision = DeadlineDecision;

/// The real-time timer an ask keeps its watchers' deadline with, in the
/// shape of the port's `DeadlineTimer` (#931 S10, A2): it runs a decision at
/// a deadline in its own context, and the delivery the decision hands back
/// elsewhere.
#[derive(Clone, Copy)]
pub(crate) struct AskTimer {
  /// Runs a decision once, after the delay, in real time, and returns what
  /// stops it.
  pub(crate) schedule_after: fn(Duration, TimerDecision) -> TimerCancel,
  /// Reads the clock the ask's deadline and reply times are compared on.
  pub(crate) now: fn() -> Duration,
}

impl AskTimer {
  /// The deadline timer the final binary links, through
  /// `define_execution_host!(Host, deadlines)`. Only the deadline of an ask
  /// with a deadline that is watched or piped reaches it.
  /// It reads the execution host's wait clock.
  pub(crate) const LINKED: Self = Self { schedule_after: schedule_on_the_linked_timer, now };
}

fn schedule_on_the_linked_timer(delay: Duration, decide: TimerDecision) -> TimerCancel {
  deadline_timer().schedule_after(delay, decide)
}

/// Why a wait for an ask's reply returned none.
#[derive(Clone)]
pub(crate) enum AskFailure {
  /// The ask expired without a reply, or its recipient had already been
  /// terminated, and its result is final.
  AskTimedOut(AskTimeoutException),
  /// This wait expired. The ask retains its own result.
  WaitTimedOut,
  /// The ask completed with a failure.
  Failed(Arc<dyn Error + Send + Sync>),
}

/// Reads the execution host's wait clock, on which every ask deadline and
/// reply time is taken. A host without one reads zero, and a deadline taken on
/// it is zero too, so it has passed at once, as a wait's limit has on such a
/// host (`WaitDeadline::NoClock`).
fn now() -> Duration {
  execution_host().wait_time().unwrap_or(Duration::ZERO)
}

/// The counter that names each temporary reply handle apart from the next.
static NEXT_REPLIER: AtomicU64 = AtomicU64::new(0);

/// The reply slot of one ask, under the kernel's lock. The waits that sleep
/// until it changes keep their wakers in its state.
type AskSlot = LockCell<AskState>;

/// Returns the slot of an ask in `state`.
fn new_slot(state: AskState) -> AskSlot {
  LockCell::new(SpinLockFactory.new_lock(), "AskHandle::slot", state)
}

/// The temporary reply address of one ask: it ends once, through
/// [`TemporaryReply::finish`], and hands its outcome to the reply slot.
type AskReply = TemporaryReply<AskSink>;

/// The piped recipients and forwarded payload produced by the first reply.
type CompletedAsk = (Vec<PipedRecipient>, Message);

/// Owns the ask deadline, its terminal result, and the recipients piped to
/// before it.
///
/// Keeping them under one lock is what makes `pipe_to` and the
/// reply order-independent: whichever arrives second sees the first and makes
/// the send happen exactly once. Only the reply address sets the result, once,
/// except on a handle that is settled from the start.
struct AskState {
  deadline: AskDeadline,
  lifecycle: AskLifecycle,
  /// The payload of the lifecycle's settled outcome, written under the same lock.
  outcome: Option<AskOutcome>,
  pending: Vec<PipedRecipient>,
  /// The boundary of the reply address, closed once the ask ends.
  boundary: Option<Weak<FunctionBoundary>>,
  /// The reply address registered under `/temp`, unregistered once the ask
  /// ends.
  temp: Option<TempActorRegistration>,
  deadline_timer: Option<ArmedDeadline>,
  timer: AskTimer,
  wakers: Vec<Waker>,
  /// The task that awaits the ask through `.await`.
  awaiter: AskAwaiter<Waker>,
  /// What runs with the final outcome once the ask settles.
  on_settle: Option<AskSettle>,
}

/// When an ask expires, and the failure it expires with.
#[derive(Clone)]
pub(crate) enum AskDeadline {
  Unspecified,
  At(Duration, AskTimeoutException),
  BeyondClockRange,
  /// The deadline the system of the asked actor discarded when it
  /// terminated: the ask never expires, and stays pending until a reply or a
  /// stop, as Pekko's scheduler close drops an ask's timeout
  /// (`LightArrayRevolverScheduler.scala` L188-210).
  Discarded,
}

impl AskDeadline {
  /// The deadline `timeout` from now of an ask to `target` with a message of
  /// type `message_type`, asked from `sender` (`None` for no sender).
  pub(crate) fn from_timeout(
    timeout: Timeout,
    target: &dyn fmt::Display,
    message_type: &str,
    sender: Option<&ActorRef>,
  ) -> Self {
    let deadline = match execution_host().wait_time() {
      | Some(now) => now.checked_add(timeout.duration()),
      | None => Some(Duration::ZERO),
    };
    deadline.map_or(Self::BeyondClockRange, |deadline| {
      Self::At(deadline, AskTimeoutException::timed_out(target, timeout.duration(), message_type, sender))
    })
  }

  fn instant(&self) -> Option<Duration> {
    match self {
      | Self::At(deadline, _) => Some(*deadline),
      | Self::Unspecified | Self::BeyondClockRange | Self::Discarded => None,
    }
  }
}

enum AskOutcome {
  Reply { message: Message, received_at: Duration },
  Failed { cause: Arc<dyn Error + Send + Sync>, received_at: Duration },
  TimedOut(AskTimeoutException),
}

/// A recipient waiting for the reply, with the sender to send it from.
struct PipedRecipient {
  recipient: ActorRef,
  sender: ActorRef,
}

impl AskState {
  fn new(deadline: AskDeadline, timer: AskTimer) -> Self {
    Self {
      deadline,
      lifecycle: AskLifecycle::new(),
      outcome: None,
      pending: Vec::new(),
      boundary: None,
      temp: None,
      deadline_timer: None,
      timer,
      wakers: Vec::new(),
      awaiter: AskAwaiter::Idle,
      on_settle: None,
    }
  }

  /// The settled outcome as the waits read it, regardless of any wait limit.
  fn final_result(&self) -> Option<Result<Message, AskFailure>> {
    Some(match self.outcome.as_ref()? {
      | AskOutcome::Reply { message, .. } => Ok(message.clone()),
      | AskOutcome::Failed { cause, .. } => Err(AskFailure::Failed(Arc::clone(cause))),
      | AskOutcome::TimedOut(cause) => Err(AskFailure::AskTimedOut(cause.clone())),
    })
  }

  /// Reads the clock of the ask's timer.
  fn now(&self) -> Duration {
    (self.timer.now)()
  }

  /// Lets `waker` wake a wait that sleeps until the state changes.
  fn register(&mut self, waker: &Waker) {
    if !self.wakers.iter().any(|registered| registered.will_wake(waker)) {
      self.wakers.push(waker.clone());
    }
  }

  /// Drops `waker` when its wait ends, so waits that poll do not pile up.
  fn forget(&mut self, waker: &Waker) {
    self.wakers.retain(|registered| !registered.will_wake(waker));
  }

  /// Takes the wakers of the waits that sleep and of the task that awaits
  /// the ask, which has just settled, to wake them once the lock is released.
  fn take_wakers(&mut self) -> Vec<Waker> {
    let mut wakers = mem::take(&mut self.wakers);
    let (awaiter, waiting) = mem::replace(&mut self.awaiter, AskAwaiter::Idle).settle();
    self.awaiter = awaiter;
    wakers.extend(waiting);
    wakers
  }

  /// A poll of the task `waker` wakes: the settled outcome, or pending with
  /// `waker` kept in place of the waker the task kept before. Returns the
  /// waker the slot lets go of, to drop once the lock is released.
  fn poll_awaiter(&mut self, waker: Waker) -> (Poll<Result<Message, AskFailure>>, Option<Waker>) {
    let (awaiter, poll) = mem::replace(&mut self.awaiter, AskAwaiter::Idle).poll(waker);
    self.awaiter = awaiter;
    match poll {
      | AwaiterPoll::Pending(released) => (Poll::Pending, released),
      | AwaiterPoll::Ready(unused) => {
        (Poll::Ready(self.final_result().expect("an ask settles its awaiter with its outcome")), Some(unused))
      },
    }
  }

  /// Lets go of the waker of the task that awaited the ask, whose future was
  /// dropped, and returns it to drop once the lock is released.
  fn release_awaiter(&mut self) -> Option<Waker> {
    let (awaiter, released) = mem::replace(&mut self.awaiter, AskAwaiter::Idle).release();
    self.awaiter = awaiter;
    released
  }

  /// The failure the pending ask expires with, once its deadline has passed
  /// on the clock of the ask's timer.
  fn due(&self) -> Option<AskTimeoutException> {
    self.due_at(self.now())
  }

  /// The failure the pending ask expires with, once its deadline has passed
  /// at `now`.
  fn due_at(&self, now: Duration) -> Option<AskTimeoutException> {
    if !self.lifecycle.can_expire() {
      return None;
    }
    match &self.deadline {
      | AskDeadline::At(deadline, cause) if now >= *deadline => Some(cause.clone()),
      | _ => None,
    }
  }

  fn wait_deadline(&self, outer: Duration) -> Duration {
    self.deadline.instant().map_or(outer, |deadline| deadline.min(outer))
  }

  fn result_for_wait(&self, outer: Duration) -> Option<Result<Message, AskFailure>> {
    let deadline = self.deadline.instant();
    let unspecified = matches!(self.deadline, AskDeadline::Unspecified);
    let outcome = self.outcome.as_ref()?;
    let result = match outcome {
      // A single driver step can overrun both deadlines. Preserve which
      // deadline came first without changing the ask's terminal result.
      | AskOutcome::TimedOut(_) if deadline.is_some_and(|deadline| outer < deadline) => Err(AskFailure::WaitTimedOut),
      | AskOutcome::TimedOut(cause) => Err(AskFailure::AskTimedOut(cause.clone())),
      // A deadline-bound ask may accept a reply after this wait has expired.
      // Keep the reply available to any later wait.
      | AskOutcome::Reply { received_at, .. } | AskOutcome::Failed { received_at, .. }
        if !unspecified && *received_at > outer =>
      {
        Err(AskFailure::WaitTimedOut)
      },
      | AskOutcome::Reply { message, .. } => Ok(message.clone()),
      | AskOutcome::Failed { cause, .. } => Err(AskFailure::Failed(Arc::clone(cause))),
    };
    Some(result)
  }

  /// Records the first reply and returns the recipients waiting for it.
  ///
  /// A `Status::success` completes the ask with its inner message, and a
  /// `Status::failure` completes it with the original cause, as
  /// `AskSupport.scala:621-629` does.
  fn complete(&mut self, message: Message, received_at: Duration) -> CompletedAsk {
    let (outcome, forwarded) = match message.downcast_ref::<Status>() {
      | Some(status) => match status.result() {
        | Ok(inner) => (AskOutcome::Reply { message: inner.clone(), received_at }, inner),
        | Err(cause) => (AskOutcome::Failed { cause, received_at }, message.clone()),
      },
      | None => (AskOutcome::Reply { message: message.clone(), received_at }, message),
    };
    let flush = if matches!(outcome, AskOutcome::Failed { .. }) {
      matches!(self.lifecycle.fail_reply(), AskCompletionAction::FlushFailure)
    } else {
      matches!(self.lifecycle.reply(), AskCompletionAction::FlushReply)
    };
    if !flush {
      return (Vec::new(), forwarded);
    }
    self.outcome = Some(outcome);
    (mem::take(&mut self.pending), forwarded)
  }

  /// Fails the ask with its timeout, and returns the recipients piped to
  /// before it with the `Status::failure` to send them, as
  /// `PipeToSupport.scala:32-35` sends a failed future's cause.
  fn time_out(&mut self, cause: AskTimeoutException) -> CompletedAsk {
    let failure = timed_out_failure(&cause);
    if !matches!(self.lifecycle.expire(), AskCompletionAction::FlushTimeout) {
      return (Vec::new(), failure);
    }
    self.outcome = Some(AskOutcome::TimedOut(cause));
    (mem::take(&mut self.pending), failure)
  }

  /// Returns the result to send if the ask has one, otherwise queues
  /// `recipient`.
  fn pipe(&mut self, recipient: ActorRef, sender: ActorRef) -> Piped {
    match (self.lifecycle.pipe(), self.outcome.as_ref()) {
      | (AskPipeDelivery::DeliverReply, Some(AskOutcome::Reply { message, .. })) => Piped::Settled(message.clone()),
      | (AskPipeDelivery::DeliverFailure, Some(AskOutcome::Failed { cause, .. })) => {
        Piped::Settled(Message::new(Status::from_cause_arc(Arc::clone(cause))))
      },
      | (AskPipeDelivery::DeliverTimeout, Some(AskOutcome::TimedOut(cause))) => {
        Piped::SettledTimeout(timed_out_failure(cause))
      },
      | _ => {
        self.pending.push(PipedRecipient { recipient, sender });
        Piped::Queued
      },
    }
  }
}

/// What `pipe_to` does with a recipient.
enum Piped {
  /// The ask has a reply or failure: send it now.
  Settled(Message),
  /// The ask timed out: dispatch the timeout failure on the dispatcher.
  SettledTimeout(Message),
  /// The ask is pending: the recipient waits for its end.
  Queued,
}

/// The `Status::failure` a piped recipient gets for an ask that timed out.
fn timed_out_failure(cause: &AskTimeoutException) -> Message {
  Message::new(Status::failure(cause.clone()))
}

/// Dispatches `job` asynchronously on the target's actor system dispatcher
/// (`PipeToSupport.scala:31-36`), falling back to the asked actor's system
/// dispatcher when `target` has no system tables.
fn dispatch_on_target(target: &ActorRef, fallback: Option<&Weak<SharedTables>>, job: impl FnOnce() + Send + 'static) {
  let tables = target.system_tables().or_else(|| fallback.and_then(Weak::upgrade));
  match tables {
    | Some(tables) => {
      let executor = tables.execution_context();
      ignore_unwind(|| executor.execute(Box::new(move || ignore_unwind(job))));
    },
    | None => ignore_unwind(job),
  }
}

/// Hands the outcome of the ask's reply address to its reply slot.
struct AskSink {
  slot: Arc<AskSlot>,
  asked_system: Option<Weak<SharedTables>>,
}

impl ReplySink for AskSink {
  fn deliver(&self, outcome: ReplyOutcome, watchers: ReplyWatchers) {
    let (timed_out, (pending, forwarded), boundary, temp, deadline_timer, wakers, settle) = self.slot.with(|state| {
      // The deadline is read with the time the outcome is recorded at, under
      // the same lock: a reply or a stop that comes after the deadline ends
      // the ask as timed out, whatever an earlier look saw.
      let now = state.now();
      let outcome = match (outcome, state.due_at(now)) {
        | (ReplyOutcome::TimedOut(cause), _) | (_, Some(cause)) => ReplyOutcome::TimedOut(cause),
        | (outcome, None) => outcome,
      };
      let timed_out = matches!(outcome, ReplyOutcome::TimedOut(_));
      let completed = match outcome {
        | ReplyOutcome::Reply(message) => state.complete(message, now),
        // Pekko's PromiseActorRef.stop completes the ask with
        // ActorKilledException("Stopped") (`pattern/AskSupport.scala` L711).
        | ReplyOutcome::Stopped => {
          state.complete(Message::new(Status::failure(ActorKilledException::new("Stopped"))), now)
        },
        | ReplyOutcome::TimedOut(cause) => state.time_out(cause),
      };
      let settle = state.on_settle.take().zip(state.final_result());
      (
        timed_out,
        completed,
        state.boundary.take(),
        state.temp.take(),
        state.deadline_timer.take(),
        state.take_wakers(),
        settle,
      )
    });
    // Upgrade watched addresses before releasing the temporary registration and
    // deadline timer so timeout watcher notices stay alive across async
    // dispatcher queueing.
    let (sync_watchers, async_watchers) = if timed_out {
      let upgraded: Vec<(ActorRef, ActorRef)> = watchers
        .into_iter()
        .filter_map(|(watchee, watcher)| watchee.upgrade().map(|watchee| (watchee, watcher)))
        .collect();
      (Vec::new(), upgraded)
    } else {
      (watchers, Vec::new())
    };
    if let Some(boundary) = boundary.and_then(|boundary| boundary.upgrade()) {
      boundary.close();
    }
    // `PromiseActorRef.stop` unregisters the address once it has stopped
    // (`pattern/AskSupport.scala` L670-673).
    if let Some(temp) = temp {
      temp.release();
    }
    // The armed deadline holds the reply address strongly: stop it before any
    // user code runs, so that a waker that panics does not leave the closed
    // address held until the deadline.
    if let Some(armed) = deadline_timer {
      armed.stop();
    }
    wake_all(wakers);
    if timed_out {
      for (watchee, watcher) in async_watchers {
        let target = watcher.clone();
        dispatch_on_target(&target, self.asked_system.as_ref(), move || {
          watchee.notify_temporary_reply_termination(&watcher);
        });
      }
      for PipedRecipient { recipient, sender } in pending {
        let message = forwarded.clone();
        let target = recipient.clone();
        dispatch_on_target(&target, self.asked_system.as_ref(), move || {
          recipient.tell(message, sender);
        });
      }
    } else {
      TemporaryReply::<Self>::notify_watchers(sync_watchers, |notice| self.guard(notice));
      for PipedRecipient { recipient, sender } in pending {
        recipient.tell(forwarded.clone(), sender);
      }
    }
    if let Some((settle, result)) = settle {
      settle(result);
    }
  }

  fn guard(&self, notice: &mut dyn FnMut()) {
    // A function watcher can call user code on this thread.
    ignore_unwind(notice);
  }
}

/// Ends the ask as timed out once its deadline has passed. Every entry checks
/// it first, so a reply after the deadline finds the ask timed out.
fn expire_if_due(reply: &AskReply) {
  let due = reply.sink().slot.with(|state| state.due());
  if let Some(cause) = due {
    reply.finish(ReplyOutcome::TimedOut(cause));
  }
}

/// Ends the ask's deadline with the system of the asked actor: an ask past
/// its deadline returns the failure it expires with, as it would have at its
/// time, and a pending one keeps no deadline, so it stays pending until a
/// reply or a stop.
fn end_deadline_with_system(reply: &AskReply) -> Option<AskTimeoutException> {
  let (due, armed) = reply.sink().slot.with(|state| {
    if state.lifecycle.is_completed() {
      return None;
    }
    Some(match state.due() {
      | Some(cause) => (Some(cause), None),
      | None => {
        if state.lifecycle.terminate_system() {
          state.deadline = AskDeadline::Discarded;
          (None, state.deadline_timer.take())
        } else {
          (None, None)
        }
      },
    })
  })?;
  if let Some(armed) = armed {
    armed.stop();
  }
  due
}

/// The deadline of an ask, registered with the system of the asked actor.
struct AskDeadlineWithSystem(Weak<AskReply>);

impl SystemBoundDeadline for AskDeadlineWithSystem {
  fn is_gone(&self) -> bool {
    self.0.strong_count() == 0
  }

  fn end_with_system(&self) -> Option<Box<dyn FnOnce() + Send>> {
    let reply = self.0.upgrade()?;
    let cause = end_deadline_with_system(&reply)?;
    Some(Box::new(move || {
      reply.finish(ReplyOutcome::TimedOut(cause));
    }))
  }
}

/// Wakes each waker in turn. A waker is code the ask does not own, so one
/// that panics does not keep the rest, the notices or the piped recipients
/// from their turn.
fn wake_all(wakers: Vec<Waker>) {
  for waker in wakers {
    ignore_unwind(|| waker.wake());
  }
}

/// The ask an armed deadline keeps alive, with its reply address when the
/// arming side has it, until the ask ends.
type ReplyHold = Arc<LockCell<Option<(Arc<AskReply>, Option<ActorRef>)>>>;

/// The armed deadline of an ask that is watched or piped: what stops its
/// decision, and the hold through which the decision keeps the ask.
///
/// The hold keeps the ask as Pekko's scheduler keeps the `PromiseActorRef`
/// until its timeout (`AskSupport.scala:727-741`), so an ask whose future was
/// dropped still fails its piped recipients at the deadline. It keeps the
/// reply address too, as the `/temp` container keeps the registered
/// `PromiseActorRef` until the ask ends (`ActorRef.scala:740`), so that a
/// recipient that kept only the address's path can still reply through a
/// selection of it. The end of the ask empties it, whether or not the timer
/// drops a stopped decision at once.
struct ArmedDeadline {
  cancel: TimerCancel,
  hold: ReplyHold,
}

impl ArmedDeadline {
  /// Stops the decision and lets go of the ask.
  fn stop(self) {
    (self.cancel)();
    let held = self.hold.with(Option::take);
    drop(held);
  }
}

/// Arms the deadline of `reply`, unless it is armed, the ask has no deadline,
/// or the ask has ended.
fn arm_deadline(reply: &Arc<AskReply>, address: Option<&ActorRef>) {
  reply.sink().slot.with(|state| {
    if state.lifecycle.can_expire() && state.deadline_timer.is_none() {
      if let Some(deadline) = state.deadline.instant() {
        state.deadline_timer = Some(schedule_deadline(reply, address.cloned(), deadline, state.timer));
      }
    }
  });
}

/// Arms the deadline of the ask whose reply address is `reply`.
fn schedule_deadline(
  reply: &Arc<AskReply>,
  address: Option<ActorRef>,
  deadline: Duration,
  timer: AskTimer,
) -> ArmedDeadline {
  let delay = deadline.saturating_sub((timer.now)());
  let hold: ReplyHold =
    Arc::new(LockCell::new(SpinLockFactory.new_lock(), "ArmedDeadline::hold", Some((Arc::clone(reply), address))));
  let held = Arc::clone(&hold);
  // The decision runs in the timer's context and calls no user code: it only
  // decides that the deadline has passed, and the expiry, which tells the
  // watchers and the piped recipients, goes back to the timer as the delivery.
  let decide: TimerDecision = Box::new(move || {
    let (reply, address) = held.with(|held| held.clone())?;
    let (due, previous) = reply.sink().slot.with(|state| {
      let due = state.due().is_some();
      // A deadline the asked actor's system discarded is not armed again.
      let previous = if !due && state.lifecycle.can_expire() && state.deadline.instant().is_some() {
        state.deadline_timer.replace(schedule_deadline(&reply, address, deadline, timer))
      } else {
        None
      };
      (due, previous)
    });
    drop(previous);
    if due {
      let delivery: TimerJob = Box::new(move || expire_if_due(&reply));
      Some(delivery)
    } else {
      None
    }
  });
  ArmedDeadline { cancel: (timer.schedule_after)(delay, decide), hold }
}

/// What runs with an ask's final outcome once it settles.
pub(crate) type AskSettle = Box<dyn FnOnce(Result<Message, AskFailure>) + Send>;

/// The protocol's handle on one ask, which the bundle's `AskFuture` wraps.
pub(crate) struct AskHandle {
  slot: Arc<AskSlot>,
  /// The ask's reply address, or none when the ask was settled without one.
  reply: Option<Arc<AskReply>>,
  /// The contexts whose waits may drive the recipient's system, when the
  /// recipient reaches them.
  wait_drivers: Option<Arc<WaitDrivers>>,
  /// The reply address itself, kept while the handle lives so that the
  /// recipient can keep only its path and reply through a selection of it,
  /// as Pekko's `/temp` container keeps the `PromiseActorRef` it registered
  /// until the ask ends (`ActorRef.scala:740`, `ActorRefProvider.scala:612`).
  /// The `/temp` table holds the address weakly; holding it here instead
  /// leaves no cycle, since nothing the address reaches holds the handle.
  address: Option<ActorRef>,
  /// The asked actor's system tables, held weakly as a fallback dispatcher for
  /// timeout deliveries to recipients without their own system tables.
  asked_system: Option<Weak<SharedTables>>,
}

impl AskHandle {
  /// The handle on an ask whose recipient had already been terminated: the
  /// ask failed at once with `cause`, as Pekko's `internalAsk` returns a failed
  /// future for an `isTerminated` recipient.
  pub(crate) fn recipient_terminated(cause: AskTimeoutException) -> Self {
    Self::settled(AskOutcome::TimedOut(cause))
  }

  /// The handle on an ask that failed with `cause` and sent nothing.
  pub(crate) fn not_sent(cause: Arc<dyn Error + Send + Sync>) -> Self {
    Self::settled(AskOutcome::Failed { cause, received_at: now() })
  }

  /// The handle on an ask whose deadline the terminated system's stopped
  /// scheduler refused, which sent nothing and failed with `cause`.
  pub(crate) fn refused(cause: ScheduleError) -> Self {
    Self::not_sent(Arc::new(cause))
  }

  /// The handle on an ask that has its result already, with no reply address
  /// and so no watcher.
  fn settled(outcome: AskOutcome) -> Self {
    let mut state = AskState::new(AskDeadline::Unspecified, AskTimer::LINKED);
    state.lifecycle = AskLifecycle::settled(match &outcome {
      | AskOutcome::Reply { .. } => AskOutcomeKind::Replied,
      | AskOutcome::Failed { .. } => AskOutcomeKind::Failed,
      | AskOutcome::TimedOut(_) => AskOutcomeKind::TimedOut,
    });
    state.outcome = Some(outcome);
    state.awaiter = AskAwaiter::Settled;
    Self { slot: Arc::new(new_slot(state)), reply: None, wait_drivers: None, address: None, asked_system: None }
  }

  fn expire_if_due(&self) {
    if let Some(reply) = &self.reply {
      expire_if_due(reply);
    }
  }

  /// Names `message_type` as the question's type in the failure the ask
  /// expires with, once the question has been built from the reply address,
  /// as Pekko sets `PromiseActorRef.messageClassName` after `messageFactory`
  /// (`AskSupport.scala` L412-413). A deadline that passed while the question
  /// was built keeps its unnamed failure, as Pekko's timeout reads the class
  /// name when it fires (L728-735).
  pub(crate) fn name_question(
    &self,
    target: &dyn fmt::Display,
    timeout: Timeout,
    message_type: &str,
    sender: Option<&ActorRef>,
  ) {
    let named = AskTimeoutException::timed_out(target, timeout.duration(), message_type, sender);
    let replaced = self.slot.with(|state| {
      let now = state.now();
      match &mut state.deadline {
        | AskDeadline::At(deadline, cause) if now < *deadline => Some(mem::replace(cause, named)),
        | AskDeadline::At(..) | AskDeadline::Unspecified | AskDeadline::BeyondClockRange | AskDeadline::Discarded => {
          None
        },
      }
    });
    drop(replaced);
  }

  /// Returns whether the ask has completed with a reply, a failure, or a
  /// timeout.
  pub(crate) fn is_completed(&self) -> bool {
    self.expire_if_due();
    self.slot.with(|state| state.lifecycle.is_completed())
  }

  /// Waits for a reply, at most `max`, and tells the ask's deadline from the
  /// wait's limit. A wait of a context attached to the recipient's system
  /// drives that system; another sleeps on the host's signal until the reply
  /// or the limit.
  pub(crate) fn try_await_result(&self, max: Duration) -> Result<Message, AskFailure> {
    let limit = WaitDeadline::after(max);
    let outer = limit.reading();
    if let Some(wait_drivers) = &self.wait_drivers {
      wait_drivers.drive_until(limit, || self.is_completed());
    }
    let sleeper = execution_host().new_wait_signal().map(|signal| Arc::new(SignalWaker::new(signal)));
    let waker = sleeper.as_ref().map_or_else(|| Waker::noop().clone(), |sleeper| Waker::from(Arc::clone(sleeper)));
    loop {
      self.expire_if_due();
      // `Break(Ok(..))` is the answer, `Break(Err(cause))` a deadline that
      // passed before the wait's limit, and `Continue(sleep)` the next sleep.
      let step = self.slot.with(|state| {
        if let Some(result) = state.result_for_wait(outer) {
          state.forget(&waker);
          return ControlFlow::Break(Ok(result));
        }
        if limit.passed() {
          state.forget(&waker);
          // Another thread may be ending the ask as timed out and not have
          // recorded it yet; a deadline before this wait's limit still decides.
          let due = state.due().filter(|_| state.deadline.instant().is_some_and(|deadline| deadline <= outer));
          return match due {
            | Some(cause) => ControlFlow::Break(Err(cause)),
            | None => ControlFlow::Break(Ok(Err(AskFailure::WaitTimedOut))),
          };
        }
        state.register(&waker);
        ControlFlow::Continue(WaitDeadline::At(state.wait_deadline(outer)))
      });
      match step {
        | ControlFlow::Break(Ok(result)) => return result,
        | ControlFlow::Break(Err(cause)) => {
          // End the ask before answering that it timed out, so that its reply
          // address leaves `/temp` and its holds now, not at the next look.
          self.expire_if_due();
          return self.slot.with(|state| state.result_for_wait(outer)).unwrap_or(Err(AskFailure::AskTimedOut(cause)));
        },
        | ControlFlow::Continue(sleep) => sleep.pause(sleeper.as_ref().map(|sleeper| sleeper.signal()), Duration::MAX),
      }
    }
  }

  /// Polls the ask for its final outcome for the task `waker` wakes: the
  /// reply, the failure, or the timeout once its deadline has passed. A
  /// pending ask keeps `waker`, in place of the one its last poll left, and
  /// wakes it once when it settles; its deadline is armed, so that it expires
  /// with nobody else looking at it. Waits for no limit and drives no system.
  pub(crate) fn poll_result(&self, waker: &Waker) -> Poll<Result<Message, AskFailure>> {
    self.expire_if_due();
    let waker = waker.clone();
    let (poll, released) = self.slot.with(|state| state.poll_awaiter(waker));
    drop(released);
    if poll.is_pending() {
      if let Some(reply) = &self.reply {
        arm_deadline(reply, self.address.as_ref());
      }
    }
    poll
  }

  /// Lets go of the waker the last poll left, when the future that polled
  /// the ask is dropped. The ask itself goes on.
  pub(crate) fn release_awaiter(&self) {
    let released = self.slot.with(AskState::release_awaiter);
    drop(released);
  }

  /// Hands `settle` the ask's final outcome as soon as it settles: with the
  /// reply or failure when one arrives, or with the timeout at the deadline,
  /// which the deadline timer enforces even when nobody reads the ask. A
  /// settled ask stops that timer. Mirrors a callback on the future of Pekko's
  /// `PromiseActorRef`, whose scheduled timeout is cancelled on completion
  /// (`AskSupport.scala:728-744`, `PromiseActorRef.apply`).
  pub(crate) fn on_settle(&self, settle: AskSettle) {
    let (settled, replaced) = self.slot.with(|state| match state.final_result() {
      | Some(result) => (Some((settle, result)), None),
      | None => (None, state.on_settle.replace(settle)),
    });
    // A callback registered before is dropped here, after the lock is released.
    drop(replaced);
    match settled {
      | Some((settle, result)) => settle(result),
      | None => {
        if let Some(reply) = &self.reply {
          arm_deadline(reply, self.address.as_ref());
        }
      },
    }
  }

  /// Sends the result to `recipient` once the ask has one, from no sender,
  /// and arms the deadline that fails a pending one.
  pub(crate) fn pipe_to(&self, recipient: ActorRef) {
    let sender = recipient.no_sender();
    self.expire_if_due();
    let piped = self.slot.with(|state| state.pipe(recipient.clone(), sender.clone()));
    match piped {
      | Piped::Settled(message) => recipient.tell(message, sender),
      | Piped::SettledTimeout(message) => {
        let target = recipient.clone();
        dispatch_on_target(&target, self.asked_system.as_ref(), move || {
          recipient.tell(message, sender);
        });
      },
      | Piped::Queued => {
        if let Some(reply) = &self.reply {
          arm_deadline(reply, self.address.as_ref());
        }
      },
    }
  }
}

impl ActorRef {
  /// Sends a question through `send`, with a temporary reply handle as its
  /// sender, and returns the protocol's handle on the reply. `timer` keeps the
  /// deadline of the handle's watchers.
  ///
  /// The handle is named `<prefix>$<n>` below `/temp`, as Pekko's
  /// `provider.tempPath(refPathPrefix)` names a `PromiseActorRef`.
  ///
  /// A question with a deadline to a system that has terminated is not sent,
  /// and the handle is [`AskHandle::refused`]: the `scheduleOnce` in Pekko's
  /// `PromiseActorRef.apply` throws on the system's stopped scheduler before
  /// the question is sent (`AskSupport.scala` L728,
  /// `LightArrayRevolverScheduler.scala` L225-238). A system whose tables
  /// have been released is not found, so its question is sent as to a live
  /// one.
  pub(crate) fn start_ask_with(
    &self,
    prefix: &str,
    deadline: AskDeadline,
    timer: AskTimer,
    send: impl FnOnce(ActorRef),
  ) -> AskHandle {
    self.start_ask_returning(prefix, deadline, timer, send).0
  }

  /// Does what [`Self::start_ask_with`] does, and also returns what `send`
  /// returns, or `None` for a refused question, for which `send` is not
  /// called.
  pub(crate) fn start_ask_returning<R>(
    &self,
    prefix: &str,
    deadline: AskDeadline,
    timer: AskTimer,
    send: impl FnOnce(ActorRef) -> R,
  ) -> (AskHandle, Option<R>) {
    let slot = Arc::new(new_slot(AskState::new(deadline, timer)));
    let asked_system = self.system_tables().map(|tables| Arc::downgrade(&tables));
    let reply = Arc::new(TemporaryReply::new(AskSink { slot: slot.clone(), asked_system: asked_system.clone() }));
    // The dead letters of the asked actor's system, where Pekko's
    // `PromiseActorRef.!` sends what reaches the address once its promise is
    // complete (`pattern/AskSupport.scala` L615-630, `provider.deadLetters`).
    let dead_letters = self.system_tables().map(|system| system.dead_letters());
    let handler = {
      let reply = reply.clone();
      let dead_letters = dead_letters.clone();
      move |sender: &ActorRef, message: Message| {
        // `AskSink::deliver` checks the deadline under the reply lock, so a
        // reply that discovers a passed deadline finishes the ask as timed out
        // and returns `Ok(())` without publishing a dead letter. Only a message
        // that finds the ask already ended while the address is still open goes
        // to dead letters as it is (`alreadyCompleted`, L626-628).
        if let Err(ReplyOutcome::Reply(message)) = reply.try_finish(ReplyOutcome::Reply(message)) {
          if let Some(dead_letters) = &dead_letters {
            dead_letters.send_message(message, sender.clone());
          }
        }
      }
    };
    let name = format!("{prefix}${}", NEXT_REPLIER.fetch_add(1, Ordering::Relaxed));
    let root = self.path().root().clone();
    let path = Arc::new(ActorPath::from_root(root).with_child("temp").with_child(&name));
    // Once the ask has ended its address is closed, and a message to it goes
    // to dead letters naming the address, as a message to a stopped
    // `PromiseActorRef` does (L616-618).
    let fn_boundary = Arc::new(match dead_letters {
      | Some(dead_letters) => FunctionBoundary::new_naming_recipient(Arc::new(handler), dead_letters),
      | None => FunctionBoundary::new(Arc::new(handler)),
    });
    let route_reply = reply.clone();
    let system_route: SystemRoute = Arc::new(move |message, recipient| match message {
      | SystemMessage::Terminate => {
        expire_if_due(&route_reply);
        route_reply.stop();
      },
      | SystemMessage::Watch { .. } => {
        expire_if_due(&route_reply);
        let address = recipient.clone();
        TemporaryReply::route_system_message(Some(&*route_reply), message, recipient);
        arm_deadline(&route_reply, Some(&address));
      },
      | message => TemporaryReply::route_system_message(Some(&*route_reply), message, recipient),
    });
    let replaced = slot.with(|state| state.boundary.replace(Arc::downgrade(&fn_boundary)));
    drop(replaced);
    // The deadline rides on the scheduler of the asked actor's system, as
    // Pekko's `PromiseActorRef.apply` takes the scheduler of the recipient's
    // provider (`AskSupport.scala` L379, L725), so it ends with that system.
    if slot.with(|state| !matches!(state.deadline, AskDeadline::Unspecified)) {
      if let Some(system) = self.system_tables() {
        let deadline = Box::new(AskDeadlineWithSystem(Arc::downgrade(&reply)));
        if let Err(cause) = system.register_system_bound_deadline(deadline) {
          return (AskHandle::refused(cause), None);
        }
      }
    }
    let replier = ActorRef::for_temporary_reply(next_actor_id(), path, fn_boundary, system_route);
    // Registered under `/temp` of the asked actor's system, so that a
    // selection of the address reaches it, as `PromiseActorRef` registers with
    // the provider of the asked actor (`pattern/AskSupport.scala` L598-599).
    if let Some(tree) = self.actor_tree() {
      let temp = TempActorRegistration::register(&tree, name, &replier);
      let replaced = slot.with(|state| state.temp.replace(temp));
      drop(replaced);
    }
    let wait_drivers = self.wait_drivers();
    let address = replier.clone();
    let unwind = StopOnUnwind::new(replier.clone());
    let sent = send(replier);
    unwind.disarm();
    (AskHandle { slot, reply: Some(reply), wait_drivers, address: Some(address), asked_system }, Some(sent))
  }
}
