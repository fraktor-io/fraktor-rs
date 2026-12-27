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

//! The protocol of an `ask`: the reply slot, the scheduler-backed deadline,
//! the temporary reply handle and its watchers, and the optional blocking wait
//! (#2475).
//!
//! Matches Apache Pekko's `PromiseActorRef.apply` (`AskSupport.scala:725-747`):
//! - The deadline is reserved with `scheduleOnce` on the scheduler of the
//!   recipient's system using `InlineTaskExecutor` (`ExecutionContext.parasitic`).
//! - Only that scheduled task ends the ask with a timeout; looking at the
//!   future (`is_completed`, blocking waits, `.await`, `pipe_to`, or watching
//!   the reply address) never expires the ask.
//! - Closing the scheduler drops unrun timeout tasks
//!   (`LightArrayRevolverScheduler.scala:188-210`), leaving pending asks open
//!   until a reply or a stop.
//! - A reply, stop, or cancellation cancels the scheduled `Cancellable`.

use alloc::boxed::Box;
use alloc::format;
use alloc::vec::Vec;
use core::error::Error;
use core::fmt;
use core::mem;
#[cfg(feature = "blocking-api")]
use core::ops::ControlFlow;
use core::task::{Poll, Waker};
use core::time::Duration;

use fraktor_actor_kernel_domain::pattern::{
  AskAwaiter, AskCompletionAction, AskLifecycle, AskOutcomeKind, AskPipeDelivery, AwaiterPoll,
};
#[cfg(feature = "blocking-api")]
use fraktor_actor_port::execution_host;
use fraktor_actor_port::sync::LockFactory;
use portable_atomic::Ordering;

use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_ref::{next_actor_id, ActorRef, SystemRoute};
#[cfg(feature = "blocking-api")]
use crate::kernel::actor::actor_system::blocking::{SignalWaker, WaitDeadline, WaitDrivers};
use crate::kernel::actor::error::ActorKilledError;
use crate::kernel::actor::scheduler::{
  FnSchedulerTask, InlineTaskExecutor, ScheduleError, SchedulerTask, TaskExecutor,
};
use crate::kernel::actor::Status;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::execution_context::submit;
use crate::kernel::execution_host::ignore_unwind;
use crate::kernel::executor::{guardian::TempActorRegistration, FunctionBoundary, ShardBoundary, SharedTables};
use crate::kernel::message::Message;
use crate::kernel::pattern::temporary_reply::{ReplyOutcome, ReplySink, ReplyWatchers, TemporaryReply};
use crate::kernel::pattern::UnsupportedRecipientError;
use crate::kernel::routing::AskTimeoutError;
use crate::kernel::sync::{Arc, LockCell, SharedU64, SpinLockFactory, Weak};
use crate::kernel::timing::timeout::Timeout;

#[cfg(all(test, feature = "blocking-api"))]
#[path = "ask_protocol_test.rs"]
mod tests;

/// Stops a scheduled timeout task that has not run yet.
pub(crate) type TimerCancel = Box<dyn FnOnce() + Send>;

/// Why a wait for an ask's reply returned none.
#[derive(Clone)]
pub(crate) enum AskFailure {
  /// The ask expired without a reply, or its recipient had already been
  /// terminated, and its result is final.
  AskTimedOut(AskTimeoutError),
  /// This wait expired. The ask retains its own result.
  #[cfg(feature = "blocking-api")]
  WaitTimedOut,
  /// The ask completed with a failure.
  Failed(Arc<dyn Error + Send + Sync>),
}

/// The counter that names each temporary reply handle apart from the next.
static NEXT_REPLIER: SharedU64 = SharedU64::new(0);

/// The reply slot of one ask, under the kernel's lock.
type AskSlot = LockCell<AskState>;

fn new_slot(state: AskState) -> AskSlot {
  LockCell::new(SpinLockFactory.new_lock(), "AskHandle::slot", state)
}

/// The temporary reply address of one ask: it ends once, through
/// [`TemporaryReply::try_finish`], and hands its outcome to the reply slot.
/// The piped recipients and optional forwarded payload produced by the first
/// completion (only cloned when at least one piped recipient is waiting).
type CompletedAsk = (Vec<PipedRecipient>, Option<Message>);

/// Owns the ask deadline, its terminal result, and the recipients piped to
/// before it.
struct AskState {
  deadline: AskDeadline,
  lifecycle: AskLifecycle,
  outcome: Option<AskOutcome>,
  pending: Vec<PipedRecipient>,
  boundary: Option<Weak<FunctionBoundary>>,
  temp: Option<TempActorRegistration>,
  reservation: Option<TimerCancel>,
  wakers: Vec<Waker>,
  awaiter: AskAwaiter<Waker>,
  on_settle: Vec<AskSettle>,
  /// `true` while an [`AskFuture`] still owns the handle and may read
  /// `outcome` later. Cleared when the future drops or is consumed by
  /// `into_on_complete`, allowing the sole settle callback to take `outcome`
  /// by move without cloning its payload.
  future_alive: bool,
}

/// When an ask expires, and the failure it expires with.
#[derive(Clone)]
pub(crate) enum AskDeadline {
  Unspecified,
  /// The ask expires `timeout` after it starts on the asked system's scheduler,
  /// with `cause`.
  After {
    timeout: Duration,
    cause: AskTimeoutError,
  },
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
    let cause = AskTimeoutError::timed_out(target, timeout.duration(), message_type, sender);
    Self::After { timeout: timeout.duration(), cause }
  }

  fn timeout(&self) -> Option<Duration> {
    match self {
      | Self::After { timeout, .. } => Some(*timeout),
      | Self::Unspecified => None,
    }
  }
}

enum AskOutcome {
  Reply { message: Message },
  Failed { cause: Arc<dyn Error + Send + Sync> },
  TimedOut(AskTimeoutError),
}

struct PipedRecipient {
  recipient: ActorRef,
  sender: ActorRef,
}

impl AskState {
  fn new(deadline: AskDeadline) -> Self {
    Self {
      deadline,
      lifecycle: AskLifecycle::new(),
      outcome: None,
      pending: Vec::new(),
      boundary: None,
      temp: None,
      reservation: None,
      wakers: Vec::new(),
      awaiter: AskAwaiter::Idle,
      on_settle: Vec::new(),
      future_alive: true,
    }
  }

  fn final_result(&self) -> Option<Result<Message, AskFailure>> {
    Some(match self.outcome.as_ref()? {
      | AskOutcome::Reply { message } => Ok(message.clone()),
      | AskOutcome::Failed { cause } => Err(AskFailure::Failed(Arc::clone(cause))),
      | AskOutcome::TimedOut(cause) => Err(AskFailure::AskTimedOut(cause.clone())),
    })
  }

  /// Moves the settled outcome out of this slot once no [`AskFuture`] remains
  /// to inspect it later.
  fn take_final_result(&mut self) -> Option<Result<Message, AskFailure>> {
    Some(match self.outcome.take()? {
      | AskOutcome::Reply { message } => Ok(message),
      | AskOutcome::Failed { cause } => Err(AskFailure::Failed(cause)),
      | AskOutcome::TimedOut(cause) => Err(AskFailure::AskTimedOut(cause)),
    })
  }

  fn timeout_cause(&self) -> Option<AskTimeoutError> {
    if !self.lifecycle.can_expire() {
      return None;
    }
    match &self.deadline {
      | AskDeadline::After { cause, .. } => Some(cause.clone()),
      | AskDeadline::Unspecified => None,
    }
  }

  #[cfg(feature = "blocking-api")]
  fn register(&mut self, waker: &Waker) {
    if !self.wakers.iter().any(|registered| registered.will_wake(waker)) {
      self.wakers.push(waker.clone());
    }
  }

  #[cfg(feature = "blocking-api")]
  fn forget(&mut self, waker: &Waker) {
    self.wakers.retain(|registered| !registered.will_wake(waker));
  }

  fn take_wakers(&mut self) -> Vec<Waker> {
    let mut wakers = mem::take(&mut self.wakers);
    let (awaiter, waiting) = mem::replace(&mut self.awaiter, AskAwaiter::Idle).settle();
    self.awaiter = awaiter;
    wakers.extend(waiting);
    wakers
  }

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

  fn take_settles(&mut self) -> Option<(Vec<AskSettle>, Result<Message, AskFailure>)> {
    if self.on_settle.is_empty() {
      return None;
    }
    let result = if self.future_alive { self.final_result()? } else { self.take_final_result()? };
    Some((mem::take(&mut self.on_settle), result))
  }

  fn release_awaiter(&mut self) -> Option<Waker> {
    let (awaiter, released) = mem::replace(&mut self.awaiter, AskAwaiter::Idle).release();
    self.awaiter = awaiter;
    released
  }

  fn complete(&mut self, message: Message) -> Option<CompletedAsk> {
    let has_pending = !self.pending.is_empty();
    let (outcome, forwarded) = match message.downcast_ref::<Status>() {
      | Some(status) => match status.result() {
        | Ok(inner) => {
          drop(message);
          let forward = has_pending.then(|| inner.clone());
          (AskOutcome::Reply { message: inner }, forward)
        },
        | Err(cause) => {
          let forward = has_pending.then_some(message);
          (AskOutcome::Failed { cause }, forward)
        },
      },
      | None => {
        let forward = has_pending.then(|| message.clone());
        (AskOutcome::Reply { message }, forward)
      },
    };
    let flush = if matches!(outcome, AskOutcome::Failed { .. }) {
      matches!(self.lifecycle.fail_reply(), AskCompletionAction::FlushFailure)
    } else {
      matches!(self.lifecycle.reply(), AskCompletionAction::FlushReply)
    };
    if !flush {
      return None;
    }
    self.outcome = Some(outcome);
    Some((mem::take(&mut self.pending), forwarded))
  }

  fn time_out(&mut self, cause: AskTimeoutError) -> Option<CompletedAsk> {
    if !matches!(self.lifecycle.expire(), AskCompletionAction::FlushTimeout) {
      return None;
    }
    let forwarded = (!self.pending.is_empty()).then(|| timed_out_failure(&cause));
    self.outcome = Some(AskOutcome::TimedOut(cause));
    Some((mem::take(&mut self.pending), forwarded))
  }

  fn pipe(&mut self, recipient: ActorRef, sender: ActorRef) -> Piped {
    match (self.lifecycle.pipe(), self.outcome.as_ref()) {
      | (AskPipeDelivery::DeliverReply, Some(AskOutcome::Reply { message })) => Piped::Settled(message.clone()),
      | (AskPipeDelivery::DeliverFailure, Some(AskOutcome::Failed { cause })) => {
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

enum Piped {
  Settled(Message),
  SettledTimeout(Message),
  Queued,
}

fn timed_out_failure(cause: &AskTimeoutError) -> Message {
  Message::new(Status::failure(cause.clone()))
}

/// Dispatches `job` on the target's actor system default dispatcher
/// (`PipeToSupport.scala:31-36`), falling back to the asked actor's system
/// default dispatcher when `target` has no system tables (#2609).
///
/// Timeout deliveries (`always_async = true`) use `execution_context()` so
/// post-timeout `pipe_to` and timeout watcher notifications never block the
/// caller or scheduler thread even on a hand-driven boundary. Reply and
/// failure deliveries use `default_task_executor()`, dispatching on the
/// default dispatcher pool on threaded systems while running inline during
/// `run_until_idle()` on hand-driven systems.
fn dispatch_on_target(
  target: &ActorRef,
  fallback: Option<&Weak<SharedTables>>,
  always_async: bool,
  job: impl FnOnce() + Send + 'static,
) {
  let tables = target.system_tables().or_else(|| fallback.and_then(Weak::upgrade));
  match tables {
    | Some(tables) => {
      let executor = if always_async { tables.execution_context() } else { tables.default_task_executor() };
      if let Err(failure) = submit(&executor, Box::new(job)) {
        failure.report_to(&executor);
      }
    },
    | None => ignore_unwind(job),
  }
}

struct AskSink {
  slot: Arc<AskSlot>,
  asked_system: Option<Weak<SharedTables>>,
}

type SettledAsk = (
  bool,
  CompletedAsk,
  Option<Weak<FunctionBoundary>>,
  Option<TempActorRegistration>,
  Option<TimerCancel>,
  Vec<Waker>,
  Option<(Vec<AskSettle>, Result<Message, AskFailure>)>,
);

impl AskSink {
  fn timeout_cause(&self) -> Option<AskTimeoutError> {
    self.slot.with(|state| state.timeout_cause())
  }

  fn finish_delivery(&self, settled: SettledAsk, watchers: ReplyWatchers) {
    let (timed_out, (pending, forwarded), boundary, temp, reservation, wakers, settles) = settled;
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
    if let Some(temp) = temp {
      temp.release();
    }
    if let Some(cancel) = reservation {
      cancel();
    }
    wake_all(wakers);
    if timed_out {
      for (watchee, watcher) in async_watchers {
        let target = watcher.clone();
        dispatch_on_target(&target, self.asked_system.as_ref(), true, move || {
          watchee.notify_temporary_reply_termination(&watcher);
        });
      }
    } else {
      TemporaryReply::<Self>::notify_watchers(sync_watchers, |notice| self.guard(notice));
    }
    if let Some(forwarded) = forwarded {
      for PipedRecipient { recipient, sender } in pending {
        let message = forwarded.clone();
        let target = recipient.clone();
        dispatch_on_target(&target, self.asked_system.as_ref(), timed_out, move || {
          recipient.tell(message, sender);
        });
      }
    }
    run_settles(settles);
  }
}

impl ReplySink for AskSink {
  fn deliver(&self, outcome: ReplyOutcome, watchers: ReplyWatchers) {
    let mut watchers = Some(watchers);
    drop(self.try_deliver(outcome, &mut || watchers.take()));
  }

  fn try_deliver(
    &self,
    outcome: ReplyOutcome,
    take_watchers: &mut dyn FnMut() -> Option<ReplyWatchers>,
  ) -> Result<(), ReplyOutcome> {
    let settled = self.slot.with(|state| {
      let timed_out = matches!(outcome, ReplyOutcome::TimedOut(_));
      let completed = match outcome {
        | ReplyOutcome::Reply(message) => {
          if state.lifecycle.is_completed() {
            return Err(ReplyOutcome::Reply(message));
          }
          state.complete(message).expect("pending ask accepts reply")
        },
        // Pekko's PromiseActorRef.stop completes the ask with
        // ActorKilledException("Stopped") (`pattern/AskSupport.scala` L711).
        | ReplyOutcome::Stopped => {
          if state.lifecycle.is_completed() {
            return Err(ReplyOutcome::Stopped);
          }
          state
            .complete(Message::new(Status::failure(ActorKilledError::new("Stopped"))))
            .expect("pending ask accepts stop")
        },
        | ReplyOutcome::TimedOut(cause) => {
          if !state.lifecycle.can_expire() {
            return Err(ReplyOutcome::TimedOut(cause));
          }
          state.time_out(cause).expect("expirable ask accepts timeout")
        },
      };
      Ok((
        timed_out,
        completed,
        state.boundary.take(),
        state.temp.take(),
        state.reservation.take(),
        state.take_wakers(),
        state.take_settles(),
      ))
    })?;
    let watchers = take_watchers().unwrap_or_default();
    self.finish_delivery(settled, watchers);
    Ok(())
  }

  fn guard(&self, notice: &mut dyn FnMut()) {
    ignore_unwind(notice);
  }
}

fn keep_temp(slot: &AskSlot, temp: Option<TempActorRegistration>) {
  let released = slot.with(|state| {
    if state.lifecycle.is_completed() {
      return temp;
    }
    mem::replace(&mut state.temp, temp)
  });
  if let Some(temp) = released {
    temp.release();
  }
}

fn keep_reservation(slot: &AskSlot, reservation: TimerCancel) {
  let cancel = slot.with(|state| {
    if state.lifecycle.is_completed() {
      return Some(reservation);
    }
    state.reservation.replace(reservation)
  });
  if let Some(cancel) = cancel {
    cancel();
  }
}

fn wake_all(wakers: Vec<Waker>) {
  for waker in wakers {
    ignore_unwind(|| waker.wake());
  }
}

fn run_settles(settles: Option<(Vec<AskSettle>, Result<Message, AskFailure>)>) {
  let Some((mut settles, result)) = settles else {
    return;
  };
  let Some(last) = settles.pop() else {
    return;
  };
  for settle in settles {
    run_settle(settle, result.clone());
  }
  run_settle(last, result);
}

fn run_settle(settle: AskSettle, result: Result<Message, AskFailure>) {
  ignore_unwind(|| settle(result));
}

/// What runs with an ask's final outcome once it settles.
pub(crate) type AskSettle = Box<dyn FnOnce(Result<Message, AskFailure>) + Send>;

/// The protocol's handle on one ask, which `AskFuture` wraps.
pub(crate) struct AskHandle {
  slot: Arc<AskSlot>,
  #[cfg(feature = "blocking-api")]
  wait_drivers: Option<Arc<WaitDrivers>>,
  _address: Option<ActorRef>,
  asked_system: Option<Weak<SharedTables>>,
}

impl AskHandle {
  pub(crate) fn recipient_terminated(cause: AskTimeoutError) -> Self {
    Self::settled(AskOutcome::TimedOut(cause))
  }

  pub(crate) fn not_sent(cause: Arc<dyn Error + Send + Sync>) -> Self {
    Self::settled(AskOutcome::Failed { cause })
  }

  pub(crate) fn refused(cause: ScheduleError) -> Self {
    Self::not_sent(Arc::new(cause))
  }

  fn settled(outcome: AskOutcome) -> Self {
    let mut state = AskState::new(AskDeadline::Unspecified);
    state.lifecycle = AskLifecycle::settled(match &outcome {
      | AskOutcome::Reply { .. } => AskOutcomeKind::Replied,
      | AskOutcome::Failed { .. } => AskOutcomeKind::Failed,
      | AskOutcome::TimedOut(_) => AskOutcomeKind::TimedOut,
    });
    state.outcome = Some(outcome);
    state.awaiter = AskAwaiter::Settled;
    Self {
      slot: Arc::new(new_slot(state)),
      #[cfg(feature = "blocking-api")]
      wait_drivers: None,
      _address: None,
      asked_system: None,
    }
  }

  pub(crate) fn name_question(
    &self,
    target: &dyn fmt::Display,
    timeout: Timeout,
    message_type: &str,
    sender: Option<&ActorRef>,
  ) {
    let named = AskTimeoutError::timed_out(target, timeout.duration(), message_type, sender);
    let replaced = self.slot.with(|state| {
      if state.lifecycle.is_completed() {
        return None;
      }
      match &mut state.deadline {
        | AskDeadline::After { cause, .. } => Some(mem::replace(cause, named)),
        | AskDeadline::Unspecified => None,
      }
    });
    drop(replaced);
  }

  /// Returns whether the ask has completed with a reply, a failure, or a
  /// timeout. Looking at the ask never expires it (#2475).
  pub(crate) fn is_completed(&self) -> bool {
    self.slot.with(|state| state.lifecycle.is_completed())
  }

  #[cfg(feature = "blocking-api")]
  pub(crate) fn try_await_result(&self, max: Duration) -> Result<Message, AskFailure> {
    self.try_await_until(WaitDeadline::after(max))
  }

  /// Waits for a reply until `limit` on the host's wait clock without ever
  /// expiring the ask itself (#2475).
  #[cfg(feature = "blocking-api")]
  pub(crate) fn try_await_until(&self, limit: WaitDeadline) -> Result<Message, AskFailure> {
    if let Some(result) = self.slot.with(|state| state.final_result()) {
      return result;
    }
    if let Some(wait_drivers) = &self.wait_drivers {
      wait_drivers.drive_until(limit, || self.is_completed());
      if limit.passed() {
        return Err(AskFailure::WaitTimedOut);
      }
    }
    let sleeper = execution_host().new_wait_signal().map(|signal| Arc::new(SignalWaker::new(signal)));
    let waker = sleeper.as_ref().map_or_else(|| Waker::noop().clone(), |sleeper| Waker::from(Arc::clone(sleeper)));
    loop {
      let step = self.slot.with(|state| {
        if let Some(result) = state.final_result() {
          state.forget(&waker);
          return ControlFlow::Break(result);
        }
        if limit.passed() {
          state.forget(&waker);
          return ControlFlow::Break(Err(AskFailure::WaitTimedOut));
        }
        state.register(&waker);
        ControlFlow::Continue(limit)
      });
      match step {
        | ControlFlow::Break(result) => return result,
        | ControlFlow::Continue(sleep) => sleep.pause(sleeper.as_ref().map(|sleeper| sleeper.signal()), Duration::MAX),
      }
    }
  }

  pub(crate) fn poll_result(&self, waker: &Waker) -> Poll<Result<Message, AskFailure>> {
    let waker = waker.clone();
    let (poll, released) = self.slot.with(|state| state.poll_awaiter(waker));
    drop(released);
    poll
  }

  pub(crate) fn release_awaiter(&self) {
    let (released, dropped_outcome) = self.slot.with(|state| {
      state.future_alive = false;
      let released = state.release_awaiter();
      let dropped_outcome = if state.on_settle.is_empty() { state.outcome.take() } else { None };
      (released, dropped_outcome)
    });
    drop(released);
    drop(dropped_outcome);
  }

  pub(crate) fn on_settle(&self, settle: AskSettle) {
    let settled = self.slot.with(|state| {
      let Some(result) = state.final_result() else {
        state.on_settle.push(settle);
        return None;
      };
      Some((settle, result))
    });
    if let Some((settle, result)) = settled {
      run_settle(settle, result);
    }
  }

  /// Hands `settle` the ask's final outcome while releasing future ownership so
  /// the callback receives the reply payload by move without retaining a clone
  /// in `AskState::outcome`.
  pub(crate) fn on_settle_once(&self, settle: AskSettle) {
    let settled = self.slot.with(|state| {
      state.future_alive = false;
      let Some(result) = state.take_final_result() else {
        state.on_settle.push(settle);
        return None;
      };
      Some((settle, result))
    });
    if let Some((settle, result)) = settled {
      run_settle(settle, result);
    }
  }

  /// Sends the result to `recipient` once the ask has one, from no sender,
  /// dispatched on `recipient`'s system dispatcher (#2609).
  pub(crate) fn pipe_to(&self, recipient: ActorRef) {
    let sender = recipient.no_sender();
    let piped = self.slot.with(|state| state.pipe(recipient.clone(), sender.clone()));
    match piped {
      | Piped::Settled(message) => {
        let target = recipient.clone();
        dispatch_on_target(&target, self.asked_system.as_ref(), false, move || {
          recipient.tell(message, sender);
        });
      },
      | Piped::SettledTimeout(message) => {
        let target = recipient.clone();
        dispatch_on_target(&target, self.asked_system.as_ref(), true, move || {
          recipient.tell(message, sender);
        });
      },
      | Piped::Queued => {},
    }
  }
}

impl ActorRef {
  /// Sends a question through `send`, with a temporary reply handle as its
  /// sender, and returns the protocol's handle on the reply.
  pub(crate) fn start_ask_with(&self, prefix: &str, deadline: AskDeadline, send: impl FnOnce(ActorRef)) -> AskHandle {
    self.start_ask_returning(prefix, deadline, send).0
  }

  /// Reserves the deadline on the asked system's scheduler before calling
  /// `send`, matching Pekko's `PromiseActorRef.apply` (`AskSupport.scala:725-747`).
  ///
  /// Does not eagerly stop the reply address if `send` unwinds (`AskSupport.scala:411-415, 489-494`).
  pub(crate) fn start_ask_returning<R>(
    &self,
    prefix: &str,
    deadline: AskDeadline,
    send: impl FnOnce(ActorRef) -> R,
  ) -> (AskHandle, Option<R>) {
    let timeout = deadline.timeout();
    let system_tables = self.system_tables();
    if timeout.is_some() && system_tables.is_none() {
      let cause = UnsupportedRecipientError::new(self);
      return (AskHandle::not_sent(Arc::new(cause)), None);
    }
    let slot = Arc::new(new_slot(AskState::new(deadline)));
    let asked_system = system_tables.as_ref().map(Arc::downgrade);
    let reply = Arc::new(TemporaryReply::new(AskSink { slot: slot.clone(), asked_system: asked_system.clone() }));
    let dead_letters = system_tables.as_ref().map(|system| system.dead_letters());
    let handler = {
      let reply = reply.clone();
      let dead_letters = dead_letters.clone();
      move |sender: &ActorRef, message: Message| {
        if let Err(ReplyOutcome::Reply(message)) = reply.try_finish(ReplyOutcome::Reply(message)) {
          if let Some(dead_letters) = &dead_letters {
            dead_letters.send_message(message, sender.clone());
          }
        }
      }
    };
    let name = format!("{prefix}${}", NEXT_REPLIER.fetch_add(1, Ordering::Relaxed));
    // The reply comes to the system that asks, so the address is not that of a remote target
    // (`provider.tempPath`, `AskSupport.scala:598`).
    let root = match &system_tables {
      | Some(system) if !self.is_local() => RootActorPath::new(system.root_address()),
      | _ => self.path().root().clone(),
    };
    let path = ActorPath::from_root(root).with_child("temp").with_child(&name);
    let fn_boundary = Arc::new(match dead_letters {
      | Some(dead_letters) => FunctionBoundary::new_naming_recipient(Arc::new(handler), dead_letters),
      | None => FunctionBoundary::new(Arc::new(handler)),
    });
    let route_reply = reply.clone();
    let system_route: SystemRoute = Arc::new(move |message, recipient| match message {
      | SystemMessage::Terminate => {
        route_reply.stop();
      },
      | message => TemporaryReply::route_system_message(Some(&*route_reply), message, recipient),
    });
    let replaced = slot.with(|state| state.boundary.replace(Arc::downgrade(&fn_boundary)));
    drop(replaced);

    let replier = ActorRef::for_temporary_reply(next_actor_id(), path, fn_boundary, system_route);

    if let Some(timeout) = timeout {
      let system = system_tables.as_ref().expect("validated system_tables for timed ask");
      let scheduler = system.scheduler();
      let reply_for_task = Arc::clone(&reply);
      let address_for_task = replier.clone();
      let task: Arc<dyn SchedulerTask> = Arc::from(Box::new(FnSchedulerTask::new(move || {
        let _keep = &address_for_task;
        if let Some(cause) = reply_for_task.sink().timeout_cause() {
          drop(reply_for_task.try_finish(ReplyOutcome::TimedOut(cause)));
        }
      })) as Box<dyn SchedulerTask>);
      let executor: Arc<dyn TaskExecutor> = Arc::from(Box::new(InlineTaskExecutor::new()) as Box<dyn TaskExecutor>);
      match scheduler.schedule_once(timeout, task, executor) {
        | Ok(cancellable) => {
          keep_reservation(
            &slot,
            Box::new(move || {
              let _cancelled = cancellable.cancel();
            }),
          );
        },
        | Err(cause) => {
          return (AskHandle::refused(cause), None);
        },
      }
    }

    if !slot.with(|state| state.lifecycle.is_completed()) {
      let temp = self.actor_tree().map(|tree| TempActorRegistration::register(&tree, name, &replier));
      keep_temp(&slot, temp);
    }

    #[cfg(feature = "blocking-api")]
    let wait_drivers = self.wait_drivers();
    let address = replier.clone();
    let sent = send(replier);
    (
      AskHandle {
        slot,
        #[cfg(feature = "blocking-api")]
        wait_drivers,
        _address: Some(address),
        asked_system,
      },
      Some(sent),
    )
  }
}
