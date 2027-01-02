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

//! `Flow.ask` (`Flow.scala:1482-1535`, `Ops.scala:1355-1495`, `Ops.scala:1609-1637`).

use alloc::{boxed::Box, collections::VecDeque, format, vec};
use core::{
  any::{type_name, Any},
  future::Future,
  marker::PhantomData,
  mem,
  pin::Pin,
  task::{Context, Poll, Waker},
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, Terminated},
  message::Message,
  pattern::{AskError, AskFuture},
  timing::timeout::Timeout,
  UserValue,
};
use fraktor_stream_domain::{
  actor_interop::{AskReplyOutcome, WatchedStageKind},
  async_slots::{DirectiveCache, HeadSlot, InFlightBudget, MapAsyncParallelism, OrderedEmitDecision},
  supervision::SupervisionDirective,
};

use crate::kernel::{
  attributes::SupervisionStrategyAttribute,
  buffer::{release, release_each},
  error::{StreamError, WatchedActorTerminatedError},
  operators::{FlowStage, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{callback::AsyncCallback, CreateContext, InHandler, OutHandler, StageContext, StageLogic, WakeGate},
  stage_actor::StageActorReceive,
  supervision::SupervisionDecider,
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const LABEL: &str = "ask";
const DEFAULT_PARALLELISM: MapAsyncParallelism = match MapAsyncParallelism::validate(2) {
  | Ok(parallelism) => parallelism,
  | Err(_) => panic!("the default parallelism of ask is at least 1"),
};

struct AskHolder {
  id: u64,
  future: Option<AskFuture>,
  waker: Waker,
  gate: WakeGate,
  result: Option<Result<Message, StreamError>>,
  directive: DirectiveCache,
}

impl AskHolder {
  const fn slot(&self) -> HeadSlot {
    match &self.result {
      | None => HeadSlot::Pending,
      | Some(Ok(_)) => HeadSlot::Succeeded,
      | Some(Err(_)) => HeadSlot::Failed,
    }
  }
}

struct AskBuffer {
  holders: VecDeque<AskHolder>,
  budget: InFlightBudget,
  next_id: u64,
  upstream_done: bool,
}

impl AskBuffer {
  fn holder_mut(&mut self, id: u64) -> Option<&mut AskHolder> {
    let index = self.holders.binary_search_by_key(&id, |holder| holder.id).ok()?;
    self.holders.get_mut(index)
  }

  fn head(&self) -> HeadSlot {
    self.holders.front().map_or(HeadSlot::Empty, AskHolder::slot)
  }

  fn dequeue(&mut self) -> Option<AskHolder> {
    let holder = self.holders.pop_front();
    if holder.is_some() {
      self.budget = self.budget.release();
    }
    holder
  }
}

fn classify_ask_error(error: AskError) -> (AskReplyOutcome, StreamError) {
  match error {
    | AskError::AskTimedOut(cause) => (AskReplyOutcome::classify(false, true, false), StreamError::from_error(cause)),
    | AskError::Failed(cause) => (AskReplyOutcome::classify(true, false, false), StreamError::from_shared(cause)),
    | AskError::WaitTimedOut => {
      (AskReplyOutcome::classify(false, true, false), StreamError::from_message("ask wait limit expired"))
    },
  }
}

fn extract_reply<Out: Any + Send + Sync + Clone>(message: Message) -> Result<Out, StreamError> {
  let actual_type = message.payload_type_name();
  match message.try_into_inner::<Out>() {
    | Ok(value) => Ok(value),
    | Err(message) => {
      // A panic of the `Clone` unwinds through the message, whose drop may panic as well.
      let message = UserValue::new(message);
      let shared = message.downcast_ref::<Out>().cloned();
      drop(message);
      shared.ok_or_else(|| {
        StreamError::from_message(format!(
          "'Flow.ask' failed: expected response of type [{}], got [{actual_type}]",
          type_name::<Out>(),
        ))
      })
    },
  }
}

struct AskCore<Out> {
  buffer: Arc<LockCell<AskBuffer>>,
  decider: SupervisionDecider,
  _out: PhantomData<fn() -> Out>,
}

impl<Out: Any + Send + Sync + Clone + 'static> AskCore<Out> {
  fn decide_cached(
    &self,
    cache: DirectiveCache,
    error: StreamError,
  ) -> Result<(DirectiveCache, SupervisionDirective, StreamError), StreamError> {
    let (fresh, error) =
      if cache.needs_evaluation() { self.decider.judge(error)? } else { (SupervisionDirective::Stop, error) };
    let (cache, directive) = cache.resolve(fresh);
    Ok((cache, directive, error))
  }

  fn directive_for(&self, id: u64, error: StreamError) -> Result<(SupervisionDirective, StreamError), StreamError> {
    let cache = self.buffer.with(|buffer| buffer.holder_mut(id).map(|holder| holder.directive)).unwrap_or_default();
    let (cache, directive, error) = self.decide_cached(cache, error)?;
    self.buffer.with(|buffer| {
      if let Some(holder) = buffer.holder_mut(id) {
        holder.directive = cache;
      }
    });
    Ok((directive, error))
  }

  fn drop_holders(&self) {
    let drained = self.buffer.with(|buffer| {
      let mut out = VecDeque::new();
      mem::swap(&mut buffer.holders, &mut out);
      out
    });
    release_each(drained);
  }

  fn pull_if_needed(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let (empty, has_room) = self.buffer.with(|buffer| (buffer.holders.is_empty(), buffer.budget.has_room()));
    if cx.is_closed_in(IN) && empty {
      cx.complete_stage();
      Ok(())
    } else if has_room && !cx.has_been_pulled(IN) && !cx.is_closed_in(IN) {
      cx.pull(IN).map_err(StreamError::from_protocol)
    } else {
      Ok(())
    }
  }

  fn push_next_if_possible(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    loop {
      let head = self.buffer.with(|buffer| buffer.head());
      match OrderedEmitDecision::decide(head, cx.is_available_out(OUT)) {
        | OrderedEmitDecision::PullIfNeeded => return self.pull_if_needed(cx),
        | OrderedEmitDecision::Wait => return Ok(()),
        | OrderedEmitDecision::Emit => {
          let Some(holder) = self.buffer.with(AskBuffer::dequeue) else {
            return Ok(());
          };
          let AskHolder { result: Some(Ok(message)), directive, .. } = holder else {
            continue;
          };
          match extract_reply::<Out>(message) {
            | Ok(element) => {
              cx.push(OUT, element).map_err(StreamError::from_protocol)?;
              return self.pull_if_needed(cx);
            },
            | Err(error) => {
              let (_, directive, error) = self.decide_cached(directive, error)?;
              let stop = directive == SupervisionDirective::Stop;
              if !AskReplyOutcome::classify(false, false, false).skips_on_head(stop) {
                self.drop_holders();
                cx.fail_stage(error);
                return Ok(());
              }
              release(error);
            },
          }
        },
        | OrderedEmitDecision::Supervise => {
          let Some(holder) = self.buffer.with(AskBuffer::dequeue) else {
            return Ok(());
          };
          let AskHolder { result: Some(Err(error)), directive, .. } = holder else {
            continue;
          };
          let (_, directive, error) = self.decide_cached(directive, error)?;
          let stop = directive == SupervisionDirective::Stop;
          if !AskReplyOutcome::Failure.skips_on_head(stop) {
            self.drop_holders();
            cx.fail_stage(error);
            return Ok(());
          }
          release(error);
        },
      }
    }
  }

  fn on_future_wake(&self, cx: &mut StageContext<'_>, id: u64) -> Result<(), StreamError> {
    let taken = self.buffer.with(|buffer| {
      buffer
        .holder_mut(id)
        .and_then(|holder| holder.future.take().map(|future| (future, holder.waker.clone(), holder.gate.clone())))
    });
    let Some((mut future, waker, gate)) = taken else {
      return Ok(());
    };
    gate.reopen();
    let outcome = Pin::new(&mut future).poll(&mut Context::from_waker(&waker));
    let settled = match outcome {
      | Poll::Pending => {
        let mut pending = Some(future);
        self.buffer.with(|buffer| {
          if let Some(holder) = buffer.holder_mut(id) {
            holder.future = pending.take();
          }
        });
        drop(pending);
        return Ok(());
      },
      | Poll::Ready(result) => {
        drop(future);
        result
      },
    };
    let (reply_outcome, ready_result) = match settled {
      | Ok(message) => (AskReplyOutcome::Reply, Ok(message)),
      | Err(ask_error) => {
        let (kind, stream_err) = classify_ask_error(ask_error);
        (kind, Err(stream_err))
      },
    };
    let failure = ready_result.as_ref().err().cloned();
    let mut ready = Some(ready_result);
    self.buffer.with(|buffer| {
      if let Some(holder) = buffer.holder_mut(id) {
        holder.result = ready.take();
      }
    });
    drop(ready);
    if let Some(error) = failure {
      let (directive, error) = self.directive_for(id, error)?;
      if reply_outcome.fails_fast(directive == SupervisionDirective::Stop) {
        self.drop_holders();
        cx.fail_stage(error);
        return Ok(());
      }
      release(error);
    }
    self.push_next_if_possible(cx)
  }
}

struct AskInHandler<In, Out> {
  target: ActorRef,
  timeout: Timeout,
  core: Arc<AskCore<Out>>,
  callback: AsyncCallback<u64>,
  _in: PhantomData<fn(In)>,
}

impl<In: Any + Send + Sync + 'static, Out: Any + Send + Sync + Clone + 'static> AskInHandler<In, Out> {
  fn start(&self, cx: &mut StageContext<'_>, mut future: AskFuture) -> Result<(), StreamError> {
    let id = self.core.buffer.with(|buffer| {
      buffer.next_id += 1;
      buffer.next_id
    });
    let (waker, gate) = self.callback.waker(id);
    let polled = Pin::new(&mut future).poll(&mut Context::from_waker(&waker));
    let (future, reply_outcome, result) = match polled {
      | Poll::Pending => (Some(future), AskReplyOutcome::Reply, None),
      | Poll::Ready(Ok(message)) => {
        drop(future);
        (None, AskReplyOutcome::Reply, Some(Ok(message)))
      },
      | Poll::Ready(Err(ask_error)) => {
        drop(future);
        let (kind, stream_err) = classify_ask_error(ask_error);
        (None, kind, Some(Err(stream_err)))
      },
    };
    let failure = result.as_ref().and_then(|res| res.as_ref().err().cloned());
    let completed = result.is_some();
    let mut holder = Some(AskHolder { id, future, waker, gate, result, directive: DirectiveCache::new() });
    self.core.buffer.with(|buffer| {
      if let (Some(budget), Some(holder)) = (buffer.budget.take(), holder.take()) {
        buffer.budget = budget;
        buffer.holders.push_back(holder);
      }
    });
    drop(holder);
    if let Some(error) = failure {
      let (directive, error) = self.core.directive_for(id, error)?;
      if reply_outcome.fails_fast(directive == SupervisionDirective::Stop) {
        self.core.drop_holders();
        cx.fail_stage(error);
        return Ok(());
      }
      release(error);
    }
    if completed {
      self.core.push_next_if_possible(cx)
    } else {
      Ok(())
    }
  }
}

impl<In: Any + Send + Sync + 'static, Out: Any + Send + Sync + Clone + 'static> InHandler for AskInHandler<In, Out> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: In = cx.grab(IN)?;
    let future = self.target.ask_with_timeout(element, self.timeout);
    self.start(cx, future)?;
    if !cx.is_closed_out(OUT) {
      self.core.pull_if_needed(cx)?;
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let empty = self.core.buffer.with(|buffer| {
      buffer.upstream_done = true;
      buffer.holders.is_empty()
    });
    if let Some(actor) = cx.stage_actor() {
      actor.unwatch(&self.target);
    }
    if empty {
      cx.complete_stage();
    }
    Ok(())
  }
}

struct AskOutHandler<Out> {
  core: Arc<AskCore<Out>>,
}

impl<Out: Any + Send + Sync + Clone + 'static> OutHandler for AskOutHandler<Out> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.core.push_next_if_possible(cx)
  }
}

/// Sends each element to `target` using the ask pattern and emits typed replies in upstream order
/// (`Flow.ask`, `Flow.scala:1482-1535`).
///
/// Watches `target` until upstream finishes and fails with [`WatchedActorTerminatedError`] naming
/// `"ask()"` if `target` terminates beforehand. Respects `SupervisionStrategy` for ask failures,
/// timeouts, and reply type mismatches.
pub struct AskStage<In, Out> {
  parallelism: MapAsyncParallelism,
  target: ActorRef,
  timeout: Timeout,
  decider: SupervisionDecider,
  _types: PhantomData<fn(In) -> Out>,
}

impl<In, Out> Clone for AskStage<In, Out> {
  fn clone(&self) -> Self {
    Self {
      parallelism: self.parallelism,
      target: self.target.clone(),
      timeout: self.timeout,
      decider: self.decider.clone(),
      _types: PhantomData,
    }
  }
}

impl<In: Any + Send + Sync + 'static, Out: Any + Send + Sync + Clone + 'static> AskStage<In, Out> {
  /// Creates a reusable `Flow.ask(parallelism)(target)` stage (`Flow.scala:1517`).
  ///
  /// # Errors
  ///
  /// Returns [`IllegalArgumentError`](crate::kernel::io::IllegalArgumentError) when `parallelism < 1`
  /// (`Flow.scala:1520` builds `mapAsync(parallelism)`, `Ops.scala:1357`).
  pub fn new(parallelism: i32, target: ActorRef, timeout: Timeout) -> Result<Self, StreamError> {
    Ok(Self::with_parallelism(MapAsyncParallelism::validate(parallelism)?, target, timeout))
  }

  /// Creates a reusable `Flow.ask(target)` stage with default parallelism `2` (`Flow.scala:1485`).
  #[must_use]
  pub fn simple(target: ActorRef, timeout: Timeout) -> Self {
    Self::with_parallelism(DEFAULT_PARALLELISM, target, timeout)
  }

  fn with_parallelism(parallelism: MapAsyncParallelism, target: ActorRef, timeout: Timeout) -> Self {
    Self { parallelism, target, timeout, decider: SupervisionDecider::stopping(), _types: PhantomData }
  }

  /// Sets the supervision decider (`SupervisionStrategy` attribute).
  #[must_use]
  pub fn with_supervision_decider(mut self, decider: SupervisionDecider) -> Self {
    self.decider = decider;
    self
  }
}

impl<In: Any + Send + Sync + 'static, Out: Any + Send + Sync + Clone + 'static> TypedFlowStage for AskStage<In, Out> {
  type In = In;
  type Out = Out;
}

impl<In: Any + Send + Sync + 'static, Out: Any + Send + Sync + Clone + 'static> FlowStage for AskStage<In, Out> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let decider = cx
      .inherited()
      .get::<SupervisionStrategyAttribute>()
      .map_or_else(|| self.decider.clone(), |attr| attr.decider().clone());
    let buffer = Arc::new(LockCell::new(AskBuffer {
      holders: VecDeque::new(),
      budget: InFlightBudget::new(self.parallelism),
      next_id: 0,
      upstream_done: false,
    }));
    let core = Arc::new(AskCore::<Out> { buffer, decider, _out: PhantomData });
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label(LABEL);
    logic.set_attributes(cx.inherited());
    let callback_core = core.clone();
    let callback = logic.async_callback(move |cx, id: u64| callback_core.on_future_wake(cx, id));
    let target = self.target.clone();
    let start_core = core.clone();
    logic.set_pre_start(move |cx| {
      let watched = target.clone();
      let watch_core = start_core.clone();
      cx.get_stage_actor(StageActorReceive::new(move |cx, _sender, message| {
        if message.downcast_ref::<Terminated>().is_some_and(|notice| notice.target() == &watched) {
          let upstream_done = watch_core.buffer.with(|buffer| buffer.upstream_done);
          if !upstream_done {
            watch_core.drop_holders();
            cx.fail_stage(StreamError::from_error(WatchedActorTerminatedError::for_kind(
              WatchedStageKind::Ask,
              watched.clone(),
            )));
          }
        }
        Ok(())
      }))?;
      if let Some(actor) = cx.stage_actor() {
        actor.watch(&target);
      }
      start_core.pull_if_needed(cx)
    });
    let stop_core = core.clone();
    logic.set_post_stop(move || {
      stop_core.drop_holders();
    });
    logic.set_in_handler(
      IN.index(),
      Box::new(AskInHandler::<In, Out> {
        target: self.target.clone(),
        timeout: self.timeout,
        core: core.clone(),
        callback,
        _in: PhantomData,
      }),
    );
    logic.set_out_handler(OUT.index(), Box::new(AskOutHandler { core }));
    Ok((logic, NotUsed))
  }
}
