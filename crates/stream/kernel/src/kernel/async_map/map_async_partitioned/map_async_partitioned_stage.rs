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

//! Partitioned async mapping (Pekko Flow.scala:1373-1445).

use alloc::{boxed::Box, collections::VecDeque, vec};
use core::{
  future::Future,
  mem,
  task::{Poll, Waker},
};

use fraktor_actor_kernel::kernel::{
  actor::logging::{LogLevel, LogPublisher},
  drop_one_by_one::DropOneByOne,
};
use fraktor_stream_domain::{
  async_slots::{InFlightBudget, MapAsyncParallelism},
  supervision::SupervisionDirective,
};

use super::PartitionOrder;
use crate::kernel::{
  async_map::{call_user, poll_user, FailureLog, StageFuture},
  async_time::protocol_failure,
  buffer::{release, release_each},
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{callback::AsyncCallback, CreateContext, InHandler, OutHandler, StageContext, StageLogic, WakeGate},
  supervision::SupervisionDecider,
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
type Partition<I, K> = dyn Fn(&I) -> Result<K, StreamError> + Send + Sync;
type Map<I, K, O> = dyn Fn(I, K) -> Result<StageFuture<Option<O>>, StreamError> + Send + Sync;

/// Maps different keys concurrently and starts each key's next operation only
/// after its preceding result has been emitted or dropped.
pub struct MapAsyncPartitionedStage<I, K, O> {
  parallelism: MapAsyncParallelism,
  order: PartitionOrder,
  partition: Arc<Partition<I, K>>,
  map: Arc<Map<I, K, O>>,
  failure_log: FailureLog,
}

impl<I, K, O> Clone for MapAsyncPartitionedStage<I, K, O> {
  fn clone(&self) -> Self {
    Self {
      parallelism: self.parallelism,
      order: self.order,
      partition: Arc::clone(&self.partition),
      map: Arc::clone(&self.map),
      failure_log: self.failure_log.clone(),
    }
  }
}

impl<I: Send + 'static, K: Clone + Eq + Send + 'static, O: Send + 'static> MapAsyncPartitionedStage<I, K, O> {
  /// Creates a reusable stage. The partitioner runs in arrival order.
  /// A successful `None` skips the output. Errors use the inherited supervision strategy.
  ///
  /// # Errors
  ///
  /// Returns [`IllegalArgumentError`](crate::kernel::io::IllegalArgumentError) when `parallelism < 1`
  /// (`MapAsyncPartitioned.scala:77`).
  pub fn new<F: Future<Output = Result<Option<O>, StreamError>> + Send + 'static>(
    parallelism: i32,
    order: PartitionOrder,
    partition: impl Fn(&I) -> Result<K, StreamError> + Send + Sync + 'static,
    map: impl Fn(I, K) -> Result<F, StreamError> + Send + Sync + 'static,
  ) -> Result<Self, StreamError> {
    let parallelism = MapAsyncParallelism::validate(parallelism)?;
    let map: Box<Map<I, K, O>> = Box::new(move |i, k| map(i, k).map(|f| Box::pin(f) as StageFuture<Option<O>>));
    Ok(Self {
      parallelism,
      order,
      partition: Arc::from(Box::new(partition) as Box<Partition<I, K>>),
      map: Arc::from(map),
      failure_log: FailureLog::new("MapAsyncPartitioned"),
    })
  }

  /// Logs failures that the decider resumes with `log` (`StageLogging`).
  #[must_use]
  pub fn with_logger(mut self, log: LogPublisher) -> Self {
    self.failure_log.set_logger(log);
    self
  }

  /// Sets the level of the log of a resumed failure (`Attributes.logLevels(onFailure = level)`).
  #[must_use]
  pub fn with_failure_log_level(mut self, level: LogLevel) -> Self {
    self.failure_log.set_level(level);
    self
  }
}

enum Work<I, O> {
  Waiting(I),
  Running(StageFuture<Option<O>>),
  Ready(Option<O>),
}

struct Slot<I, K, O> {
  id: u64,
  key: K,
  waker: Waker,
  gate: WakeGate,
  work: Work<I, O>,
}

struct Buffer<I, K, O> {
  slots: DropOneByOne<VecDeque<Slot<I, K, O>>>,
  completed: VecDeque<u64>,
  budget: InFlightBudget,
  next_id: u64,
  order: PartitionOrder,
  map: Arc<Map<I, K, O>>,
  decider: SupervisionDecider,
  /// The decider has panicked. That leaves the handler, where every other error only fails the stage.
  undecided: bool,
  failure_log: FailureLog,
}

// A slot has two values of the user, its key and its element, future or result.
impl<I, K, O> Drop for Buffer<I, K, O> {
  fn drop(&mut self) {
    release_each(self.slots.drain(..).map(|Slot { key, work, .. }| {
      release(key);
      work
    }));
  }
}

impl<I, K: Clone + Eq, O> Buffer<I, K, O> {
  /// Releases `error` if the stage goes on behind it. Returns it, or the panic of the decider, if it does not.
  fn supervise(&mut self, error: StreamError) -> Result<(), StreamError> {
    let judged = self.decider.judge(error);
    self.undecided = judged.is_err();
    let (directive, error) = judged?;
    if directive == SupervisionDirective::Stop {
      return Err(error);
    }
    self.failure_log.resumed(&error);
    release(error);
    Ok(())
  }

  fn submit(&mut self, element: I, key: K, callback: &AsyncCallback<u64>) -> Result<(), StreamError> {
    self.budget = self.budget.take().ok_or_else(|| StreamError::from_message("partitioned map buffer full"))?;
    let start = !self.slots.iter().any(|s| s.key == key);
    let index = self.slots.len();
    let (waker, gate) = callback.waker(self.next_id);
    self.slots.push_back(Slot { id: self.next_id, key, waker, gate, work: Work::Waiting(element) });
    self.next_id += 1;
    if start {
      self.start(index, true)?;
    }
    Ok(())
  }

  /// Starts the waiting slot at `index`.
  ///
  /// When `supervise_call` is `true` (called from `onPush`, `MapAsyncPartitioned.scala:157-180`),
  /// a synchronous error or panic of `f` goes through the supervision decider. When `false`
  /// (called from `drainQueue` / `advance`, `MapAsyncPartitioned.scala:283-301`), it escapes
  /// outside `onPush`'s `try/catch` and fails the stage directly as in Pekko.
  fn start(&mut self, index: usize, supervise_call: bool) -> Result<(), StreamError> {
    let slot = &mut self.slots[index];
    let Work::Waiting(element) = mem::replace(&mut slot.work, Work::Ready(None)) else {
      return Err(StreamError::from_message("partition already started"));
    };
    let key = slot.key.clone();
    match call_user(|| (self.map)(element, key)) {
      | Ok(future) => {
        self.slots[index].work = Work::Running(future);
        self.poll(index)
      },
      | Err(error) if supervise_call => self.finish(index, Err(error)),
      | Err(error) => Err(error),
    }
  }

  fn poll(&mut self, index: usize) -> Result<(), StreamError> {
    let Slot { work, waker, gate, .. } = &mut self.slots[index];
    if let Work::Running(future) = work {
      gate.reopen();
      if let Poll::Ready(result) = poll_user(future, waker) {
        self.finish(index, result)?;
      }
    }
    Ok(())
  }

  fn finish(&mut self, index: usize, result: Result<Option<O>, StreamError>) -> Result<(), StreamError> {
    let value = match result {
      | Ok(value) => value,
      | Err(error) => {
        self.supervise(error)?;
        None
      },
    };
    let slot = &mut self.slots[index];
    let finished = mem::replace(&mut slot.work, Work::Ready(value));
    if self.order == PartitionOrder::Unordered {
      self.completed.push_back(slot.id);
    }
    release(finished);
    Ok(())
  }

  fn advance(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError>
  where
    O: Send + 'static,
  {
    while !self.slots.is_empty() {
      let (index, completed_pos) = match self.order {
        | PartitionOrder::Ordered => {
          let Work::Ready(value) = &self.slots[0].work else { break };
          if value.is_some() && !cx.is_available_out(OUT) {
            break;
          }
          (0, None)
        },
        | PartitionOrder::Unordered => {
          let out_available = cx.is_available_out(OUT);
          let Some((pos, index)) = self.completed.iter().enumerate().find_map(|(pos, id)| {
            let index = self.slots.iter().position(|s| s.id == *id)?;
            match &self.slots[index].work {
              | Work::Ready(None) => Some((pos, index)),
              | Work::Ready(Some(_)) if out_available => Some((pos, index)),
              | _ => None,
            }
          }) else {
            break;
          };
          (index, Some(pos))
        },
      };
      let Some(Slot { key, work, .. }) = self.slots.remove(index) else { break };
      if let Some(pos) = completed_pos {
        self.completed.remove(pos);
      }
      self.budget = self.budget.release();
      if let Work::Ready(Some(value)) = work {
        cx.push(OUT, value).map_err(protocol_failure)?;
      }
      let next = self.slots.iter().position(|s| s.key == key);
      release(key);
      if let Some(next) = next {
        self.start(next, false)?;
      }
    }
    if self.slots.is_empty() && cx.is_closed_in(IN) {
      cx.complete_stage();
    } else if self.budget.has_room() && !cx.is_closed_in(IN) && !cx.has_been_pulled(IN) {
      cx.pull(IN).map_err(protocol_failure)?;
    }
    Ok(())
  }
}

type Shared<I, K, O> = Arc<LockCell<Option<Buffer<I, K, O>>>>;

struct Ports<I, K, O> {
  shared: Shared<I, K, O>,
  callback: AsyncCallback<u64>,
  partition: Arc<Partition<I, K>>,
}

// The interpreter serializes handlers. Move ownership out so even key equality,
// future polling and destruction of captured values happen outside the lock.
fn handle<I, K: Clone + Eq, O: Send + 'static>(
  shared: &Shared<I, K, O>,
  cx: &mut StageContext<'_>,
  event: impl FnOnce(&mut Buffer<I, K, O>) -> Result<(), StreamError>,
) -> Result<(), StreamError> {
  let Some(mut buffer) = shared.with(Option::take) else { return Ok(()) };
  match event(&mut buffer).and_then(|()| buffer.advance(cx)) {
    | Ok(()) => {
      drop(shared.with(|slot| slot.replace(buffer)));
    },
    | Err(decider_panic) if buffer.undecided => return Err(decider_panic),
    | Err(error) => cx.fail_stage(error),
  }
  Ok(())
}

impl<I: Send + 'static, K: Clone + Eq + Send + 'static, O: Send + 'static> InHandler for Ports<I, K, O> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab(IN)?;
    handle(&self.shared, cx, |buffer| match call_user(|| (self.partition)(&element)) {
      | Ok(key) => buffer.submit(element, key, &self.callback),
      | Err(error) => {
        release(element);
        buffer.supervise(error)
      },
    })
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    handle(&self.shared, cx, |_| Ok(()))
  }
}

impl<I: Send + 'static, K: Clone + Eq + Send + 'static, O: Send + 'static> OutHandler for Ports<I, K, O> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    handle(&self.shared, cx, |_| Ok(()))
  }
}

impl<I: Send + 'static, K: Clone + Eq + Send + 'static, O: Send + 'static> TypedFlowStage
  for MapAsyncPartitionedStage<I, K, O>
{
  type In = I;
  type Out = O;
}

impl<I: Send + 'static, K: Clone + Eq + Send + 'static, O: Send + 'static> FlowStage
  for MapAsyncPartitionedStage<I, K, O>
{
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    i: usize,
    o: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let decider = cx.inherited().supervision_decider();
    let failure_log = self.failure_log.resolve(cx);
    let shared = Arc::new(LockCell::new(Some(Buffer {
      slots: DropOneByOne(VecDeque::new()),
      completed: VecDeque::new(),
      budget: InFlightBudget::new(self.parallelism),
      next_id: 0,
      order: self.order,
      map: self.map.clone(),
      decider,
      undecided: false,
      failure_log,
    })));
    let mut logic = StageLogic::new(vec![i], vec![o]);
    logic.set_label("MapAsyncPartitioned");
    logic.set_attributes(cx.inherited());
    let state = shared.clone();
    let callback = logic.async_callback(move |cx, id: u64| {
      handle(&state, cx, |buffer| {
        if let Some(index) = buffer.slots.iter().position(|s| s.id == id) {
          buffer.poll(index)?;
        }
        Ok(())
      })
    });
    let ports = || Ports { shared: shared.clone(), callback: callback.clone(), partition: self.partition.clone() };
    logic.set_in_handler(IN.index(), Box::new(ports()));
    logic.set_out_handler(OUT.index(), Box::new(ports()));
    Ok((logic, NotUsed))
  }
}
