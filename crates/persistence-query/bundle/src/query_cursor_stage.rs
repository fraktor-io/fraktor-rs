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

//! One outstanding request per materialization. An empty live page keeps its pull.
//! A finite query looks for its end after the last buffered row, whatever the demand.

use alloc::{boxed::Box, collections::VecDeque, task::Wake, vec::Vec};
use core::{
  future::Future,
  marker::PhantomData,
  pin::Pin,
  task::{Context, Poll, Waker},
};

use fraktor_actor_kernel::kernel::{drop_one_by_one::DropOneByOne, UserValue};
use fraktor_persistence_domain::QueryCursor;
use fraktor_persistence_port::{read_journal::ReadJournalError, PortFuture};
use fraktor_stream_kernel::kernel::{
  async_time::{StageTimers, TimerHandler, TimerKey},
  dsl::Source,
  error::StreamError,
  graph_ops::{GraphFragment, GraphStage},
  shape::{Outlet, OutletId},
  stage::{callback::AsyncCallback, CreateContext, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

use crate::{page_call::PageCall, resume::Resume, ReadJournalSettings};

const OUT: OutletId = OutletId::new(0);

/// Each row carries its resume token and whether it is the last one of the query.
pub(crate) type Page<T, K> = Result<DropOneByOne<VecDeque<(T, K, bool)>>, ReadJournalError>;

/// Reads the page after a cursor. The last copy owns the plugin.
type ReadPage<C, F> = Arc<dyn Fn(C, usize) -> F + Send + Sync>;

struct QueryCursorStage<T, C, F> {
  start: C,
  live: bool,
  settings: ReadJournalSettings,
  read: UserValue<ReadPage<C, F>>,
  output: PhantomData<fn() -> T>,
}

pub(crate) fn source<T, C, F>(
  start: C,
  live: bool,
  settings: ReadJournalSettings,
  read: impl Fn(C, usize) -> F + Send + Sync + 'static,
) -> Source<T>
where
  T: Send + 'static,
  C: Resume,
  F: PortFuture<Output = Page<T, C::Token>> + 'static,
{
  let read: UserValue<ReadPage<C, F>> = UserValue::new(Arc::new(read));
  let stage = QueryCursorStage { start, live, settings, read, output: PhantomData };
  Source::from_graph(GraphFragment::from_stage::<QueryCursorStage<T, C, F>>(stage))
}

struct PageWake(AsyncCallback<u64>, u64);

impl Wake for PageWake {
  fn wake(self: Arc<Self>) {
    self.0.invoke(self.1);
  }
}

/// An open read, what wakes it, and the callback that goes on with the query.
type PendingPage<F> = (PageCall<F>, Waker, AsyncCallback<u64>);

struct Driver<T, C: Resume, F> {
  read: UserValue<ReadPage<C, F>>,
  settings: ReadJournalSettings,
  live: bool,
  phase: QueryCursor,
  cursor: C,
  delivered: u64,
  generation: u64,
  rows: DropOneByOne<VecDeque<(T, C::Token, bool)>>,
  pending: DropOneByOne<Option<PendingPage<F>>>,
  timers: Option<StageTimers>,
}

impl<T, C, F> Driver<T, C, F>
where
  T: Send + 'static,
  C: Resume,
  F: PortFuture<Output = Page<T, C::Token>>,
{
  fn pull(&mut self, cx: &mut StageContext<'_>, callback: &AsyncCallback<u64>) -> Result<(), StreamError> {
    if !cx.is_available_out(OUT) || self.pending.is_some() {
      return Ok(());
    }
    self.advance(callback);
    match self.phase {
      | QueryCursor::Fetching(generation) => self.poll(cx, generation),
      | _ => self.emit(cx, callback),
    }
  }

  /// Uses the buffered rows, or starts a read when there are none.
  fn advance(&mut self, callback: &AsyncCallback<u64>) {
    self.generation = self.generation.wrapping_add(1);
    self.phase = self.phase.on_pull(self.rows.len(), self.generation);
    if let QueryCursor::Fetching(generation) = self.phase {
      let limit = QueryCursor::limit(self.settings.page_size.get());
      let wake = Waker::from(Arc::new(PageWake(callback.clone(), generation)));
      let call = PageCall::new((self.read)(self.cursor.clone(), limit));
      self.pending = DropOneByOne(Some((call, wake, callback.clone())));
    }
  }

  fn poll(&mut self, cx: &mut StageContext<'_>, generation: u64) -> Result<(), StreamError> {
    if !self.phase.accepts(generation) {
      return Ok(());
    }
    let Some((future, waker, callback)) = self.pending.as_mut() else {
      return Ok(());
    };
    let Poll::Ready(page) = Pin::new(future).poll(&mut Context::from_waker(waker)) else {
      return Ok(());
    };
    let callback = callback.clone();
    self.pending.clear();
    self.rows = page.map_err(StreamError::from_error)?;
    self.phase = self.phase.on_page_received(generation, self.rows.len(), self.settings.page_size.get(), self.live);
    match self.phase {
      | QueryCursor::WaitingPoll => {
        let timers = self.timers.as_ref().ok_or_else(|| StreamError::from_message("live query needs stage timers"))?;
        if self.settings.refresh_interval.is_zero() {
          return Err(StreamError::from_message("live refresh interval must be positive"));
        }
        timers.schedule_once(TimerKey::STAGE, self.settings.refresh_interval).map_err(StreamError::from_error)?;
      },
      | QueryCursor::Failed => return Err(StreamError::from_message("read journal exceeded page size")),
      | QueryCursor::Completed => cx.complete_stage(),
      | _ => return self.emit(cx, &callback),
    }
    Ok(())
  }

  fn emit(&mut self, cx: &mut StageContext<'_>, callback: &AsyncCallback<u64>) -> Result<(), StreamError> {
    if !cx.is_available_out(OUT) {
      return Ok(());
    }
    if let Some((element, token, upper)) = self.rows.pop_front() {
      cx.push(OUT, element).map_err(StreamError::from_protocol)?;
      self.cursor.commit(token);
      (self.phase, self.delivered) = self.phase.on_deliver(self.delivered, upper);
      if self.phase == QueryCursor::Completed {
        cx.complete_stage();
      } else if self.phase.reads_ahead(self.rows.len(), self.live) {
        self.advance(callback);
        // Poll in a later turn, so that a failed read cannot discard the row pushed in this one.
        if let Some((_, waker, _)) = &*self.pending {
          waker.wake_by_ref();
        }
      }
    }
    Ok(())
  }
}

// The interpreter serializes the three callbacks. Move the driver out before polling
// plugin code or dropping its future so neither operation runs under the lock.
struct Handler<D>(Arc<LockCell<Option<D>>>, AsyncCallback<u64>);

fn drive<D>(slot: &LockCell<Option<D>>, f: impl FnOnce(&mut D) -> Result<(), StreamError>) -> Result<(), StreamError> {
  if let Some(mut driver) = slot.with(Option::take) {
    f(&mut driver)?;
    slot.with(|d| *d = Some(driver));
  }
  Ok(())
}

impl<T, C, F> OutHandler for Handler<Driver<T, C, F>>
where
  T: Send + 'static,
  C: Resume,
  F: PortFuture<Output = Page<T, C::Token>>,
{
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    drive(&self.0, |d| d.pull(cx, &self.1))
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    if let Some(mut driver) = self.0.with(Option::take) {
      driver.phase = QueryCursor::Cancelled;
      drop(driver);
    }
    cx.cancel_stage(cause);
    Ok(())
  }
}

impl<D: Send> TimerHandler for Handler<D>
where
  Self: OutHandler,
{
  fn on_timer(&mut self, cx: &mut StageContext<'_>, _: TimerKey) -> Result<(), StreamError> {
    self.on_pull(cx)
  }
}

impl<T, C, F> GraphStage for QueryCursorStage<T, C, F>
where
  T: Send + 'static,
  C: Resume,
  F: PortFuture<Output = Page<T, C::Token>> + 'static,
{
  type Shape = Outlet<T>;
  type Mat = NotUsed;
  fn inlet_count(&self) -> usize {
    0
  }
  fn outlet_count(&self) -> usize {
    1
  }
  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    inputs: Vec<usize>,
    outputs: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(inputs, outputs);
    logic.set_label("ReadJournal");
    let timer = cx.env().timers().zip(cx.stage_id()).filter(|_| self.live);
    let timers = timer.map(|(registry, id)| registry.stage_timers(id));
    let driver = Driver {
      live: self.live,
      settings: self.settings,
      read: UserValue::new(Arc::clone(&self.read)),
      phase: QueryCursor::Idle,
      cursor: self.start.clone(),
      delivered: 0,
      generation: 0,
      rows: DropOneByOne::default(),
      pending: DropOneByOne::default(),
      timers: timers.clone(),
    };
    let slot = Arc::new(LockCell::new(Some(driver)));
    let active = slot.clone();
    let callback = logic.async_callback(move |cx, generation| drive(&active, |d| d.poll(cx, generation)));
    logic.set_out_handler(0, Box::new(Handler(slot.clone(), callback.clone())));
    if let Some((registry, id)) = timer {
      registry.attach(id, Box::new(Handler(slot.clone(), callback)));
    }
    logic.set_post_stop(move || {
      if let Some(timers) = timers {
        timers.release();
      }
      drop(slot.with(Option::take));
    });
    Ok((logic, NotUsed))
  }
}
