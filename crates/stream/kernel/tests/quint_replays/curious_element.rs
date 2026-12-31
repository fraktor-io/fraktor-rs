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

//! An element whose `Clone` and `Drop` run code of the test, and a stream that hands it to the stage under test.

use std::{
  cell::Cell,
  marker::PhantomData,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{channel, RecvTimeoutError},
    Arc, Mutex,
  },
  thread,
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
};

use crate::drive::dilated;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const UPSTREAM: usize = 0;

type Hook = Mutex<Option<Box<dyn FnOnce() + Send>>>;

#[derive(Default)]
struct Hooks {
  on_clone: Hook,
  on_drop: Hook,
  live: AtomicUsize,
}

fn run_once(hook: &Hook) {
  let code = hook.lock().expect("hook").take();
  if let Some(code) = code {
    code();
  }
}

/// The test's hand on an element and on all its clones. Each hook runs once, for the first clone or drop after it was
/// set, so that a nested clone is a plain one.
#[derive(Clone, Default)]
pub(crate) struct ElementHooks(Arc<Hooks>);

impl ElementHooks {
  pub(crate) fn element(&self) -> CuriousElement {
    self.0.live.fetch_add(1, Ordering::SeqCst);
    CuriousElement { hooks: self.clone(), not_sync: PhantomData }
  }

  pub(crate) fn on_clone(&self, code: impl FnOnce() + Send + 'static) {
    *self.0.on_clone.lock().expect("hook") = Some(Box::new(code));
  }

  pub(crate) fn on_drop(&self, code: impl FnOnce() + Send + 'static) {
    *self.0.on_drop.lock().expect("hook") = Some(Box::new(code));
  }

  /// How many elements there are, the clones included.
  pub(crate) fn live(&self) -> usize {
    self.0.live.load(Ordering::SeqCst)
  }
}

/// It is `Send` and not `Sync`, which is all that a stream asks of an element.
pub(crate) struct CuriousElement {
  hooks: ElementHooks,
  not_sync: PhantomData<Cell<()>>,
}

impl Clone for CuriousElement {
  fn clone(&self) -> Self {
    run_once(&self.hooks.0.on_clone);
    self.hooks.element()
  }
}

impl Drop for CuriousElement {
  fn drop(&mut self) {
    self.hooks.0.live.fetch_sub(1, Ordering::SeqCst);
    run_once(&self.hooks.0.on_drop);
  }
}

/// Runs `call` on a thread of its own, and returns `None` when it does not come back in time.
pub(crate) fn returns<R: Send + 'static>(call: impl FnOnce() -> R + Send + 'static) -> Option<R> {
  let (answer, answered) = channel();
  thread::spawn(move || answer.send(call()));
  match answered.recv_timeout(dilated(Duration::from_secs(5))) {
    | Ok(value) => Some(value),
    | Err(RecvTimeoutError::Timeout) => None,
    | Err(RecvTimeoutError::Disconnected) => panic!("the call panicked"),
  }
}

/// An upstream that the test moves, and a downstream that asks once.
struct Ends;

impl OutHandler for Ends {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl InHandler for Ends {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    drop(cx.grab::<CuriousElement>(IN)?);
    Ok(())
  }
}

/// A running graph of an upstream, the stage under test and, behind a flow, a downstream.
pub(crate) struct ElementBench(GraphInterpreter);

impl ElementBench {
  pub(crate) fn sink<M>(
    create: impl FnOnce(usize, &CreateContext<'_>) -> Result<(StageLogic, M), StreamError>,
  ) -> (Self, M) {
    let (stage, mat) = Self::create(|cx| create(0, cx));
    (Self::start(vec![Self::upstream(), stage], vec![Connection::new(Some((UPSTREAM, 0)), Some((1, 0)))]), mat)
  }

  pub(crate) fn flow<M>(
    create: impl FnOnce(usize, usize, &CreateContext<'_>) -> Result<(StageLogic, M), StreamError>,
  ) -> (Self, M) {
    let (stage, mat) = Self::create(|cx| create(0, 1, cx));
    let mut downstream = StageLogic::new(vec![1], vec![]);
    downstream.set_in_handler(0, Box::new(Ends));
    downstream.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
    let connections =
      vec![Connection::new(Some((UPSTREAM, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))];
    (Self::start(vec![Self::upstream(), stage, downstream], connections), mat)
  }

  fn create<M>(create: impl FnOnce(&CreateContext<'_>) -> Result<(StageLogic, M), StreamError>) -> (StageLogic, M) {
    let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
    create(&CreateContext::new(&attributes, &env)).expect("the stage under test")
  }

  fn upstream() -> StageLogic {
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(Ends));
    upstream
  }

  fn start(stages: Vec<StageLogic>, connections: Vec<Connection>) -> Self {
    let mut graph = GraphInterpreter::new(stages, connections);
    graph.init();
    graph.execute(32);
    Self(graph)
  }

  pub(crate) fn push(&mut self, element: CuriousElement) {
    self.0.with_stage_context(UPSTREAM, |cx| cx.push(OUT, element).expect("a demand")).expect("a running upstream");
    self.rest();
  }

  /// Handles what the handles of the stage have asked, and every signal that follows.
  pub(crate) fn rest(&mut self) {
    self.0.run_async_inputs(32, 32);
    self.0.execute(32);
  }
}
