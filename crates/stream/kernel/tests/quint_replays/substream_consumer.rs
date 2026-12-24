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

//! The consumer of one substream: of a [`SubstreamHandle`], or of a [`SubSource`] that runs in an
//! interpreter of its own, as downstream materializes it.

use std::{
  collections::VecDeque,
  sync::{Arc, Mutex},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::SourceStage,
  shape::InletId,
  stage::{CreateContext, InHandler, MaterializationEnv, StageContext, StageLogic},
  substream::{source::SubSource, SubstreamEvent, SubstreamHandle},
};

use crate::substream_probe::Item;

const IN: InletId = InletId::new(0);
const SINK: usize = 1;
const EVENTS: usize = 100;

type Events = Arc<Mutex<VecDeque<SubstreamEvent<Item>>>>;

struct Sink(Events);

impl InHandler for Sink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let item = cx.grab(IN)?;
    self.0.lock().expect("events").push_back(SubstreamEvent::Element(item));
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().expect("events").push_back(SubstreamEvent::Complete);
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.lock().expect("events").push_back(SubstreamEvent::Fail(error));
    Ok(())
  }
}

/// A materialized source with a sink that pulls and cancels on request.
struct Island {
  graph: GraphInterpreter,
  events: Events,
}

impl Island {
  fn start(source: &SubSource<Item>) -> Self {
    let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
    let cx = CreateContext::new(&attributes, &env);
    let (source, _) = source.create_logic_and_materialized_value(0, &cx).expect("a source");
    let events = Events::default();
    let mut sink = StageLogic::new(vec![0], vec![]);
    sink.set_in_handler(0, Box::new(Sink(events.clone())));
    let mut graph = GraphInterpreter::new(vec![source, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    graph.init();
    graph.execute(EVENTS);
    Self { graph, events }
  }

  fn settle(&mut self) {
    while !self.graph.async_inputs().is_empty() {
      self.graph.run_async_inputs(16, EVENTS);
    }
    self.graph.execute(EVENTS);
  }

  /// Does nothing once the substream ended.
  fn ask(&mut self, op: impl FnOnce(&mut StageContext<'_>)) {
    self.settle();
    if !self.graph.is_completed() {
      self.graph.with_stage_context(SINK, op).expect("a running sink");
      self.graph.execute(EVENTS);
    }
  }
}

pub(crate) struct Source {
  source: SubSource<Item>,
  running: Mutex<Option<Island>>,
}

pub(crate) enum Consumer {
  Handle(SubstreamHandle<Item>),
  Source(Box<Source>),
}

impl Consumer {
  pub(crate) fn of_source(source: SubSource<Item>) -> Self {
    Self::Source(Box::new(Source { source, running: Mutex::new(None) }))
  }

  pub(crate) fn pull(&self) {
    match self {
      | Self::Handle(handle) => handle.pull(),
      | Self::Source(source) => source.ask(|cx| cx.pull(IN).expect("one pull at a time")),
    }
  }

  pub(crate) fn cancel(&self) {
    match self {
      | Self::Handle(handle) => handle.cancel(None),
      | Self::Source(source) => source.ask(|cx| cx.cancel(IN, None)),
    }
  }

  pub(crate) fn poll_event(&self) -> Option<SubstreamEvent<Item>> {
    match self {
      | Self::Handle(handle) => handle.poll_event(),
      | Self::Source(source) => {
        let mut running = source.running.lock().expect("island");
        let island = running.as_mut()?;
        island.settle();
        let event = island.events.lock().expect("events").pop_front();
        event
      },
    }
  }

  /// Whether the substream ended. A source that nobody materialized shows it in its `Debug` text only.
  pub(crate) fn is_closed(&self) -> bool {
    match self {
      | Self::Handle(handle) => handle.is_closed(),
      | Self::Source(source) => match source.running.lock().expect("island").as_mut() {
        | Some(island) => {
          island.settle();
          island.graph.is_completed()
        },
        | None => !format!("{:?}", source.source).contains("Uninitialized"),
      },
    }
  }
}

impl Source {
  fn ask(&self, op: impl FnOnce(&mut StageContext<'_>)) {
    self.running.lock().expect("island").get_or_insert_with(|| Island::start(&self.source)).ask(op);
  }
}
