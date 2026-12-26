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

//! A stage on an interpreter of its own, together with the stage that uses it.

use std::sync::{Arc, Mutex, MutexGuard};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};

/// The port of a user that gets elements, and that of one that gives them.
pub(crate) const IN: InletId = InletId::new(0);
pub(crate) const OUT: OutletId = OutletId::new(0);
const EVENTS: usize = 1_000;

/// Runs each island of a walk.
pub(crate) trait Host {
  type Island: Island;

  /// Starts an island with two stages. The stage `user` belongs to a user, who sees through `peer`.
  fn start(&self, stages: Vec<StageLogic>, user: usize, peer: Peer) -> Self::Island;
}

/// The stage of a hub or of one of its users, and the stage that uses it.
pub(crate) trait Island {
  /// What the user has seen.
  fn peer(&self) -> &Peer;

  fn act(&mut self, action: impl FnOnce(&mut StageContext<'_>) + Send + 'static);

  /// Lets the messages that wait be handled, and returns how many this call has handled itself.
  fn handle_messages(&mut self) -> usize;

  fn stop(&mut self);
}

pub(crate) fn connected(stages: Vec<StageLogic>) -> GraphInterpreter {
  GraphInterpreter::new(stages, vec![Connection::new(Some((0, 0)), Some((1, 0)))])
}

/// What a user of a hub has really seen.
#[derive(Default)]
pub(crate) struct Received {
  pub(crate) asked: bool,
  pub(crate) cancelled: bool,
  pub(crate) wanted: usize,
  pub(crate) got: Vec<i64>,
  /// Whether the stream failed, once it has ended.
  pub(crate) end: Option<bool>,
}

#[derive(Clone, Default)]
pub(crate) struct Peer(Arc<Mutex<Received>>);

impl Peer {
  pub(crate) fn events(&self) -> MutexGuard<'_, Received> {
    self.0.lock().expect("events")
  }
}

impl OutHandler for Peer {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.events().asked = true;
    Ok(())
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    _cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    self.events().cancelled = true;
    Ok(())
  }
}

impl InHandler for Peer {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab(IN)?;
    let mut events = self.events();
    events.got.push(element);
    if events.wanted > events.got.len() {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.events().end = Some(false);
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    self.events().end = Some(true);
    Ok(())
  }
}

/// Runs islands on the thread of the walk, one step at a time.
#[derive(Clone, Copy)]
pub(crate) struct HandDriven;

impl Host for HandDriven {
  type Island = HandDrivenIsland;

  fn start(&self, stages: Vec<StageLogic>, user: usize, peer: Peer) -> HandDrivenIsland {
    let mut interpreter = connected(stages);
    interpreter.init();
    interpreter.execute(EVENTS);
    HandDrivenIsland { interpreter, user, peer }
  }
}

pub(crate) struct HandDrivenIsland {
  interpreter: GraphInterpreter,
  user: usize,
  peer: Peer,
}

impl Island for HandDrivenIsland {
  fn peer(&self) -> &Peer {
    &self.peer
  }

  fn act(&mut self, action: impl FnOnce(&mut StageContext<'_>) + Send + 'static) {
    self.interpreter.with_stage_context(self.user, action).expect("the user of the stage is there");
    self.interpreter.execute(EVENTS);
  }

  fn handle_messages(&mut self) -> usize {
    self.interpreter.run_async_inputs(EVENTS, EVENTS)
  }

  fn stop(&mut self) {
    self.interpreter.try_abort(StreamError::from_message("the replay stops the stream"));
  }
}
