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

//! `Detacher` stage decoupling upstream and downstream demand (`GraphStages.scala:95-132`).

use alloc::boxed::Box;

use crate::kernel::{
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
};

use alloc::format;
use alloc::vec;
struct DetacherState<T> {
  held: Option<T>,
  upstream_finished: bool,
  completed: bool,
}

struct DetacherInHandler<T> {
  inlet: InletId,
  outlet: OutletId,
  state: Arc<LockCell<DetacherState<T>>>,
}

impl<T: Send + 'static> InHandler for DetacherInHandler<T> {
  fn on_push(&mut self, ctx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem: T = ctx.grab(self.inlet)?;
    if ctx.is_available_out(self.outlet) {
      ctx.push(self.outlet, elem).map_err(|err| StreamError::from_message(format!("detacher push error: {err:?}")))?;
      ctx.pull(self.inlet).map_err(|err| StreamError::from_message(format!("detacher pull error: {err:?}")))?;
    } else {
      let mut pending = Some(elem);
      let prev = self.state.with(|st| pending.take().and_then(|e| st.held.replace(e)));
      drop(pending);
      drop(prev);
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, ctx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let should_complete = self.state.with(|st| {
      st.upstream_finished = true;
      if st.held.is_none() {
        st.completed = true;
        true
      } else {
        false
      }
    });
    if should_complete {
      ctx.complete_stage();
    }
    Ok(())
  }

  fn on_upstream_failure(&mut self, ctx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    let dropped = self.state.with(|st| {
      st.completed = true;
      st.held.take()
    });
    StreamError::run_cleanup(move || dropped);
    ctx.fail_stage(error);
    Ok(())
  }
}

struct DetacherOutHandler<T> {
  inlet: InletId,
  outlet: OutletId,
  state: Arc<LockCell<DetacherState<T>>>,
}

impl<T: Send + 'static> OutHandler for DetacherOutHandler<T> {
  fn on_pull(&mut self, ctx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let (held, upstream_finished) = self.state.with(|st| {
      let elem = st.held.take();
      let done = st.upstream_finished;
      if done {
        st.completed = true;
      }
      (elem, done)
    });
    if let Some(elem) = held {
      ctx.push(self.outlet, elem).map_err(|err| StreamError::from_message(format!("detacher push error: {err:?}")))?;
      if upstream_finished {
        ctx.complete_stage();
      } else if !ctx.has_been_pulled(self.inlet) {
        ctx.pull(self.inlet).map_err(|err| StreamError::from_message(format!("detacher pull error: {err:?}")))?;
      }
    } else if upstream_finished {
      ctx.complete_stage();
    } else if !ctx.has_been_pulled(self.inlet) {
      ctx.pull(self.inlet).map_err(|err| StreamError::from_message(format!("detacher pull error: {err:?}")))?;
    }
    Ok(())
  }
}

/// Stage logic decoupling upstream pull from downstream pull and retaining a held element
/// across upstream completion until downstream pulls (`GraphStages.scala:95-132`).
pub struct DetacherLogic<T> {
  inlet: InletId,
  outlet: OutletId,
  state: Arc<LockCell<DetacherState<T>>>,
}

impl<T: Send + 'static> DetacherLogic<T> {
  /// Creates a `DetacherLogic` for `(inlet, outlet)`.
  #[must_use]
  pub fn new(inlet: InletId, outlet: OutletId) -> Self {
    Self {
      inlet,
      outlet,
      state: Arc::new(LockCell::new(DetacherState { held: None, upstream_finished: false, completed: false })),
    }
  }

  /// Builds a [`StageLogic`] wired to `in_conn` and `out_conn` for execution inside `GraphInterpreter`.
  #[must_use]
  pub fn build_stage_logic(&self, in_conn: usize, out_conn: usize) -> StageLogic {
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    let inlet = self.inlet;
    logic.set_pre_start(move |ctx| {
      ctx.pull(inlet).map_err(|err| StreamError::from_message(format!("detacher pre_start pull error: {err:?}")))
    });
    logic.set_in_handler(
      inlet.index(),
      Box::new(DetacherInHandler { inlet, outlet: self.outlet, state: self.state.clone() }),
    );
    logic.set_out_handler(
      self.outlet.index(),
      Box::new(DetacherOutHandler { inlet, outlet: self.outlet, state: self.state.clone() }),
    );
    logic
  }

  /// Returns `true` if an element is currently held awaiting downstream demand.
  #[must_use]
  pub fn is_holding(&self) -> bool {
    self.state.with(|st| st.held.is_some())
  }

  /// Returns `true` if upstream has signalled completion.
  #[must_use]
  pub fn is_upstream_finished(&self) -> bool {
    self.state.with(|st| st.upstream_finished)
  }

  /// Returns `true` if this stage has completed downstream.
  #[must_use]
  pub fn is_completed(&self) -> bool {
    self.state.with(|st| st.completed)
  }

  /// Receives an element from upstream (standalone/MBT helper mirroring `on_push`).
  pub fn receive_elem(&self, elem: T) {
    let mut pending = Some(elem);
    let prev = self.state.with(|st| pending.take().and_then(|e| st.held.replace(e)));
    drop(pending);
    drop(prev);
  }

  /// Records upstream completion without dropping a held element (`GraphStages.scala:111-116`).
  pub fn on_upstream_complete_standalone(&self) {
    self.state.with(|st| {
      st.upstream_finished = true;
      if st.held.is_none() {
        st.completed = true;
      }
    });
  }

  /// Handles downstream pull in standalone/MBT mode, delivering any held element before completing.
  pub fn on_downstream_pull_standalone(&self) -> Option<T> {
    self.state.with(|st| {
      let elem = st.held.take();
      if elem.is_some() && st.upstream_finished {
        st.completed = true;
      }
      elem
    })
  }
}
