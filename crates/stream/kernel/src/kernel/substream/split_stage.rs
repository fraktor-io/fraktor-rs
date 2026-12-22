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

//! Predicate-delimited substream stage (`Split`, `StreamOfStreams.scala:580-775`).
use super::{
  substream_outlet::{pull_in, supervision_decider},
  SplitDecision, SubstreamControl, SubstreamHandle, SubstreamOutlet,
};
use crate::kernel::{
  error::{NoMoreElementsNeededError, StreamError},
  operators::{FlowStage, SharedCore},
  shape::{InletId, OutletId},
  stage::{callback::AsyncCallback, CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  sync::Arc,
  traversal::NotUsed,
};
use alloc::{boxed::Box, vec};
use fraktor_stream_kernel_domain::supervision::SupervisionDirective;
const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
type PredDyn<T> = dyn Fn(&T) -> Result<bool, StreamError> + Send + Sync;
type PredicateFn<T> = Arc<PredDyn<T>>;

/// Splits an incoming stream into consecutive substreams before or after elements matching a
/// predicate (`Split`, `StreamOfStreams.scala:580-775`).
pub struct SplitStage<T> {
  decision: SplitDecision,
  predicate: PredicateFn<T>,
}
impl<T> SplitStage<T> {
  /// Splits before each element for which `predicate` returns `Ok(true)` (`Split.when`).
  #[must_use]
  pub fn when(predicate: impl Fn(&T) -> Result<bool, StreamError> + Send + Sync + 'static) -> Self {
    let f: Box<PredDyn<T>> = Box::new(predicate);
    Self { decision: SplitDecision::SplitBefore, predicate: Arc::from(f) }
  }
  /// Splits after each element for which `predicate` returns `Ok(true)` (`Split.after`).
  #[must_use]
  pub fn after(predicate: impl Fn(&T) -> Result<bool, StreamError> + Send + Sync + 'static) -> Self {
    let f: Box<PredDyn<T>> = Box::new(predicate);
    Self { decision: SplitDecision::SplitAfter, predicate: Arc::from(f) }
  }
  /// Returns whether this stage splits before or after matching elements.
  #[must_use]
  pub const fn decision(&self) -> SplitDecision {
    self.decision
  }
}
struct ActiveSplit<T> {
  outlet: SubstreamOutlet<T>,
  first: Option<T>,
  complete_after_first: bool,
  cancelled: bool,
}
struct Core<T> {
  decision: SplitDecision,
  predicate: PredicateFn<T>,
  decider: SupervisionDecider,
  current: Option<ActiveSplit<T>>,
  waiting: Option<SubstreamHandle<T>>,
  next_id: u64,
  control: Option<AsyncCallback<SubstreamControl>>,
}
impl<T: Send + 'static> Core<T> {
  fn close_current(&mut self, err: Option<StreamError>) {
    if let Some(mut cur) = self.current.take() {
      cur.outlet.finish(err);
    }
    self.waiting = None;
  }
  fn fail_all(&mut self, cx: &mut StageContext<'_>, err: StreamError) {
    self.close_current(Some(err.clone()));
    cx.fail_stage(err);
  }
  fn hand_over(
    &mut self,
    cx: &mut StageContext<'_>,
    first: Option<T>,
    complete_after_first: bool,
  ) -> Result<(), StreamError> {
    if cx.is_closed_out(OUT) {
      cx.complete_stage();
      return Ok(());
    }
    let cb = self.control.clone().ok_or_else(|| StreamError::from_message("control unset"))?;
    let id = self.next_id;
    self.next_id = id.checked_add(1).ok_or_else(|| StreamError::from_message("id exhausted"))?;
    let (outlet, handle) = SubstreamOutlet::pair(id, cb);
    cx.set_keep_going(first.is_some());
    self.current = Some(ActiveSplit { outlet, first, complete_after_first, cancelled: false });
    if cx.is_available_out(OUT) {
      return cx.push(OUT, handle).map_err(StreamError::from_protocol);
    }
    self.waiting = Some(handle);
    Ok(())
  }
  fn eval_pred(&mut self, cx: &mut StageContext<'_>, elem: &T) -> Result<Option<bool>, StreamError> {
    match (self.predicate)(elem) {
      | Ok(m) => Ok(Some(m)),
      | Err(e) if self.decider.decide(&e) == SupervisionDirective::Resume => {
        pull_in(cx, IN)?;
        Ok(None)
      },
      | Err(e) => {
        self.fail_all(cx, e);
        Ok(None)
      },
    }
  }
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<T>(IN)?;
    if self.current.is_none() {
      let split_now = if self.decision == SplitDecision::SplitAfter {
        let Some(m) = self.eval_pred(cx, &elem)? else { return Ok(()) };
        m
      } else {
        false
      };
      return self.hand_over(cx, Some(elem), split_now);
    }
    let Some(matched) = self.eval_pred(cx, &elem)? else { return Ok(()) };
    if matched {
      if let Some(mut cur) = self.current.take() {
        if self.decision == SplitDecision::SplitAfter {
          if !cur.cancelled {
            cur.outlet.push(elem);
            cur.outlet.finish(None);
          }
          if cx.is_closed_out(OUT) {
            cx.complete_stage();
            return Ok(());
          }
          return pull_in(cx, IN);
        }
        if !cur.cancelled {
          cur.outlet.finish(None);
        }
      }
      return self.hand_over(cx, Some(elem), false);
    }
    if self.current.as_ref().is_some_and(|c| c.cancelled) {
      return pull_in(cx, IN);
    }
    if let Some(cur) = self.current.as_mut() {
      cur.outlet.push(elem);
    }
    Ok(())
  }
  fn on_control(&mut self, cx: &mut StageContext<'_>, cmd: SubstreamControl) -> Result<(), StreamError> {
    let (id, is_pull, cause) = match cmd {
      | SubstreamControl::Pull(id) => (id, true, None),
      | SubstreamControl::Cancel(id, cause) => (id, false, cause),
      | SubstreamControl::Timeout(id) => (id, false, None),
    };
    if !self.current.as_ref().is_some_and(|c| c.outlet.id() == id) {
      return Ok(());
    }
    if is_pull {
      let Some(cur) = self.current.as_mut() else {
        return Ok(());
      };
      if let Some(first) = cur.first.take() {
        cur.outlet.push(first);
        cx.set_keep_going(false);
        if cur.complete_after_first {
          cur.outlet.finish(None);
          self.current = None;
          if cx.is_closed_in(IN) || cx.is_closed_out(OUT) {
            cx.complete_stage();
          } else if cx.is_available_out(OUT) {
            pull_in(cx, IN)?;
          }
        }
        return Ok(());
      }
      cur.outlet.mark_available();
      return pull_in(cx, IN);
    }
    let fallback = StreamError::from_error(NoMoreElementsNeededError);
    let eager = self.decider.decide(cause.as_ref().unwrap_or(&fallback)) == SupervisionDirective::Stop;
    if let Some(cur) = self.current.as_mut() {
      cur.cancelled = true;
      cur.outlet.finish(None);
    }
    if cx.is_closed_in(IN) || cx.is_closed_out(OUT) || eager {
      self.close_current(None);
      cx.cancel_stage(cause);
      return Ok(());
    }
    pull_in(cx, IN)
  }
}
struct Handler<T>(SharedCore<Core<T>>);
impl<T: Send + 'static> InHandler for Handler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|c| c.on_push(cx))
  }
  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|c| {
      if let Some(cur) = c.current.as_mut() {
        if cur.first.is_some() {
          cur.complete_after_first = true;
          cx.set_keep_going(true);
          return Ok(());
        }
        cur.outlet.finish(None);
        c.current = None;
      }
      cx.complete_stage();
      Ok(())
    })
  }
  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, err: StreamError) -> Result<(), StreamError> {
    self.0.run(|c| {
      c.fail_all(cx, err);
      Ok(())
    })
  }
}
impl<T: Send + 'static> OutHandler for Handler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|c| {
      if let Some(h) = c.waiting.take() {
        return cx.push(OUT, h).map_err(StreamError::from_protocol);
      }
      if c.current.is_none() {
        pull_in(cx, IN)?;
      }
      Ok(())
    })
  }
  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.0.run(|c| {
      if c.current.is_none() || c.waiting.is_some() || c.current.as_ref().is_some_and(|s| s.cancelled) {
        c.close_current(None);
        cx.cancel_stage(cause);
      } else {
        cx.set_keep_going(true);
      }
      Ok(())
    })
  }
}
impl<T: Send + 'static> FlowStage for SplitStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let label = if self.decision == SplitDecision::SplitBefore { "splitWhen" } else { "splitAfter" };
    let shared = SharedCore::new(
      Core {
        decision: self.decision,
        predicate: self.predicate.clone(),
        decider: supervision_decider(cx),
        current: None,
        waiting: None,
        next_id: 0,
        control: None,
      },
      label,
    );
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label(label);
    logic.set_cancellation_strategy(cx.inherited().effective_cancellation_strategy());
    let cb_core = shared.clone();
    let cb = logic.async_callback(move |cx, cmd: SubstreamControl| cb_core.run(|c| c.on_control(cx, cmd)));
    shared.run(|c| {
      c.control = Some(cb);
      Ok(())
    })?;
    logic.set_in_handler(0, Box::new(Handler(shared.clone())));
    logic.set_out_handler(0, Box::new(Handler(shared.clone())));
    logic.set_post_stop_fallible(move || {
      shared.run(|c| {
        c.close_current(None);
        Ok(())
      })
    });
    Ok((logic, NotUsed))
  }
}
