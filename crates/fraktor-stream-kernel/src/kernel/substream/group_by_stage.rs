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

//! Key-partitioned substream fan-out stage (`GroupBy`, `StreamOfStreams.scala:385-575`).
use super::{
  substream_outlet::{pull_in, supervision_decider},
  SubstreamControl, SubstreamHandle, SubstreamOutlet, TooManySubstreamsOpenError,
};
use crate::kernel::{
  error::StreamError,
  operators::{FlowStage, SharedCore},
  shape::{InletId, OutletId},
  stage::{callback::AsyncCallback, CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  sync::Arc,
  traversal::NotUsed,
};
use alloc::{
  boxed::Box,
  collections::{BTreeMap, BTreeSet},
  vec,
};
use core::{mem, num::NonZeroUsize};
use fraktor_stream_kernel_domain::supervision::SupervisionDirective;
const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
type KeyDyn<T, K> = dyn Fn(&T) -> Result<K, StreamError> + Send + Sync;
type KeyFn<T, K> = Arc<KeyDyn<T, K>>;

/// Partitions incoming elements by key into bounded substreams emitted as [`SubstreamHandle`]s
/// (`StreamOfStreams.scala:385-575`).
pub struct GroupByStage<T, K> {
  max_substreams: NonZeroUsize,
  allow_closed_substream_recreation: bool,
  key_for: KeyFn<T, K>,
}
impl<T, K> GroupByStage<T, K> {
  /// Creates a `GroupByStage` with `max_substreams` capacity and closed-substream recreation disabled.
  #[must_use]
  pub fn new(
    max_substreams: NonZeroUsize,
    key_for: impl Fn(&T) -> Result<K, StreamError> + Send + Sync + 'static,
  ) -> Self {
    let f: Box<KeyDyn<T, K>> = Box::new(key_for);
    Self { max_substreams, allow_closed_substream_recreation: false, key_for: Arc::from(f) }
  }
  /// Configures whether a closed substream key may open a fresh substream (`allowClosedSubstreamRecreation`).
  #[must_use]
  pub const fn with_allow_closed_substream_recreation(mut self, allow: bool) -> Self {
    self.allow_closed_substream_recreation = allow;
    self
  }
  /// Returns the configured maximum number of substreams.
  #[must_use]
  pub const fn max_substreams(&self) -> NonZeroUsize {
    self.max_substreams
  }
  /// Returns `true` when closed substream keys may be recreated without consuming budget.
  #[must_use]
  pub const fn allow_closed_substream_recreation(&self) -> bool {
    self.allow_closed_substream_recreation
  }
}
struct Core<T, K> {
  max_substreams: usize,
  allow_recreation: bool,
  key_for: KeyFn<T, K>,
  decider: SupervisionDecider,
  active: BTreeMap<K, (SubstreamOutlet<T>, Option<T>)>,
  closed: BTreeSet<K>,
  waiting: Option<SubstreamHandle<T>>,
  next_elem: Option<(K, T)>,
  next_id: u64,
  control: Option<AsyncCallback<SubstreamControl>>,
}
impl<T: Send + 'static, K: Ord + Clone + Send + 'static> Core<T, K> {
  fn clear_active(&mut self, fail: Option<StreamError>) {
    for (_, (mut o, _)) in mem::take(&mut self.active) {
      o.finish(fail.clone());
    }
    self.waiting = None;
  }
  fn try_complete_all(&mut self, cx: &mut StageContext<'_>) -> bool {
    let pending_first = self.active.values().any(|(_, f)| f.is_some());
    if !self.active.is_empty() && (self.next_elem.is_some() || pending_first) {
      return false;
    }
    self.clear_active(None);
    cx.complete_stage();
    true
  }
  fn try_cancel(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> bool {
    if !self.active.is_empty() && !(self.active.len() == 1 && self.waiting.is_some()) {
      return false;
    }
    self.clear_active(None);
    cx.cancel_stage(cause);
    true
  }
  fn supervise(&mut self, cx: &mut StageContext<'_>, err: StreamError) -> Result<(), StreamError> {
    if self.decider.decide(&err) == SupervisionDirective::Stop {
      self.clear_active(Some(err.clone()));
      self.next_elem = None;
      cx.fail_stage(err);
      return Ok(());
    }
    pull_in(cx, IN)
  }
  fn open(&mut self, cx: &mut StageContext<'_>, key: K, elem: T) -> Result<(), StreamError> {
    if cx.is_closed_out(OUT) {
      return pull_in(cx, IN);
    }
    let cb = self.control.clone().ok_or_else(|| StreamError::from_message("control unset"))?;
    let id = self.next_id;
    self.next_id = id.checked_add(1).ok_or_else(|| StreamError::from_message("id exhausted"))?;
    let (outlet, handle) = SubstreamOutlet::pair(id, cb);
    self.active.insert(key, (outlet, Some(elem)));
    cx.set_keep_going(true);
    if cx.is_available_out(OUT) {
      return cx.push(OUT, handle).map_err(StreamError::from_protocol);
    }
    self.waiting = Some(handle);
    Ok(())
  }
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let Some(handle) = self.waiting.take() {
      return cx.push(OUT, handle).map_err(StreamError::from_protocol);
    }
    if let Some((k, _)) = &self.next_elem {
      if self.active.get(k).is_some_and(|(o, _)| o.is_available()) {
        if let Some((owner, val)) = self.next_elem.take() {
          if let Some((o, _)) = self.active.get_mut(&owner) {
            o.push(val);
          }
        }
      }
      return Ok(());
    }
    pull_in(cx, IN)
  }
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<T>(IN)?;
    let key = match (self.key_for)(&elem) {
      | Ok(k) => k,
      | Err(e) => return self.supervise(cx, e),
    };
    if let Some((o, _)) = self.active.get_mut(&key) {
      if o.is_available() {
        o.push(elem);
      } else {
        self.next_elem = Some((key, elem));
      }
      return Ok(());
    }
    if self.closed.contains(&key) {
      return pull_in(cx, IN);
    }
    if self.active.len().saturating_add(self.closed.len()) >= self.max_substreams {
      return self.supervise(cx, StreamError::from_error(TooManySubstreamsOpenError::new(self.max_substreams)));
    }
    self.open(cx, key, elem)
  }
  fn close_entry(&mut self, key: &K) {
    if let Some((mut o, _)) = self.active.remove(key) {
      o.finish(None);
    }
    if !self.allow_recreation {
      self.closed.insert(key.clone());
    }
  }
  fn on_control(&mut self, cx: &mut StageContext<'_>, cmd: SubstreamControl) -> Result<(), StreamError> {
    let (id, is_pull, cause) = match cmd {
      | SubstreamControl::Pull(id) => (id, true, None),
      | SubstreamControl::Cancel(id, cause) => (id, false, cause),
      | SubstreamControl::Timeout(id) => (id, false, None),
    };
    let Some(key) = self.active.iter().find_map(|(k, (o, _))| (o.id() == id).then(|| k.clone())) else {
      return Ok(());
    };
    if !is_pull {
      if self.next_elem.as_ref().is_some_and(|(o, _)| *o == key) {
        self.next_elem = None;
      }
      self.close_entry(&key);
      if cx.is_closed_out(OUT) && self.try_cancel(cx, cause) {
        return Ok(());
      }
      if cx.is_closed_in(IN) {
        self.try_complete_all(cx);
      } else if self.next_elem.is_none() && self.waiting.is_none() {
        pull_in(cx, IN)?;
      }
      return Ok(());
    }
    let Some((o, first)) = self.active.get_mut(&key) else {
      return Ok(());
    };
    if let Some(elem) = first.take() {
      o.push(elem);
      if !self.active.values().any(|(_, f)| f.is_some()) && !cx.is_closed_in(IN) && !cx.is_closed_out(OUT) {
        cx.set_keep_going(false);
      }
    } else if self.next_elem.as_ref().is_some_and(|(ow, _)| *ow == key) {
      if let Some((_, val)) = self.next_elem.take() {
        if let Some((o, _)) = self.active.get_mut(&key) {
          o.push(val);
        }
      }
    } else {
      o.mark_available();
      if self.next_elem.is_none() && self.waiting.is_none() {
        pull_in(cx, IN)?;
      }
    }
    if cx.is_closed_in(IN) && !self.next_elem.as_ref().is_some_and(|(ow, _)| *ow == key) {
      self.close_entry(&key);
      self.try_complete_all(cx);
    }
    Ok(())
  }
}
struct Handler<T, K>(SharedCore<Core<T, K>>);
impl<T: Send + 'static, K: Ord + Clone + Send + 'static> InHandler for Handler<T, K> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|c| c.on_push(cx))
  }
  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|c| {
      if !c.try_complete_all(cx) {
        cx.set_keep_going(true);
      }
      Ok(())
    })
  }
  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, err: StreamError) -> Result<(), StreamError> {
    self.0.run(|c| {
      c.clear_active(Some(err.clone()));
      c.next_elem = None;
      cx.fail_stage(err);
      Ok(())
    })
  }
}
impl<T: Send + 'static, K: Ord + Clone + Send + 'static> OutHandler for Handler<T, K> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|c| c.on_pull(cx))
  }
  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.0.run(|c| {
      if !c.try_cancel(cx, cause) {
        cx.set_keep_going(true);
      }
      Ok(())
    })
  }
}
impl<T: Send + 'static, K: Ord + Clone + Send + Sync + 'static> FlowStage for GroupByStage<T, K> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let shared = SharedCore::new(
      Core {
        max_substreams: self.max_substreams.get(),
        allow_recreation: self.allow_closed_substream_recreation,
        key_for: self.key_for.clone(),
        decider: supervision_decider(cx),
        active: BTreeMap::new(),
        closed: BTreeSet::new(),
        waiting: None,
        next_elem: None,
        next_id: 0,
        control: None,
      },
      "groupBy",
    );
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("groupBy");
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
        c.clear_active(None);
        c.next_elem = None;
        Ok(())
      })
    });
    Ok((logic, NotUsed))
  }
}
