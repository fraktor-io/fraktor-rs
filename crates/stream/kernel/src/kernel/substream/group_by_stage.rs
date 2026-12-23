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
  substream_outlet::pull_in, SubstreamControl, SubstreamHandle, SubstreamOutlet, TooManySubstreamsOpenError,
};
use crate::{
  async_time::{StageTimerRegistry, StageTimers, TimerHandler, TimerKey},
  kernel::{
    attributes::{Attributes, SubscriptionTimeoutAttribute},
    error::{StreamError, SubscriptionTimeoutError},
    operators::SharedCore,
    shape::{InletId, OutletId},
    stage::{callback::AsyncCallback, InHandler, OutHandler, StageContext, StageLogic},
    supervision::SupervisionDecider,
    sync::Arc,
  },
};
use alloc::{
  boxed::Box,
  collections::{BTreeMap, BTreeSet},
  format, vec,
};
use core::{mem, num::NonZeroUsize, time::Duration};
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
/// One open substream (`SubstreamSource`).
struct Open<T> {
  outlet: SubstreamOutlet<T>,
  /// The element that opened the substream, until its first pull (`firstElement`).
  first: Option<T>,
  /// The subscription timer that runs from the push of the handle to its first pull. The keys of
  /// the timers of one stage are the lowest free ones, so they stay bounded by the open substreams.
  timer: Option<TimerKey>,
}
struct Core<T, K> {
  timers: StageTimers,
  subscription_timeout: Duration,
  max_substreams: usize,
  allow_recreation: bool,
  key_for: KeyFn<T, K>,
  decider: SupervisionDecider,
  active: BTreeMap<K, Open<T>>,
  closed: BTreeSet<K>,
  waiting: Option<SubstreamHandle<T>>,
  next_elem: Option<(K, T)>,
  next_id: u64,
  control: Option<AsyncCallback<SubstreamControl>>,
}
impl<T: Send + 'static, K: Ord + Clone + Send + 'static> Core<T, K> {
  fn clear_active(&mut self, fail: Option<StreamError>) {
    for (_, mut open) in mem::take(&mut self.active) {
      self.cancel_timeout(&mut open);
      open.outlet.finish(fail.clone());
    }
    self.waiting = None;
  }
  /// Hands a substream to downstream and books its subscription timeout
  /// (`push(out, ...); scheduleOnce(key, timeout)`, `StreamOfStreams.scala:447-449` and `:500-502`).
  fn hand_over(&mut self, cx: &mut StageContext<'_>, handle: SubstreamHandle<T>) -> Result<(), StreamError> {
    let id = handle.id();
    cx.push(OUT, handle).map_err(StreamError::from_protocol)?;
    let booked: BTreeSet<TimerKey> = self.active.values().filter_map(|open| open.timer).collect();
    let free = (0..).map(TimerKey::new).find(|key| !booked.contains(key));
    if let (Some(open), Some(timer)) = (self.active.values_mut().find(|open| open.outlet.id() == id), free) {
      open.timer = Some(timer);
      self.timers.schedule_once(timer, self.subscription_timeout);
    }
    Ok(())
  }
  fn cancel_timeout(&self, open: &mut Open<T>) {
    if let Some(timer) = open.timer.take() {
      self.timers.cancel(timer);
    }
  }
  fn try_complete_all(&mut self, cx: &mut StageContext<'_>) -> bool {
    let pending_first = self.active.values().any(|open| open.first.is_some());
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
    self.active.insert(key, Open { outlet, first: Some(elem), timer: None });
    cx.set_keep_going(true);
    if cx.is_available_out(OUT) {
      return self.hand_over(cx, handle);
    }
    self.waiting = Some(handle);
    Ok(())
  }
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let Some(handle) = self.waiting.take() {
      return self.hand_over(cx, handle);
    }
    if let Some((k, _)) = &self.next_elem {
      if self.active.get(k).is_some_and(|open| open.outlet.is_available()) {
        if let Some((owner, val)) = self.next_elem.take() {
          if let Some(open) = self.active.get_mut(&owner) {
            open.outlet.push(val);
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
    if let Some(open) = self.active.get_mut(&key) {
      if open.outlet.is_available() {
        open.outlet.push(elem);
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
  fn close_entry(&mut self, key: &K, failure: Option<StreamError>) {
    if let Some(mut open) = self.active.remove(key) {
      self.cancel_timeout(&mut open);
      open.outlet.finish(failure);
    }
    if !self.allow_recreation {
      self.closed.insert(key.clone());
    }
  }
  /// Closes the substream of `key`, which its consumer cancelled with `cause` or never pulled
  /// (`failure`), and lets the stage go on without it (`onDownstreamFinish`, `onTimer`).
  ///
  /// Pekko's `onTimer` (`StreamOfStreams.scala:511-520`) only forgets the substream. An element that
  /// the stage holds for it, or a cancelled `out`, then stalls the stage for good. Here the timeout
  /// does what a cancellation does.
  fn close_substream(
    &mut self,
    cx: &mut StageContext<'_>,
    key: &K,
    cause: Option<StreamError>,
    failure: Option<StreamError>,
  ) -> Result<(), StreamError> {
    if self.next_elem.as_ref().is_some_and(|(owner, _)| owner == key) {
      self.next_elem = None;
    }
    self.close_entry(key, failure);
    if cx.is_closed_out(OUT) && self.try_cancel(cx, cause) {
      return Ok(());
    }
    if cx.is_closed_in(IN) {
      self.try_complete_all(cx);
    } else if self.next_elem.is_none() && self.waiting.is_none() {
      pull_in(cx, IN)?;
    }
    Ok(())
  }
  /// The consumer of a substream did not pull it in time (`onTimer`).
  fn on_timer(&mut self, cx: &mut StageContext<'_>, timer: TimerKey) -> Result<(), StreamError> {
    let late = self.active.iter().find_map(|(key, open)| (open.timer == Some(timer)).then(|| key.clone()));
    let Some(key) = late else { return Ok(()) };
    let failure = StreamError::from_error(SubscriptionTimeoutError::new(format!(
      "Substream Source has not been materialized in {:?}",
      self.subscription_timeout
    )));
    self.close_substream(cx, &key, None, Some(failure))
  }
  fn on_control(&mut self, cx: &mut StageContext<'_>, cmd: SubstreamControl) -> Result<(), StreamError> {
    let (id, is_pull, cause) = match cmd {
      | SubstreamControl::Pull(id) => (id, true, None),
      | SubstreamControl::Cancel(id, cause) => (id, false, cause),
      | SubstreamControl::Timeout(id) => (id, false, None),
    };
    let Some(key) = self.active.iter().find_map(|(k, open)| (open.outlet.id() == id).then(|| k.clone())) else {
      return Ok(());
    };
    if !is_pull {
      return self.close_substream(cx, &key, cause, None);
    }
    let Some(open) = self.active.get_mut(&key) else {
      return Ok(());
    };
    if let Some(timer) = open.timer.take() {
      self.timers.cancel(timer);
    }
    if let Some(elem) = open.first.take() {
      open.outlet.push(elem);
      if !self.active.values().any(|open| open.first.is_some()) && !cx.is_closed_in(IN) && !cx.is_closed_out(OUT) {
        cx.set_keep_going(false);
      }
    } else if self.next_elem.as_ref().is_some_and(|(ow, _)| *ow == key) {
      if let Some((_, val)) = self.next_elem.take() {
        if let Some(open) = self.active.get_mut(&key) {
          open.outlet.push(val);
        }
      }
    } else {
      open.outlet.mark_available();
      if self.next_elem.is_none() && self.waiting.is_none() {
        pull_in(cx, IN)?;
      }
    }
    if cx.is_closed_in(IN) && !self.next_elem.as_ref().is_some_and(|(ow, _)| *ow == key) {
      self.close_entry(&key, None);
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
impl<T: Send + 'static, K: Ord + Clone + Send + 'static> TimerHandler for Handler<T, K> {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, key: TimerKey) -> Result<(), StreamError> {
    self.0.run(|c| c.on_timer(cx, key))
  }
}
impl<T: Send + 'static, K: Ord + Clone + Send + 'static> GroupByStage<T, K> {
  /// Builds the stage at `stage_id`, wired to `in_conn` and `out_conn`, with its subscription timers
  /// in `registry` and its subscription timeout, supervision and cancellation strategy read from
  /// `inherited`.
  ///
  /// A substream that is not pulled within the subscription timeout, counted from the push of its
  /// [`SubstreamHandle`], fails with [`SubscriptionTimeoutError`] and is closed, so it cannot hold up
  /// the other substreams. As in Pekko, the timeout applies whatever the
  /// [`SubscriptionTimeoutMode`](crate::kernel::attributes::SubscriptionTimeoutMode) is.
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] when `inherited` lacks the mandatory
  /// [`SubscriptionTimeoutAttribute`].
  pub fn build_stage_logic(
    &self,
    stage_id: usize,
    in_conn: usize,
    out_conn: usize,
    registry: &StageTimerRegistry,
    inherited: &Attributes,
  ) -> Result<StageLogic, StreamError> {
    let timeout = inherited.mandatory_attribute::<SubscriptionTimeoutAttribute>()?.timeout_millis();
    let shared = SharedCore::new(
      Core {
        timers: registry.stage_timers(stage_id),
        subscription_timeout: Duration::from_millis(timeout),
        max_substreams: self.max_substreams.get(),
        allow_recreation: self.allow_closed_substream_recreation,
        key_for: self.key_for.clone(),
        decider: inherited.supervision_decider(),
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
    logic.set_attributes(inherited);
    let cb_core = shared.clone();
    let cb = logic.async_callback(move |cx, cmd: SubstreamControl| cb_core.run(|c| c.on_control(cx, cmd)));
    shared.run(|c| {
      c.control = Some(cb);
      Ok(())
    })?;
    logic.set_in_handler(0, Box::new(Handler(shared.clone())));
    logic.set_out_handler(0, Box::new(Handler(shared.clone())));
    registry.attach(stage_id, Box::new(Handler(shared.clone())));
    let timers = registry.stage_timers(stage_id);
    logic.set_post_stop_fallible(move || {
      timers.release();
      shared.run(|c| {
        c.clear_active(None);
        c.next_elem = None;
        Ok(())
      })
    });
    Ok(logic)
  }
}
