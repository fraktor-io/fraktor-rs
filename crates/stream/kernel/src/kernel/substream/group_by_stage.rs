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
  source::{SubSource, SubSourceOutlet, SubSourceOutletHandler},
  substream_outlet::pull_in,
  TooManySubstreamsOpenError,
};
use crate::kernel::{
  async_time::{StageTimerRegistry, StageTimers, TimerHandler, TimerKey},
  attributes::{Attributes, SubscriptionTimeoutAttribute},
  buffer::{release, release_each},
  error::StreamError,
  io::IllegalArgumentError,
  operators::{FlowStage, SharedCore, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  supervision::{SupervisionDecider, SupervisionRuling},
  sync::Arc,
  traversal::NotUsed,
};
use alloc::{
  boxed::Box,
  collections::{BTreeMap, BTreeSet},
  format, vec,
};
use core::{mem, time::Duration};
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_domain::substream::TimerNumbers;
const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
type KeyDyn<T, K> = dyn Fn(&T) -> Result<K, StreamError> + Send + Sync;
type KeyFn<T, K> = Arc<KeyDyn<T, K>>;

/// Partitions incoming elements by key into bounded substreams emitted as [`SubSource`]s
/// (`StreamOfStreams.scala:385-575`).
pub struct GroupByStage<T, K> {
  max_substreams: usize,
  allow_closed_substream_recreation: bool,
  key_for: KeyFn<T, K>,
}
impl<T, K> GroupByStage<T, K> {
  /// Creates a `GroupByStage` with `max_substreams` capacity and closed-substream recreation disabled.
  #[must_use]
  pub fn new(max_substreams: usize, key_for: impl Fn(&T) -> Result<K, StreamError> + Send + Sync + 'static) -> Self {
    let f: Box<KeyDyn<T, K>> = Box::new(key_for);
    Self { max_substreams, allow_closed_substream_recreation: false, key_for: Arc::from(f) }
  }
  /// Like [`new`](Self::new), where `None` stands for Pekko's `null` key and fails with
  /// [`IllegalArgumentError`] (`require(key != null, "Key cannot be null")`,
  /// `StreamOfStreams.scala:474`).
  #[must_use]
  pub fn new_optional(max_substreams: usize, key_for: impl Fn(&T) -> Option<K> + Send + Sync + 'static) -> Self {
    Self::new(max_substreams, move |elem| {
      key_for(elem)
        .ok_or_else(|| StreamError::from_error(IllegalArgumentError::requirement_failed("Key cannot be null")))
    })
  }
  /// Configures whether a closed substream key may open a fresh substream (`allowClosedSubstreamRecreation`).
  #[must_use]
  pub const fn with_allow_closed_substream_recreation(mut self, allow: bool) -> Self {
    self.allow_closed_substream_recreation = allow;
    self
  }
  /// Returns the configured maximum number of substreams.
  #[must_use]
  pub const fn max_substreams(&self) -> usize {
    self.max_substreams
  }
  /// Returns `true` when closed substream keys may be recreated without consuming budget.
  #[must_use]
  pub const fn allow_closed_substream_recreation(&self) -> bool {
    self.allow_closed_substream_recreation
  }
}
struct Core<T, K> {
  timers: StageTimers,
  subscription_timeout: Duration,
  max_substreams: usize,
  allow_recreation: bool,
  key_for: KeyFn<T, K>,
  decider: SupervisionDecider,
  /// The newest substream of each key (`activeSubstreamsMap`). The subscription timeout takes a
  /// substream out; the source that downstream has goes on working.
  active: DropOneByOne<BTreeMap<K, SubSourceOutlet<T>>>,
  closed: DropOneByOne<BTreeSet<K>>,
  /// The substream that waits for demand on `out` (`substreamWaitingToBePushed`).
  waiting: Option<(K, SubSource<T>)>,
  next_elem: Option<(K, T)>,
  /// How many substreams did not get their first element yet, whether they are active or not
  /// (`firstPushCounter`).
  first_pushes: usize,
  /// The substreams that had to wait for demand on `out` and were not pulled yet
  /// (`substreamsJustStared`).
  just_started: BTreeSet<u64>,
  next_id: u64,
  /// The booked subscription timer of each key.
  booked: DropOneByOne<BTreeMap<K, TimerKey>>,
  /// Gives out the numbers in `booked`, and takes back each number that leaves it.
  timer_numbers: TimerNumbers,
}
impl<T, K> Drop for Core<T, K> {
  fn drop(&mut self) {
    self.release_substreams();
  }
}
impl<T, K> Core<T, K> {
  /// Takes the open substreams off the map.
  fn take_active(&mut self) -> impl Iterator<Item = SubSourceOutlet<T>> {
    mem::take(&mut self.active).into_iter().map(|(key, outlet)| {
      release(key);
      outlet
    })
  }
  /// Lets go of the held element and of its key, each of which may run a destructor of the user.
  fn release_held(&mut self) {
    if let Some((key, elem)) = self.next_elem.take() {
      release(key);
      release(elem);
    }
  }
  /// Closes the substreams that are still open.
  fn release_substreams(&mut self) {
    release_each(self.take_active());
    if let Some((key, source)) = self.waiting.take() {
      release(key);
      release(source);
    }
    self.release_held();
  }
}
impl<T: Send + 'static, K: Ord + Clone + Send + 'static> Core<T, K> {
  /// `scheduleOnce(key, timeout)`: replaces a timer that the key still has.
  fn book_timeout(&mut self, key: K) -> Result<(), StreamError> {
    let current = self.booked.get(&key).map(|timer| timer.id());
    let Some(timer) = self.timer_numbers.book(current).map(TimerKey::new) else { return Ok(()) };
    if let Some(booked) = self.booked.get_mut(&key) {
      *booked = timer;
      release(key);
    } else {
      self.booked.insert(key, timer);
    }
    self.timers.schedule_once(timer, self.subscription_timeout).map_err(StreamError::from_error)
  }
  /// Takes the timer of `key` off the map and gives its number back.
  fn unbook(&mut self, key: &K) -> Option<TimerKey> {
    let (booked, timer) = self.booked.remove_entry(key)?;
    release(booked);
    self.timer_numbers.release(timer.id());
    Some(timer)
  }
  fn cancel_timeout(&mut self, key: &K) {
    if let Some(timer) = self.unbook(key) {
      self.timers.cancel(timer);
    }
  }
  /// Hands a substream to downstream and books its subscription timeout
  /// (`push(out, ...); scheduleOnce(key, timeout)`, `StreamOfStreams.scala:447-449` and `:500-502`).
  fn hand_over(&mut self, cx: &mut StageContext<'_>, key: K, source: SubSource<T>) -> Result<(), StreamError> {
    cx.push(OUT, source).map_err(StreamError::from_protocol)?;
    self.book_timeout(key)?;
    Ok(())
  }
  fn try_complete_all(&mut self, cx: &mut StageContext<'_>) -> bool {
    if !self.active.is_empty() && (self.next_elem.is_some() || self.first_pushes > 0) {
      return false;
    }
    for outlet in self.take_active() {
      outlet.complete();
      release(outlet);
    }
    cx.complete_stage();
    true
  }
  fn try_cancel(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> bool {
    if !self.active.is_empty() && !(self.active.len() == 1 && self.waiting.is_some()) {
      return false;
    }
    cx.cancel_stage(cause);
    true
  }
  fn fail(&mut self, cx: &mut StageContext<'_>, error: StreamError) {
    for outlet in self.take_active() {
      outlet.fail(error.clone());
      release(outlet);
    }
    cx.fail_stage(error);
  }
  fn supervise(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    if let SupervisionRuling::Fail(error) = self.decider.rule(error)? {
      self.fail(cx, error);
      return Ok(());
    }
    pull_in(cx, IN)
  }
  /// `needToPull` with the pull that follows it.
  fn pull_if_needed(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.next_elem.is_none() && self.waiting.is_none() {
      pull_in(cx, IN)?;
    }
    Ok(())
  }
  /// `runSubstream`.
  fn open(&mut self, cx: &mut StageContext<'_>, shared: &SharedCore<Self>, key: K, elem: T) -> Result<(), StreamError> {
    let id = self.next_id;
    self.next_id = id.checked_add(1).ok_or_else(|| StreamError::from_message("id exhausted"))?;
    let demand = SubstreamDemand { shared: shared.clone(), id, key: Some(key.clone()), first: Some(elem) };
    let outlet = SubSourceOutlet::new(cx, format!("GroupBySource {}", self.next_id), demand);
    let source = outlet.source();
    self.active.insert(key.clone(), outlet);
    self.first_pushes += 1;
    if cx.is_available_out(OUT) {
      return self.hand_over(cx, key, source);
    }
    cx.set_keep_going(true);
    self.just_started.insert(id);
    self.waiting = Some((key, source));
    Ok(())
  }
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let Some((key, source)) = self.waiting.take() {
      return self.hand_over(cx, key, source);
    }
    let Some((key, elem)) = self.next_elem.take() else { return pull_in(cx, IN) };
    // Pekko dereferences the missing substream here, and the exception fails the stage.
    let owner =
      self.active.get(&key).ok_or_else(|| StreamError::from_message("the substream of the held element timed out"))?;
    if owner.is_available() {
      release(key);
      return owner.push(elem);
    }
    self.next_elem = Some((key, elem));
    Ok(())
  }
  fn on_push(&mut self, cx: &mut StageContext<'_>, shared: &SharedCore<Self>) -> Result<(), StreamError> {
    let elem = cx.grab::<T>(IN)?;
    let key = match StreamError::catching(|| (self.key_for)(&elem)).unwrap_or_else(Err) {
      | Ok(key) => key,
      | Err(error) => {
        release(elem);
        return self.supervise(cx, error);
      },
    };
    if let Some(outlet) = self.active.get(&key) {
      if outlet.is_available() {
        release(key);
        return outlet.push(elem);
      }
      self.next_elem = Some((key, elem));
      return Ok(());
    }
    if self.closed.contains(&key) {
      release(key);
      release(elem);
      return pull_in(cx, IN);
    }
    if self.active.len().saturating_add(self.closed.len()) >= self.max_substreams {
      release(key);
      release(elem);
      return self.supervise(cx, StreamError::no_stack_trace(TooManySubstreamsOpenError::new(self.max_substreams)));
    }
    self.open(cx, shared, key, elem)
  }
  /// Takes the substream of `key` off the map and, without recreation, retires the key.
  fn forget(&mut self, key: &K) {
    if let Some((active, outlet)) = self.active.remove_entry(key) {
      release(active);
      release(outlet);
    }
    if !self.allow_recreation && !self.closed.contains(key) {
      self.closed.insert(key.clone());
    }
  }
  fn holds_element_for(&self, key: &K) -> bool {
    self.next_elem.as_ref().is_some_and(|(owner, _)| owner == key)
  }
  /// `onTimer` (`StreamOfStreams.scala:511-520`): the stage only forgets the substream. It keeps an
  /// element that it holds for the substream, and does not pull `in`.
  fn on_timer(&mut self, cx: &mut StageContext<'_>, timer: TimerKey) {
    let late = self.booked.iter().find_map(|(key, booked)| (*booked == timer).then(|| key.clone()));
    let Some(key) = late else { return };
    self.unbook(&key);
    if self.active.contains_key(&key) {
      self.forget(&key);
      if cx.is_closed_in(IN) {
        self.try_complete_all(cx);
      }
    }
    release(key);
  }
}
/// What the consumer of one substream asks for (`SubstreamSource`, `StreamOfStreams.scala:524-569`).
///
/// It answers for a substream that the stage has forgotten too. Like Pekko, it finds the timer, the
/// held element and the entry in the map by the key, which a newer substream may have by then.
struct SubstreamDemand<T, K> {
  shared: SharedCore<Core<T, K>>,
  id: u64,
  /// `None` only while the handler is dropped.
  key: Option<K>,
  /// The element that opened the substream, until its first pull (`firstElement`).
  first: Option<T>,
}
impl<T, K> Drop for SubstreamDemand<T, K> {
  fn drop(&mut self) {
    release(self.key.take());
    release(self.first.take());
  }
}
impl<T: Send + 'static, K: Ord + Clone + Send + 'static> SubSourceOutletHandler<T> for SubstreamDemand<T, K> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>, outlet: &SubSourceOutlet<T>) -> Result<(), StreamError> {
    let Self { shared, id, key: Some(key), first } = self else { return Ok(()) };
    shared.run(|core| {
      core.cancel_timeout(key);
      if let Some(elem) = first.take() {
        core.first_pushes -= 1;
        outlet.push(elem)?;
        core.just_started.remove(id);
        if core.just_started.is_empty() {
          cx.set_keep_going(false);
        }
      } else if core.holds_element_for(key) {
        if let Some((_, elem)) = core.next_elem.take() {
          outlet.push(elem)?;
        }
      } else {
        core.pull_if_needed(cx)?;
      }
      if cx.is_closed_in(IN) && !core.holds_element_for(key) {
        outlet.complete();
        core.forget(key);
        core.try_complete_all(cx);
      }
      Ok(())
    })
  }

  fn on_downstream_finish(
    &mut self,
    cx: &mut StageContext<'_>,
    _outlet: &SubSourceOutlet<T>,
    cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    let Self { shared, key: Some(key), first, .. } = self else { return Ok(()) };
    shared.run(|core| {
      if core.holds_element_for(key) {
        core.release_held();
      }
      if let Some(elem) = first.take() {
        core.first_pushes -= 1;
        release(elem);
      }
      core.forget(key);
      if cx.is_closed_out(OUT) {
        core.try_cancel(cx, cause);
      }
      if cx.is_closed_in(IN) {
        core.try_complete_all(cx);
        return Ok(());
      }
      core.pull_if_needed(cx)
    })
  }
}
struct Handler<T, K>(SharedCore<Core<T, K>>);
impl<T: Send + 'static, K: Ord + Clone + Send + 'static> InHandler for Handler<T, K> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|core| core.on_push(cx, &self.0))
  }
  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|core| {
      if !core.try_complete_all(cx) {
        cx.set_keep_going(true);
      }
      Ok(())
    })
  }
  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.run(|core| {
      core.fail(cx, error);
      Ok(())
    })
  }
}
impl<T: Send + 'static, K: Ord + Clone + Send + 'static> OutHandler for Handler<T, K> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|core| core.on_pull(cx))
  }
  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.0.run(|core| {
      if !core.try_cancel(cx, cause) {
        cx.set_keep_going(true);
      }
      Ok(())
    })
  }
}
impl<T: Send + 'static, K: Ord + Clone + Send + 'static> TimerHandler for Handler<T, K> {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, key: TimerKey) -> Result<(), StreamError> {
    self.0.run(|core| {
      core.on_timer(cx, key);
      Ok(())
    })
  }
}
impl<T: Send + 'static, K: Ord + Clone + Send + 'static> GroupByStage<T, K> {
  /// Builds the stage at `stage_id`, wired to `in_conn` and `out_conn`, with its subscription timers
  /// in `registry` and its subscription timeout, supervision and cancellation strategy read from
  /// `inherited`.
  ///
  /// The stage forgets a substream that is not pulled within the subscription timeout, counted from
  /// the push of its [`SubSource`]: a completed stream no longer waits for it. The source itself
  /// still works afterwards, and an element that the stage holds for it still blocks the other
  /// substreams. As in Pekko, the timeout applies whatever the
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
        max_substreams: self.max_substreams,
        allow_recreation: self.allow_closed_substream_recreation,
        key_for: self.key_for.clone(),
        decider: inherited.supervision_decider(),
        active: DropOneByOne(BTreeMap::new()),
        closed: DropOneByOne(BTreeSet::new()),
        waiting: None,
        next_elem: None,
        first_pushes: 0,
        just_started: BTreeSet::new(),
        next_id: 0,
        booked: DropOneByOne(BTreeMap::new()),
        timer_numbers: TimerNumbers::new(),
      },
      "groupBy",
    );
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("groupBy");
    logic.set_attributes(inherited);
    logic.set_in_handler(0, Box::new(Handler(shared.clone())));
    logic.set_out_handler(0, Box::new(Handler(shared.clone())));
    registry.attach(stage_id, Box::new(Handler(shared.clone())));
    let timers = registry.stage_timers(stage_id);
    logic.set_post_stop_fallible(move || {
      timers.release();
      shared.run(|core| {
        core.release_substreams();
        Ok(())
      })
    });
    Ok(logic)
  }
}

impl<T: Send + 'static, K: Ord + Clone + Send + 'static> TypedFlowStage for GroupByStage<T, K> {
  type In = T;
  type Out = SubSource<T>;
}

impl<T: Send + 'static, K: Ord + Clone + Send + 'static> FlowStage for GroupByStage<T, K> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let (Some(registry), Some(stage_id)) = (cx.env().timers(), cx.stage_id()) else {
      return Err(StreamError::from_message("groupBy needs the stage timers of a running stream"));
    };
    Ok((self.build_stage_logic(stage_id, in_conn, out_conn, registry, cx.inherited())?, NotUsed))
  }
}
