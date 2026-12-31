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

//! Prefix and tail split of a stream (`PrefixAndTail`, `StreamOfStreams.scala:269-380`).

use alloc::{boxed::Box, format, string::ToString, vec, vec::Vec};
use core::{marker::PhantomData, mem, time::Duration};

use fraktor_actor_kernel::kernel::actor::logging::{LogClass, LogLevel, LogPublisher};
use fraktor_stream_domain::substream::TimeoutLength;

use crate::kernel::{
  async_time::{StageTimerRegistry, StageTimers, TimerHandler, TimerKey},
  attributes::{Attributes, SubscriptionTimeoutAttribute, SubscriptionTimeoutMode},
  buffer::ElementBuffer,
  error::StreamError,
  operators::{FlowStage, SharedCore, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  substream::{
    source::{SubSource, SubSourceOutlet, SubSourceOutletHandler},
    substream_outlet::pull_in,
  },
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const SUBSCRIPTION_TIMER: TimerKey = TimerKey::STAGE;
/// Name of the outlet that feeds the tail (`StreamOfStreams.scala:322`).
const TAIL_SOURCE: &str = "TailSource";

/// Emits the first `n` elements together with a [`SubSource`] of the remaining elements
/// (`prefixAndTail`), then completes its outlet.
///
/// The tail must be materialized within the [`SubscriptionTimeoutAttribute`] timeout. In
/// `Cancel` mode an unmaterialized tail then times out and the stage completes. In `Warn` mode
/// a warning is logged through the materializer's event stream while leaving the tail open, and
/// `Noop` leaves the tail open without logging.
pub struct PrefixAndTailStage<T> {
  n: usize,
  element: PhantomData<fn() -> T>,
}

impl<T> PrefixAndTailStage<T> {
  /// Creates the stage taking a prefix of `n` elements (`PrefixAndTail(n)`).
  #[must_use]
  pub const fn new(n: usize) -> Self {
    Self { n, element: PhantomData }
  }
}

struct Core<T> {
  n: usize,
  left: usize,
  prefix: Option<ElementBuffer<T>>,
  tail: Option<SubSourceOutlet<T>>,
  timers: StageTimers,
  timeout: Duration,
  mode: SubscriptionTimeoutMode,
}

impl<T: Send + 'static> Core<T> {
  fn open_substream(
    &mut self,
    cx: &mut StageContext<'_>,
    shared: &SharedCore<Self>,
  ) -> Result<SubSource<T>, StreamError> {
    let tail = SubSourceOutlet::new(cx, TAIL_SOURCE, TailDemand { shared: shared.clone(), subscribed: false });
    cx.set_keep_going(true);
    self.timers.schedule_once(SUBSCRIPTION_TIMER, self.timeout).map_err(StreamError::from_error)?;
    self.prefix = None;
    let source = tail.source();
    self.tail = Some(tail);
    Ok(source)
  }

  fn emit_prefix(&mut self, cx: &mut StageContext<'_>, shared: &SharedCore<Self>) -> Result<(), StreamError> {
    let prefix = self.prefix.take().map_or_else(Vec::new, |mut prefix| prefix.take_all());
    let source = self.open_substream(cx, shared)?;
    cx.push(OUT, (prefix, source)).map_err(StreamError::from_protocol)?;
    cx.complete(OUT);
    Ok(())
  }
}

struct Handler<T>(SharedCore<Core<T>>);

impl<T: Send + 'static> InHandler for Handler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(IN)?;
    self.0.run(|core| {
      let Some(prefix) = core.prefix.as_mut() else {
        return core.tail.as_ref().map_or(Ok(()), |tail| tail.push(element));
      };
      prefix.push_back(element);
      core.left = core.left.saturating_sub(1);
      if core.left == 0 {
        return core.emit_prefix(cx, &self.0);
      }
      pull_in(cx, IN)
    })
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|core| {
      if let Some(mut prefix) = core.prefix.take() {
        let empty = SubSourceOutlet::new(cx, TAIL_SOURCE, TailDemand { shared: self.0.clone(), subscribed: true });
        empty.complete();
        cx.emit(OUT, (prefix.take_all(), empty.source())).map_err(StreamError::from_protocol)?;
      } else if let Some(tail) = core.tail.as_ref().filter(|tail| !tail.is_closed()) {
        tail.complete();
      }
      cx.complete_stage();
      Ok(())
    })
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, err: StreamError) -> Result<(), StreamError> {
    self.0.run(|core| {
      match core.tail.as_ref() {
        | Some(tail) if core.prefix.is_none() => {
          if !tail.is_closed() {
            tail.fail(err);
          }
          cx.complete_stage();
        },
        | _ => cx.fail_stage(err),
      }
      Ok(())
    })
  }
}

impl<T: Send + 'static> OutHandler for Handler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|core| {
      if core.left == 0 {
        return core.emit_prefix(cx, &self.0);
      }
      pull_in(cx, IN)
    })
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.0.run(|core| {
      if core.prefix.is_some() {
        cx.cancel_stage(cause);
      }
      Ok(())
    })
  }
}

struct TailDemand<T> {
  shared: SharedCore<Core<T>>,
  subscribed: bool,
}

impl<T: Send + 'static> SubSourceOutletHandler<T> for TailDemand<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>, _outlet: &SubSourceOutlet<T>) -> Result<(), StreamError> {
    if !mem::replace(&mut self.subscribed, true) {
      cx.set_keep_going(false);
      self.shared.run(|core| {
        core.timers.cancel(SUBSCRIPTION_TIMER);
        Ok(())
      })?;
    }
    pull_in(cx, IN)
  }
}

struct SubscriptionTimer<T>(SharedCore<Core<T>>);

impl<T: Send + 'static> TimerHandler for SubscriptionTimer<T> {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, _key: TimerKey) -> Result<(), StreamError> {
    self.0.run(|core| {
      match core.mode {
        | SubscriptionTimeoutMode::Cancel => {
          if let Some(tail) = core.tail.as_ref() {
            tail.timeout(core.timeout);
            if tail.is_closed() {
              cx.complete_stage();
            }
          }
        },
        | SubscriptionTimeoutMode::Warn => {
          if let Some(supervisor) = cx.supervisor() {
            let source = format!("org.apache.pekko.stream.Materializer({})", supervisor.actor_ref().path());
            let logger = LogPublisher::new(supervisor.event_stream(), &source, LogClass::new(0));
            if logger.is_enabled(LogLevel::Warning) {
              let timeout = TimeoutLength::from(core.timeout).to_string();
              let prefix_n = core.n.to_string();
              logger.log(
                LogLevel::Warning,
                "Substream subscription timeout triggered after {} in prefixAndTail({}).",
                &[timeout.as_str(), prefix_n.as_str()],
              );
            }
          }
        },
        | SubscriptionTimeoutMode::Noop => {},
      }
      Ok(())
    })
  }
}

impl<T: Send + 'static> PrefixAndTailStage<T> {
  /// Builds the stage at `stage_id`, wired to `in_conn` and `out_conn`, with its subscription
  /// timer in `registry` and its subscription timeout and cancellation strategy read from
  /// `inherited`.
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
    let attribute = inherited.mandatory_attribute::<SubscriptionTimeoutAttribute>()?;
    let shared = SharedCore::new(
      Core {
        n: self.n,
        left: self.n,
        prefix: Some(ElementBuffer::<T>::with_capacity(self.n)),
        tail: None,
        timers: registry.stage_timers(stage_id),
        timeout: Duration::from_millis(attribute.timeout_millis()),
        mode: attribute.mode(),
      },
      "prefixAndTail",
    );
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("prefixAndTail");
    logic.set_attributes(inherited);
    logic.set_in_handler(IN.index(), Box::new(Handler(shared.clone())));
    logic.set_out_handler(OUT.index(), Box::new(Handler(shared.clone())));
    registry.install(&mut logic, stage_id, Box::new(SubscriptionTimer(shared)));
    Ok(logic)
  }
}

impl<T: Send + 'static> TypedFlowStage for PrefixAndTailStage<T> {
  type In = T;
  type Out = (Vec<T>, SubSource<T>);
}

impl<T: Send + 'static> FlowStage for PrefixAndTailStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let (Some(registry), Some(stage_id)) = (cx.env().timers(), cx.stage_id()) else {
      return Err(StreamError::from_message("prefixAndTail needs the stage timers of a running stream"));
    };
    Ok((self.build_stage_logic(stage_id, in_conn, out_conn, registry, cx.inherited())?, NotUsed))
  }
}
