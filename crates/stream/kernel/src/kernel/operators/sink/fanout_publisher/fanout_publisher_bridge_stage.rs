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

//! The stage behind the publisher (`FanoutPublisherBridgeStage`, `FanoutPublisherBridgeStage.scala:45-168`).

use alloc::{boxed::Box, format, vec, vec::Vec};
use core::{marker::PhantomData, time::Duration};

use fraktor_actor_kernel::kernel::actor::logging::{LogClass, LogLevel, LogPublisher};

use super::{
  fanout_publisher_bridge_publisher::FanoutPublisherBridgePublisher,
  pending_subscribers::PendingSubscribers,
  stage_input::StageInput,
  subscriber_management::{SubscriberManagement, IN},
};
use crate::kernel::{
  async_time::{StageTimers, TimerHandler, TimerKey},
  attributes::{Attributes, InputBufferAttribute, SubscriptionTimeoutAttribute, SubscriptionTimeoutMode},
  boundary::Publisher,
  buffer::ResizableMultiReaderRingBuffer,
  error::{AbruptStageTerminationError, StreamError, SubscriptionTimeoutError},
  operators::{SharedCore, SinkStage},
  stage::{CreateContext, InHandler, StageContext, StageLogic},
  sync::Arc,
};

#[cfg(test)]
#[path = "fanout_publisher_bridge_stage_test.rs"]
mod tests;

/// The name of the stage (`DefaultAttributes.fanoutPublisherSink`).
const NAME: &str = "fanoutPublisherSink";
const LABEL: &str = "FanoutPublisherBridgeStage";
const PUBLISHER: &str = "FanoutPublisherBridgePublisher";
const SUBSCRIPTION_TIMER: TimerKey = TimerKey::STAGE;

/// Materializes a [`Publisher`] that several subscribers read from one buffer.
pub(crate) struct FanoutPublisherBridgeStage<T> {
  _element: PhantomData<fn(T)>,
}

impl<T> FanoutPublisherBridgeStage<T> {
  pub(crate) const fn new() -> Self {
    Self { _element: PhantomData }
  }
}

struct Core<T> {
  subscribers: SubscriberManagement<T>,
  timers: StageTimers,
  mode: SubscriptionTimeoutMode,
}

impl<T: Clone + Send + 'static> Core<T> {
  fn on_input(&mut self, cx: &mut StageContext<'_>, input: StageInput) -> Result<(), StreamError> {
    match input {
      | StageInput::Register { inputs } => {
        let registered = self.subscribers.register_pending(cx, &inputs);
        if self.subscribers.ever_subscribed() {
          self.timers.cancel(SUBSCRIPTION_TIMER);
        }
        registered
      },
      | StageInput::Request { reader, elements } => self.subscribers.request(cx, reader, elements),
      | StageInput::Cancel { reader } => self.subscribers.cancel(cx, reader),
    }
  }

  fn on_subscription_timeout(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.subscribers.ever_subscribed() {
      return Ok(());
    }
    match self.mode {
      | SubscriptionTimeoutMode::Cancel => {
        warn(cx, "Subscription timeout expired for [{}], no subscriber attached in time", PUBLISHER);
        let error = StreamError::from_error(SubscriptionTimeoutError::new(format!(
          "Subscription timeout expired, no subscriber attached to [{PUBLISHER}]"
        )));
        self.subscribers.fail(&error)?;
        cx.fail_stage(error);
      },
      | SubscriptionTimeoutMode::Warn => warn(cx, "Subscription timeout for {}", LABEL),
      | SubscriptionTimeoutMode::Noop => {},
    }
    Ok(())
  }
}

fn warn(cx: &StageContext<'_>, template: &str, subject: &str) {
  let Some(supervisor) = cx.supervisor() else {
    return;
  };
  let source = format!("org.apache.pekko.stream.Materializer({})", supervisor.actor_ref().path());
  LogPublisher::new(supervisor.event_stream(), &source, LogClass::new(0)).log(LogLevel::Warning, template, &[subject]);
}

struct Handler<T>(SharedCore<Core<T>>);

impl<T: Clone + Send + 'static> InHandler for Handler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|core| core.subscribers.push(cx))
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|core| core.subscribers.complete(cx))
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.run(|core| {
      core.subscribers.fail(&error)?;
      cx.fail_stage(error);
      Ok(())
    })
  }
}

struct SubscriptionTimer<T>(SharedCore<Core<T>>);

impl<T: Clone + Send + 'static> TimerHandler for SubscriptionTimer<T> {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, _key: TimerKey) -> Result<(), StreamError> {
    self.0.run(|core| core.on_subscription_timeout(cx))
  }
}

impl<T: Clone + Send + 'static> SinkStage for FanoutPublisherBridgeStage<T> {
  type Mat = Arc<dyn Publisher<T>>;

  fn initial_attributes(&self) -> Attributes {
    Attributes::name(NAME)
  }

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let (Some(registry), Some(stage_id)) = (cx.env().timers(), cx.stage_id()) else {
      return Err(StreamError::from_message("a fanout publisher requires a timer registry and stage id"));
    };
    let inherited = cx.inherited();
    let timeout = *inherited.mandatory_attribute::<SubscriptionTimeoutAttribute>()?;
    let sizes = *inherited.mandatory_attribute::<InputBufferAttribute>()?;
    let buffer = ResizableMultiReaderRingBuffer::new(sizes.initial(), sizes.max())?;
    let pending = Arc::new(PendingSubscribers::new());
    let timers = registry.stage_timers(stage_id);
    let core = SharedCore::new(
      Core {
        subscribers: SubscriberManagement::new(buffer, pending.clone()),
        timers: timers.clone(),
        mode: timeout.mode(),
      },
      LABEL,
    );
    registry.attach(stage_id, Box::new(SubscriptionTimer(core.clone())));

    let mut logic = StageLogic::new(vec![in_conn], Vec::new());
    logic.set_label(LABEL);
    logic.set_attributes(inherited);
    logic.set_in_handler(IN.index(), Box::new(Handler(core.clone())));
    let input_core = core.clone();
    let inputs = logic.async_callback(move |cx, input| input_core.run(|core| core.on_input(cx, input)));
    let started = timers.clone();
    logic.set_pre_start(move |cx| {
      cx.set_keep_going(true);
      if timeout.mode() != SubscriptionTimeoutMode::Noop {
        started
          .schedule_once(SUBSCRIPTION_TIMER, Duration::from_millis(timeout.timeout_millis()))
          .map_err(StreamError::from_error)?;
      }
      Ok(())
    });
    logic.set_post_stop_fallible(move || {
      timers.release();
      core.run(|core| core.subscribers.stop(|| StreamError::from_error(AbruptStageTerminationError::new(LABEL))))
    });
    let publisher: Box<dyn Publisher<T>> = Box::new(FanoutPublisherBridgePublisher::new(pending, inputs));
    Ok((logic, Arc::from(publisher)))
  }
}
