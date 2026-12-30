// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `Sink.source` (`SourceSink.scala:38-121`).

use alloc::{boxed::Box, format, string::ToString, vec::Vec};
use core::{marker::PhantomData, time::Duration};

use fraktor_actor_kernel::kernel::actor::logging::{LogClass, LogLevel, LogPublisher};
use fraktor_stream_domain::{
  graph_ops::PortName,
  substream::{SourceSinkEnd, SourceSinkPull, SourceSinkState, TimeoutLength},
};

use super::source::{SubSourceOutlet, SubSourceOutletHandler};
use crate::kernel::{
  async_time::{StageTimers, TimerHandler, TimerKey},
  attributes::{Attributes, SubscriptionTimeoutAttribute, SubscriptionTimeoutMode},
  dsl::Source,
  error::StreamError,
  graph_ops::GraphStage,
  shape::{Inlet, InletId},
  stage::{CreateContext, InHandler, StageContext, StageLogic},
};

const IN: InletId = InletId::new(0);
const SUBSCRIPTION_TIMER: TimerKey = TimerKey::STAGE;

/// Materializes a [`Source`] of the elements that this sink receives. The source has one receiver.
///
/// While nobody has pulled the source, its
/// [`SubscriptionTimeoutAttribute`] applies: `Cancel` closes a source that is not materialized and cancels the
/// upstream, `Warn` logs a warning, and `Noop` does nothing.
pub(crate) struct SourceSink<T> {
  _element: PhantomData<fn(T)>,
}

impl<T> SourceSink<T> {
  pub(crate) const fn new() -> Self {
    Self { _element: PhantomData }
  }
}

/// The demand and the cancellation of the receiver.
struct Demand {
  state: SourceSinkState,
  timers: StageTimers,
}

impl<T: Send + 'static> SubSourceOutletHandler<T> for Demand {
  fn on_pull(&mut self, cx: &mut StageContext<'_>, _outlet: &SubSourceOutlet<T>) -> Result<(), StreamError> {
    let (state, pull) = self.state.pull();
    self.state = state;
    if pull == SourceSinkPull::First {
      cx.set_keep_going(false);
      self.timers.cancel(SUBSCRIPTION_TIMER);
    }
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_downstream_finish(
    &mut self,
    cx: &mut StageContext<'_>,
    _outlet: &SubSourceOutlet<T>,
    cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    if SourceSinkState::cancels_upstream(cx.is_closed_in(IN)) {
      cx.cancel_stage(cause);
    }
    Ok(())
  }
}

struct Upstream<T>(SubSourceOutlet<T>);

impl<T: Send + 'static> InHandler for Upstream<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.push(cx.grab(IN)?)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if SourceSinkEnd::of_upstream(self.0.is_closed()) == SourceSinkEnd::ThroughSource {
      self.0.complete();
    }
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    match SourceSinkEnd::of_upstream(self.0.is_closed()) {
      | SourceSinkEnd::ThroughSource => {
        self.0.fail(error);
        cx.complete_stage();
      },
      | SourceSinkEnd::StageAlone => cx.fail_stage(error),
    }
    Ok(())
  }
}

struct SubscriptionTimeout<T> {
  outlet: SubSourceOutlet<T>,
  mode: SubscriptionTimeoutMode,
  timeout: Duration,
}

impl<T: Send + 'static> TimerHandler for SubscriptionTimeout<T> {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, _key: TimerKey) -> Result<(), StreamError> {
    match self.mode {
      | SubscriptionTimeoutMode::Cancel => {
        self.outlet.timeout(self.timeout);
        if self.outlet.is_closed() {
          cx.complete_stage();
        }
      },
      | SubscriptionTimeoutMode::Warn => warn_of_timeout(cx, self.timeout),
      | SubscriptionTimeoutMode::Noop => {},
    }
    Ok(())
  }
}

fn warn_of_timeout(cx: &StageContext<'_>, timeout: Duration) {
  let Some(supervisor) = cx.supervisor() else {
    return;
  };
  let source = format!("org.apache.pekko.stream.Materializer({})", supervisor.actor_ref().path());
  let timeout = TimeoutLength::from(timeout).to_string();
  LogPublisher::new(supervisor.event_stream(), &source, LogClass::new(0)).log(
    LogLevel::Warning,
    "Substream subscription timeout triggered after {} in SourceSink.",
    &[timeout.as_str()],
  );
}

impl<T: Send + 'static> GraphStage for SourceSink<T> {
  type Mat = Source<T>;
  type Shape = Inlet<T>;

  fn initial_attributes(&self) -> Attributes {
    Attributes::name("sourceSink")
  }

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn inlet_name(&self, _port: usize) -> PortName {
    PortName::new("sourceSink", "in")
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let (Some(registry), Some(stage_id)) = (cx.env().timers(), cx.stage_id()) else {
      return Err(StreamError::from_message("Sink.source needs the stage timers of a running stream"));
    };
    let attribute = cx.inherited().mandatory_attribute::<SubscriptionTimeoutAttribute>()?;
    let (mode, timeout) = (attribute.mode(), Duration::from_millis(attribute.timeout_millis()));
    let timers = registry.stage_timers(stage_id);
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_label("SourceSink");
    logic.set_attributes(cx.inherited());
    let demand = Demand { state: SourceSinkState::new(), timers: timers.clone() };
    let outlet = SubSourceOutlet::<T>::before_start(&mut logic, "sinkSource", demand);
    logic.set_pre_start(move |cx| {
      cx.set_keep_going(true);
      timers.schedule_once(SUBSCRIPTION_TIMER, timeout).map_err(StreamError::from_error)
    });
    logic.set_in_handler(IN.index(), Box::new(Upstream(outlet.clone())));
    let source = Source::from_stage("subSource", outlet.source());
    registry.install(&mut logic, stage_id, Box::new(SubscriptionTimeout { outlet, mode, timeout }));
    Ok((logic, source))
  }
}
