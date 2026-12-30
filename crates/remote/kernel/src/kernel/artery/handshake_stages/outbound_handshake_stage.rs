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

//! One outbound association lane (Handshake.scala:81-224).

use alloc::{boxed::Box, vec};
use core::{cell::Cell, marker::PhantomData, time::Duration};

use fraktor_actor_kernel::kernel::{actor::scheduler::ScheduleError, sync::SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;
use fraktor_remote_domain::handshake::HandshakePhase;
use fraktor_remote_port::{RemoteClockPort, RemoteTimerPort, TimerKey};
use fraktor_stream_kernel::kernel::{
  async_time::{StageTimers, TimerHandler, TimerKey as StageKey},
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

use super::{
  handshake_envelope::{IN, OUT},
  HandshakePeer,
};
use crate::kernel::{
  handshake::{ArteryAssociation, HandshakeOutlet, HandshakeSettings, OutboundItem},
  sync::{Arc, LockCell},
};

/// Injects a handshake before accepting upstream elements, even for a known peer.
pub struct OutboundHandshakeStage<M> {
  peer: HandshakePeer,
  settings: HandshakeSettings,
  marker: PhantomData<fn(M)>,
}

impl<M> OutboundHandshakeStage<M> {
  /// Uses the lane settings of the transport. Only the control lane enables liveness probes.
  #[must_use]
  pub const fn new(peer: HandshakePeer, settings: HandshakeSettings) -> Self {
    Self { peer, settings, marker: PhantomData }
  }
}

/// The timers of one lane. The port has no answer to a refused timer, so the stage takes the refusal after each
/// step and fails, as if the scheduler had thrown out of the handler.
struct LaneTimers {
  timers: StageTimers,
  refusal: Cell<Option<ScheduleError>>,
}

impl LaneTimers {
  const fn new(timers: StageTimers) -> Self {
    Self { timers, refusal: Cell::new(None) }
  }

  fn take_refusal(&self) -> Result<(), StreamError> {
    self.refusal.take().map_or(Ok(()), |error| Err(StreamError::from_error(error)))
  }
}

const KEYS: [TimerKey; 8] = [
  TimerKey::HandshakeTimeout,
  TimerKey::HandshakeRetry,
  TimerKey::InjectHandshake,
  TimerKey::LivenessProbe,
  TimerKey::AdvertisementResend,
  TimerKey::AdvertiseActorRefs,
  TimerKey::AdvertiseManifests,
  TimerKey::SamplingTick,
];

fn stage_key(key: TimerKey) -> StageKey {
  StageKey::new(KEYS.iter().position(|candidate| *candidate == key).expect("all remote timers have a key") as u32)
}

impl RemoteTimerPort for LaneTimers {
  fn schedule_once(&mut self, key: TimerKey, delay: Duration) {
    if let Err(error) = self.timers.schedule_once(stage_key(key), delay) {
      self.refusal.set(Some(error));
    }
  }
  fn schedule_with_fixed_delay(&mut self, key: TimerKey, interval: Duration) {
    if let Err(error) = self.timers.schedule_with_fixed_delay(stage_key(key), interval, interval) {
      self.refusal.set(Some(error));
    }
  }
  fn cancel(&mut self, key: TimerKey) {
    self.timers.cancel(stage_key(key));
  }
}

impl RemoteClockPort for LaneTimers {
  fn now_nanos(&self) -> u64 {
    self.timers.now_nanos().max(0) as u64
  }
}

struct Outlet<M>(Option<OutboundItem<M>>);

impl<M> HandshakeOutlet<M> for Outlet<M> {
  fn push(&mut self, item: OutboundItem<M>) {
    self.0 = Some(item);
  }
}

type Association<M> = ArteryAssociation<M, Outlet<M>, LaneTimers, LaneTimers>;
type Running<M> = Option<(u64, Association<M>)>;

struct Lane<M>(Arc<LockCell<Running<M>>>);

impl<M: Send + 'static> Lane<M> {
  // All handlers run on this interpreter. Move the association out before calling
  // into the scheduler or dropping an upstream element.
  fn advance(
    &self,
    cx: &mut StageContext<'_>,
    event: impl FnOnce(&mut Association<M>) -> Result<(), StreamError>,
  ) -> Result<(), StreamError> {
    let (id, mut lane) =
      self.0.with(Option::take).ok_or_else(|| StreamError::from_message("outbound handshake not started"))?;
    let result = event(&mut lane);
    let item = lane.outlet_mut().0.take();
    let refusal = lane.timers().take_refusal();
    let phase = lane.phase();
    self.0.with(|running| *running = Some((id, lane)));
    result?;
    refusal?;
    if phase == HandshakePhase::TimedOut {
      return Err(StreamError::from_message("Artery handshake timed out"));
    }
    if let Some(item) = item {
      return cx.push(OUT, item).map_err(StreamError::from_protocol);
    }
    if phase.passes_user_messages() && cx.is_available_out(OUT) && !cx.has_been_pulled(IN) && !cx.is_closed_in(IN) {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }
}

impl<M: Send + 'static> InHandler for Lane<M> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let item = cx.grab::<M>(IN)?;
    self.advance(cx, |lane| {
      lane.offer(item).map_err(|_| StreamError::from_message("handshake inlet already occupied"))?;
      lane.push_next();
      Ok(())
    })
  }
}

impl<M: Send + 'static> OutHandler for Lane<M> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.advance(cx, |lane| {
      lane.pull();
      lane.push_next();
      Ok(())
    })
  }
}

impl<M: Send + 'static> TimerHandler for Lane<M> {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, key: StageKey) -> Result<(), StreamError> {
    self.advance(cx, |lane| {
      lane.on_timer(KEYS[key.id() as usize]);
      Ok(())
    })
  }
}

impl<M: Send + 'static> TypedFlowStage for OutboundHandshakeStage<M> {
  type In = M;
  type Out = OutboundItem<M>;
}

impl<M: Send + 'static> FlowStage for OutboundHandshakeStage<M> {
  type Mat = NotUsed;
  fn create_logic_and_materialized_value(
    &self,
    input: usize,
    output: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let registry = cx.env().timers().ok_or_else(|| StreamError::from_message("handshake requires stage timers"))?;
    let id = cx.stage_id().ok_or_else(|| StreamError::from_message("missing handshake stage index"))?;
    let timers = registry.stage_timers(id);
    let mut logic = StageLogic::new(vec![input], vec![output]);
    logic.set_label("OutboundHandshake");
    logic.set_attributes(cx.inherited());
    let shared = Arc::new(LockCell::new(SpinLockFactory.new_lock(), None));
    let handler = || Lane::<M>(Arc::clone(&shared));
    logic.set_in_handler(0, Box::new(handler()));
    logic.set_out_handler(0, Box::new(handler()));
    registry.attach(id, Box::new(handler()));
    let completed = handler();
    // The first completion releases the lane, whatever became of that UID since (Handshake.scala:82-88).
    let callback = logic.async_callback(move |cx, uid| {
      completed.advance(cx, |lane| {
        lane.publish_peer(uid);
        lane.finish_callback();
        Ok(())
      })
    });
    let (peer, settings, start, clock) = (self.peer.clone(), self.settings, handler(), timers.clone());
    logic.set_pre_start(move |_| {
      let (token, state) = peer.listen(callback);
      let mut lane = ArteryAssociation::new(
        peer.local,
        peer.remote,
        settings,
        state,
        Outlet(None),
        LaneTimers::new(clock.clone()),
        LaneTimers::new(clock),
      );
      // Compression advertisements belong to the decoder, on a separate stream.
      lane.stop_inbound();
      let refusal = lane.timers().take_refusal();
      start.0.with(|running| *running = Some((token, lane)));
      refusal
    });
    let peer = self.peer.clone();
    logic.set_post_stop(move || {
      if let Some((token, mut lane)) = shared.with(Option::take) {
        peer.detach(token);
        lane.cancel();
      }
      timers.release();
    });
    Ok((logic, NotUsed))
  }
}
