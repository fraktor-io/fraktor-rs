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

//! Acknowledges shutdown and delays harmless quarantine on the control stream (ArteryTransport.scala:918-937).

use super::{
  handshake_envelope::{filter, IN, OUT},
  HandshakeEnvelope, HandshakePeer,
};
use crate::kernel::{
  control::UniqueAddress,
  serialization::artery::{ActorSystemTerminating, ActorSystemTerminatingAck},
  sync::{Arc, LockCell},
};
use alloc::{boxed::Box, collections::BTreeMap};
use core::time::Duration;
use fraktor_actor_kernel::kernel::sync::SpinLockFactory;
use fraktor_actor_port::sync::LockFactory;
use fraktor_remote_domain::artery_handshake_stage::{on_termination_hint, TerminationHintAction};
use fraktor_stream_kernel::kernel::{
  async_time::{StageTimers, TimerHandler, TimerKey},
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

/// Acknowledges shutdown and delays harmless quarantine on the control stream (ArteryTransport.scala:918-937).
#[derive(Clone)]
pub struct TerminationHintReplierStage {
  peer: HandshakePeer,
  control: bool,
  timeout: Duration,
}

impl TerminationHintReplierStage {
  /// Creates a reusable filter for one peer.
  #[must_use]
  pub const fn new(peer: HandshakePeer, control: bool, timeout: Duration) -> Self {
    Self { peer, control, timeout }
  }
}

impl TypedFlowStage for TerminationHintReplierStage {
  type In = HandshakeEnvelope;
  type Out = HandshakeEnvelope;
}

impl FlowStage for TerminationHintReplierStage {
  type Mat = NotUsed;
  fn create_logic_and_materialized_value(
    &self,
    input: usize,
    output: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let registry =
      cx.env().timers().ok_or_else(|| StreamError::from_message("termination hints require stage timers"))?;
    let id = cx.stage_id().ok_or_else(|| StreamError::from_message("missing termination stage index"))?;
    let handler = Hints {
      stage: self.clone(),
      timers: registry.stage_timers(id),
      pending: Arc::new(LockCell::new(SpinLockFactory.new_lock(), BTreeMap::new())),
    };
    let mut logic = filter("TerminationHintReplier", input, output, cx, handler.clone());
    logic.set_out_handler(0, Box::new(handler.clone()));
    registry.install(&mut logic, id, Box::new(handler));
    Ok((logic, NotUsed))
  }
}

impl InHandler for Hints {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let env = cx.grab::<HandshakeEnvelope>(IN)?;

    let Some(hint) = env.message.downcast_ref::<ActorSystemTerminating>() else {
      return cx.push(OUT, env).map_err(StreamError::from_protocol);
    };
    let action = on_termination_hint(self.stage.control, env.sender.is_some());
    if let Some(sender) = &env.sender {
      sender.tell(ActorSystemTerminatingAck::new(self.stage.peer.local.clone()), sender.no_sender());
      if action == TerminationHintAction::ReplyAndScheduleHarmlessQuarantine {
        let key = self.pending.with(|pending| {
          let next = pending.last_key_value().map_or(0, |(key, _)| key.id().wrapping_add(1));
          let key = TimerKey::new(next);
          pending.insert(key, hint.from().clone());
          key
        });
        // ArteryTransport.scala:926 schedules on the system. Propagate port
        // closure immediately while the outstanding deadlines keep running.
        cx.set_keep_going(true);
        self.timers.schedule_once(key, self.stage.timeout).map_err(StreamError::from_error)?;
      }
    } else {
      self.stage.peer.events.missing_sender(&env);
    }

    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.complete(OUT);
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    cx.fail(OUT, error);
    Ok(())
  }
}

impl OutHandler for Hints {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    cx.cancel(IN, cause);
    Ok(())
  }
}

#[derive(Clone)]
struct Hints {
  stage: TerminationHintReplierStage,
  timers: StageTimers,
  pending: Arc<LockCell<BTreeMap<TimerKey, UniqueAddress>>>,
}

impl TimerHandler for Hints {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, key: TimerKey) -> Result<(), StreamError> {
    let (expired, empty) = self.pending.with(|pending| (pending.remove(&key), pending.is_empty()));
    if empty {
      cx.set_keep_going(false);
    }
    if let Some(from) = expired {
      if !self.stage.peer.events.is_shutdown() {
        self.stage.peer.quarantine(&from, true);
      }
    }
    Ok(())
  }
}
