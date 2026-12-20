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

//! Sans-IO `ReliableDeliverySupervisor` state machine, its configuration, events, effects, and terminal errors (`Endpoint.scala`).
//!
//! Sans-IO `ReliableDeliverySupervisor` state machine (`Endpoint.scala:236-585`).

mod delivery_effect;
mod delivery_event;
mod delivery_phase;
mod delivery_send;
mod hopeless_association_error;
mod supervisor_config;

pub use delivery_effect::DeliveryEffect;
pub use delivery_event::DeliveryEvent;
pub use delivery_phase::DeliveryPhase;
pub use delivery_send::DeliverySend;
pub use hopeless_association_error::HopelessAssociationError;
pub use supervisor_config::SupervisorConfig;

use alloc::{boxed::Box, vec, vec::Vec};

use crate::kernel::reliable_delivery::acked_delivery::AckedSendBuffer;

/// Sans-IO state machine supervising outbound `EndpointWriter` lifecycle, gating, and system
/// message redelivery (`Endpoint.scala:273-585`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReliableDeliverySupervisor {
  config: SupervisorConfig,
  /// Current lifecycle phase.
  pub phase: DeliveryPhase,
  /// Identifier of the most recently created writer.
  pub writer_id: u64,
  /// Whether a protocol handle is currently attached.
  pub has_handle: bool,
  /// Currently known remote UID, if any.
  pub uid: Option<i32>,
  /// Whether the remote UID has been confirmed for the active incarnation.
  pub uid_confirmed: bool,
  /// Next system-message sequence number to be assigned.
  pub seq_counter: u64,
  /// Resend buffer holding unacknowledged and NACKed system messages.
  pub resend_buffer: AckedSendBuffer,
  /// Bailout deadline in milliseconds when system-message delivery is gated.
  pub bailout_at_ms: Option<u64>,
  /// Whether the idle silence quarantine timer is currently armed.
  pub max_silence_scheduled: bool,
}

impl ReliableDeliverySupervisor {
  /// Constructs a new supervisor and returns the initial `CreateWriter` effect.
  ///
  /// # Errors
  /// Returns `QuarantinedIncarnation` when `initial_uid` matches `refuse_uid`.
  pub fn new(
    initial_uid: Option<i32>,
    refuse_uid: Option<i32>,
    config: SupervisorConfig,
  ) -> Result<(Self, Vec<DeliveryEffect>), Box<HopelessAssociationError>> {
    if let (Some(uid), Some(refused)) = (initial_uid, refuse_uid) {
      if uid == refused {
        return Err(Box::new(HopelessAssociationError::QuarantinedIncarnation(uid)));
      }
    }
    let has_handle = initial_uid.is_some();
    let resend_ms = config.sys_resend_timeout_ms;
    let supervisor = Self {
      resend_buffer: AckedSendBuffer::new(config.resend_buffer_capacity),
      config,
      phase: DeliveryPhase::Active,
      writer_id: 1,
      has_handle,
      uid: initial_uid,
      uid_confirmed: has_handle && initial_uid != refuse_uid,
      seq_counter: 0,
      bailout_at_ms: None,
      max_silence_scheduled: false,
    };
    let mut effects = vec![DeliveryEffect::CreateWriter(1, has_handle)];
    if resend_ms > 0 {
      effects.push(DeliveryEffect::ScheduleSysMsgRedelivery(resend_ms));
    }
    Ok((supervisor, effects))
  }

  /// Processes a single `DeliveryEvent` and returns the resulting Sans-IO effects.
  ///
  /// # Errors
  /// Returns `HopelessAssociationError` on buffer overflow, unfulfillable NACK, delivery timeout,
  /// or excessive idle silence.
  pub fn handle(&mut self, event: DeliveryEvent) -> Result<Vec<DeliveryEffect>, Box<HopelessAssociationError>> {
    let mut effects = Vec::new();
    match event {
      | DeliveryEvent::Send(send) => self.on_send(send, &mut effects)?,
      | DeliveryEvent::AckFromReader(reader_uid, ack)
        if self.phase == DeliveryPhase::Active
          && self.uid_confirmed
          && self.uid == Some(reader_uid)
          && self.resend_buffer.max_seq.is_some_and(|max| ack.cumulative_ack <= max) =>
      {
        self.resend_buffer.acknowledge(&ack)?;
        self.resend_nacked(&mut effects);
      },
      | DeliveryEvent::GotIncarnation(received_uid) if self.phase == DeliveryPhase::Active => {
        self.bailout_at_ms = None;
        self.uid_confirmed = true;
        if self.uid.is_some_and(|existing| existing != received_uid) {
          self.resend_buffer = AckedSendBuffer::new(self.config.resend_buffer_capacity);
          self.seq_counter = 0;
        }
        self.uid = Some(received_uid);
        effects.push(DeliveryEffect::NotifyParentGotIncarnation(received_uid));
        self.resend_all(&mut effects);
      },
      | DeliveryEvent::AttemptSysMsgRedelivery if self.phase != DeliveryPhase::Stopped => {
        if self.config.sys_resend_timeout_ms > 0 {
          effects.push(DeliveryEffect::ScheduleSysMsgRedelivery(self.config.sys_resend_timeout_ms));
        }
        if self.phase == DeliveryPhase::Active && self.uid_confirmed {
          self.resend_all(&mut effects);
        } else if self.phase == DeliveryPhase::Idle && !self.resend_buffer.is_empty() {
          self.recreate_active(&mut effects);
        }
      },
      | DeliveryEvent::WriterFailed(now_ms) if self.phase == DeliveryPhase::Active => {
        self.uid_confirmed = false;
        if !self.resend_buffer.is_empty() && self.bailout_at_ms.is_none() {
          self.bailout_at_ms = Some(now_ms.saturating_add(self.config.initial_sys_msg_delivery_timeout_ms));
        }
        self.phase = DeliveryPhase::Gated { writer_terminated: false, early_ungate_requested: false };
        self.has_handle = false;
        effects.push(DeliveryEffect::NotifyParentStoppedReading);
        effects.push(DeliveryEffect::StopWriter(self.writer_id));
      },
      | DeliveryEvent::WriterTerminated => self.on_writer_terminated(&mut effects),
      | DeliveryEvent::Ungate(now_ms) => self.on_ungate(now_ms, &mut effects)?,
      | DeliveryEvent::Reconnect => self.on_reconnect(&mut effects),
      | DeliveryEvent::ResumeReading => self.on_resume_reading(&mut effects),
      | DeliveryEvent::StopReading(reply_to) => match self.phase {
        | DeliveryPhase::Active => effects.push(DeliveryEffect::ForwardStopReading(self.writer_id, reply_to)),
        | DeliveryPhase::Gated { .. } | DeliveryPhase::Idle => {
          effects.push(DeliveryEffect::ReplyStoppedReading(reply_to))
        },
        | _ => {},
      },
      | DeliveryEvent::IsIdle if matches!(self.phase, DeliveryPhase::Gated { .. } | DeliveryPhase::Idle) => {
        effects.push(DeliveryEffect::ReplyIdle);
      },
      | DeliveryEvent::TooLongIdle if self.phase == DeliveryPhase::Idle => {
        return Err(Box::new(HopelessAssociationError::TooLongIdle));
      },
      | DeliveryEvent::FlushAndStop => match self.phase {
        | DeliveryPhase::Active => {
          self.resend_all(&mut effects);
          effects.push(DeliveryEffect::ForwardFlushAndStop(self.writer_id));
          self.phase = DeliveryPhase::FlushWait;
        },
        | DeliveryPhase::Gated { .. } | DeliveryPhase::Idle => {
          self.phase = DeliveryPhase::Stopped;
          effects.push(DeliveryEffect::SelfStop);
        },
        | _ => {},
      },
      | DeliveryEvent::PostStop => self.on_post_stop(&mut effects),
      | _ => {},
    }
    Ok(effects)
  }

  fn on_send(
    &mut self,
    send: DeliverySend,
    effects: &mut Vec<DeliveryEffect>,
  ) -> Result<(), Box<HopelessAssociationError>> {
    match self.phase {
      | DeliveryPhase::Active => self.handle_send(send, effects)?,
      | DeliveryPhase::Gated { .. } if send.is_system => {
        let seq = self.seq_counter;
        self.seq_counter = self.seq_counter.saturating_add(1);
        self.resend_buffer.buffer(send.with_seq(seq))?;
      },
      | DeliveryPhase::Gated { .. } => effects.push(DeliveryEffect::SendToDeadLetters(send)),
      | DeliveryPhase::Idle => {
        self.recreate_active(effects);
        self.handle_send(send, effects)?;
      },
      | _ => {},
    }
    Ok(())
  }

  fn on_writer_terminated(&mut self, effects: &mut Vec<DeliveryEffect>) {
    match self.phase {
      | DeliveryPhase::Active => {
        self.has_handle = false;
        effects.push(DeliveryEffect::NotifyParentStoppedReading);
        if !self.resend_buffer.is_empty() {
          effects.push(DeliveryEffect::ScheduleSysMsgRedelivery(self.config.sys_resend_timeout_ms));
        }
        self.go_to_idle(effects);
      },
      | DeliveryPhase::Gated { writer_terminated: false, early_ungate_requested } => {
        let delay = if early_ungate_requested { 0 } else { self.config.retry_gate_closed_for_ms };
        effects.push(DeliveryEffect::ScheduleUngate(delay));
        self.phase = DeliveryPhase::Gated { writer_terminated: true, early_ungate_requested };
      },
      | DeliveryPhase::FlushWait => {
        self.resend_buffer.clear();
        self.phase = DeliveryPhase::Stopped;
        effects.push(DeliveryEffect::SelfStop);
      },
      | _ => {},
    }
  }

  fn on_ungate(&mut self, now_ms: u64, effects: &mut Vec<DeliveryEffect>) -> Result<(), Box<HopelessAssociationError>> {
    match self.phase {
      | DeliveryPhase::Gated { writer_terminated: false, .. } => {
        self.phase = DeliveryPhase::Gated { writer_terminated: false, early_ungate_requested: true };
      },
      | DeliveryPhase::Gated { writer_terminated: true, .. } if !self.resend_buffer.is_empty() => {
        if self.bailout_at_ms.is_some_and(|deadline| now_ms >= deadline) {
          return Err(Box::new(HopelessAssociationError::DeliveryTimeout));
        }
        self.recreate_active(effects);
      },
      | DeliveryPhase::Gated { writer_terminated: true, .. } => self.go_to_idle(effects),
      | _ => {},
    }
    Ok(())
  }

  fn on_reconnect(&mut self, effects: &mut Vec<DeliveryEffect>) {
    if matches!(self.phase, DeliveryPhase::FlushWait | DeliveryPhase::Stopped) {
      return;
    }
    self.has_handle = false;
    self.uid_confirmed = false;
    match self.phase {
      | DeliveryPhase::Active | DeliveryPhase::Gated { writer_terminated: false, .. } => {
        self.phase = DeliveryPhase::Gated { writer_terminated: false, early_ungate_requested: true };
        effects.push(DeliveryEffect::StopWriter(self.writer_id));
      },
      | DeliveryPhase::Gated { writer_terminated: true, .. } => effects.push(DeliveryEffect::ScheduleUngate(0)),
      | _ => {},
    }
  }

  fn on_resume_reading(&mut self, effects: &mut Vec<DeliveryEffect>) {
    match self.phase {
      | DeliveryPhase::Active => effects.push(DeliveryEffect::ForwardResumeReading(self.writer_id)),
      | DeliveryPhase::Gated { writer_terminated: false, .. } => {
        effects.push(DeliveryEffect::ForwardResumeReading(self.writer_id));
        self.phase = DeliveryPhase::Gated { writer_terminated: false, early_ungate_requested: true };
      },
      | DeliveryPhase::Gated { writer_terminated: true, .. } | DeliveryPhase::Idle => self.recreate_active(effects),
      | _ => {},
    }
  }

  fn on_post_stop(&mut self, effects: &mut Vec<DeliveryEffect>) {
    for msg in self.resend_buffer.nacked.iter().chain(self.resend_buffer.non_acked.iter()) {
      effects.push(DeliveryEffect::SendToDeadLetters(msg.without_seq()));
    }
    self.resend_buffer.clear();
    if self.max_silence_scheduled {
      self.max_silence_scheduled = false;
      effects.push(DeliveryEffect::CancelTooLongIdle);
    }
    self.phase = DeliveryPhase::Stopped;
  }

  fn recreate_active(&mut self, effects: &mut Vec<DeliveryEffect>) {
    self.writer_id = self.writer_id.saturating_add(1);
    effects.push(DeliveryEffect::CreateWriter(self.writer_id, self.has_handle));
    if self.max_silence_scheduled {
      self.max_silence_scheduled = false;
      effects.push(DeliveryEffect::CancelTooLongIdle);
    }
    self.phase = DeliveryPhase::Active;
  }

  fn go_to_idle(&mut self, effects: &mut Vec<DeliveryEffect>) {
    if !self.max_silence_scheduled && self.config.quarantine_silent_system_timeout_ms > 0 {
      self.max_silence_scheduled = true;
      effects.push(DeliveryEffect::ScheduleTooLongIdle(self.config.quarantine_silent_system_timeout_ms));
    }
    self.phase = DeliveryPhase::Idle;
  }

  fn handle_send(
    &mut self,
    send: DeliverySend,
    effects: &mut Vec<DeliveryEffect>,
  ) -> Result<(), Box<HopelessAssociationError>> {
    if send.is_system {
      let seq = self.seq_counter;
      self.seq_counter = self.seq_counter.saturating_add(1);
      let sequenced = send.with_seq(seq);
      self.resend_buffer.buffer(sequenced)?;
      if self.uid_confirmed && self.resend_buffer.non_acked.len() <= self.config.sys_resend_limit {
        effects.push(DeliveryEffect::ForwardToWriter(self.writer_id, sequenced));
      }
    } else {
      effects.push(DeliveryEffect::ForwardToWriter(self.writer_id, send));
    }
    Ok(())
  }

  fn resend_nacked(&self, effects: &mut Vec<DeliveryEffect>) {
    effects.extend(self.resend_buffer.nacked.iter().map(|s| DeliveryEffect::ForwardToWriter(self.writer_id, *s)));
  }

  fn resend_all(&self, effects: &mut Vec<DeliveryEffect>) {
    self.resend_nacked(effects);
    effects.extend(
      self
        .resend_buffer
        .non_acked
        .iter()
        .take(self.config.sys_resend_limit)
        .map(|s| DeliveryEffect::ForwardToWriter(self.writer_id, *s)),
    );
  }
}
