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

//! 1:1 Quint MBT replay and negative-control mutant checks for `ReliableDeliverySupervisor`.

mod support {
  mod remote_mbt;

  pub(super) use remote_mbt::{call, load, mismatch};
}

use fraktor_remote_kernel::kernel::reliable_delivery::{
  DeliveryAck, DeliveryEffect, DeliveryEvent, DeliveryPhase, DeliverySend, ReliableDeliverySupervisor, SupervisorConfig,
};
use serde_json::{json, Value};
use support::{call, load, mismatch};

struct Harness {
  sup: ReliableDeliverySupervisor,
  now_ms: u64,
  next_id: u64,
  last_forwarded: Vec<u64>,
  last_ungate_delay: i64,
  quarantined: bool,
}

impl Harness {
  fn new(initial_uid: i32) -> Self {
    let config = SupervisorConfig {
      resend_buffer_capacity: 4,
      sys_resend_limit: 4,
      retry_gate_closed_for_ms: 5,
      initial_sys_msg_delivery_timeout_ms: 10,
      quarantine_silent_system_timeout_ms: 20,
      sys_resend_timeout_ms: 10,
    };
    let (sup, _) =
      ReliableDeliverySupervisor::new((initial_uid != 0).then_some(initial_uid), None, config).expect("init");
    Self { sup, now_ms: 0, next_id: 1, last_forwarded: Vec::new(), last_ungate_delay: -1, quarantined: false }
  }

  fn apply(&mut self, action: &str) -> Value {
    let (name, args) = call(action);
    self.last_forwarded.clear();
    let event = match name {
      | "init" => {
        *self = Self::new(1);
        None
      },
      | "initWith" => {
        *self = Self::new(args[0].parse().unwrap());
        None
      },
      | "advance" => {
        self.now_ms += args[0].parse::<u64>().unwrap();
        None
      },
      | "sendSys" => {
        self.next_id += 1;
        Some(DeliveryEvent::Send(DeliverySend::system(self.next_id)))
      },
      | "ackFromReader" => {
        Some(DeliveryEvent::AckFromReader(args[0].parse().unwrap(), DeliveryAck::cumulative(args[1].parse().unwrap())))
      },
      | "gotUid" => Some(DeliveryEvent::GotUid(args[0].parse().unwrap())),
      | "writerFailed" => Some(DeliveryEvent::WriterFailed(self.now_ms)),
      | "writerTerminatedEvent" => Some(DeliveryEvent::WriterTerminated),
      | "ungate" => Some(DeliveryEvent::Ungate(self.now_ms)),
      | "reconnect" => Some(DeliveryEvent::Reconnect),
      | "resumeReading" => Some(DeliveryEvent::ResumeReading),
      | "tooLongIdle" => Some(DeliveryEvent::TooLongIdle),
      | "flushAndStop" => Some(DeliveryEvent::FlushAndStop),
      | other => panic!("unexpected Quint action {other}"),
    };
    if let Some(ev) = event {
      match self.sup.handle(ev) {
        | Ok(effects) => {
          for effect in effects {
            if let DeliveryEffect::ForwardToWriter(_, send) = effect {
              if let Some(seq) = send.seq {
                self.last_forwarded.push(seq);
              }
            } else if let DeliveryEffect::ScheduleUngate(delay_ms) = effect {
              self.last_ungate_delay = i64::try_from(delay_ms).unwrap();
            }
          }
        },
        | Err(_) => self.quarantined = true,
      }
    }
    let (phase, wt, eu) = match self.sup.phase {
      | DeliveryPhase::Active => ("Active", false, false),
      | DeliveryPhase::Gated { writer_terminated, early_ungate_requested } => {
        ("Gated", writer_terminated, early_ungate_requested)
      },
      | DeliveryPhase::Idle => ("Idle", false, false),
      | DeliveryPhase::FlushWait => ("FlushWait", false, false),
      | DeliveryPhase::Stopped => ("Stopped", false, false),
    };
    let non_acked: Vec<u64> = self.sup.resend_buffer.non_acked.iter().filter_map(|s| s.seq).collect();
    json!({
      "st": {
        "phase": phase, "writerTerminated": wt, "earlyUngate": eu, "writerId": self.sup.writer_id,
        "uid": self.sup.uid.unwrap_or(0), "uidConfirmed": self.sup.uid_confirmed,
        "hasHandle": self.sup.has_handle, "seqCounter": self.sup.seq_counter,
        "nonAcked": non_acked, "lastForwarded": self.last_forwarded, "nowMs": self.now_ms,
        "bailoutAt": self.sup.bailout_at_ms.map_or(-1, |v| i64::try_from(v).unwrap()),
        "lastUngateDelay": self.last_ungate_delay, "quarantined": self.quarantined,
        "maxSilenceScheduled": self.sup.max_silence_scheduled,
        "ackedWithWrongUid": false, "droppedOnReconnect": false, "ungatedPastBailout": false,
      }
    })
  }
}

#[test]
fn reliable_delivery_replay() {
  for (run, rows) in load::<Value>(include_str!("remote_reliable_delivery_traces.json")) {
    let mut harness = Harness::new(1);
    assert_eq!(mismatch(&rows, |action| harness.apply(action)), None, "{run}");
  }
}

#[test]
fn reliable_delivery_reject_mutants() {
  for (fixture, run, step, action) in [
    (include_str!("remote_reliable_delivery_stale_ack_traces.json"), "staleAckIgnoredTest", 4, "ackFromReader(1, 0)"),
    (
      include_str!("remote_reliable_delivery_drop_buffer_on_reconnect_traces.json"),
      "reconnectPreservesBufferTest",
      3,
      "reconnect",
    ),
    (
      include_str!("remote_reliable_delivery_skip_bailout_traces.json"),
      "gateBackoffAndBailoutQuarantineTest",
      5,
      "ungate",
    ),
  ] {
    let traces = load::<Value>(fixture);
    let mut harness = Harness::new(1);
    let diff = mismatch(&traces[run], |a| harness.apply(a)).expect(run);
    assert_eq!((diff.step, diff.action.as_str()), (step, action), "{run}");
  }
}
