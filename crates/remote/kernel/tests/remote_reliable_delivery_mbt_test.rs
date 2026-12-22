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
  acked_delivery::DeliveryAck,
  reliable_delivery_supervisor::{
    DeliveryEffect, DeliveryEvent, DeliveryPhase, DeliverySend, ReliableDeliverySupervisor, SupervisorConfig,
  },
};
use serde_json::{json, Value};
use support::{call, load, mismatch};

struct Harness {
  acked_with_wrong_uid: bool,
  dropped_on_reconnect: bool,
  ungated_past_bailout: bool,
  sup: ReliableDeliverySupervisor,
  now_ms: u64,
  next_id: u64,
  last_forwarded: Vec<u64>,
  last_ungate_delay: i64,
  quarantined: bool,
  post_stopped: bool,
}

impl Harness {
  fn new(uid: i32) -> Self {
    let mut cfg = SupervisorConfig::new(4, 4);
    (cfg.retry_gate_closed_for_ms, cfg.initial_sys_msg_delivery_timeout_ms) = (5, 10);
    (cfg.quarantine_silent_system_timeout_ms, cfg.sys_resend_timeout_ms) = (20, 10);
    let (sup, _) = ReliableDeliverySupervisor::new((uid != 0).then_some(uid), None, cfg).expect("init");
    Self {
      sup,
      acked_with_wrong_uid: false,
      dropped_on_reconnect: false,
      ungated_past_bailout: false,
      now_ms: 0,
      next_id: 1,
      last_forwarded: Vec::new(),
      last_ungate_delay: -1,
      quarantined: false,
      post_stopped: false,
    }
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
      | "gotUid" => Some(DeliveryEvent::GotIncarnation(args[0].parse().unwrap())),
      | "writerFailed" => Some(DeliveryEvent::WriterFailed(self.now_ms)),
      | "writerTerminatedEvent" => Some(DeliveryEvent::WriterTerminated),
      | "ungate" => Some(DeliveryEvent::Ungate(self.now_ms)),
      | "reconnect" => Some(DeliveryEvent::Reconnect),
      | "resumeReading" => Some(DeliveryEvent::ResumeReading),
      | "tooLongIdle" => Some(DeliveryEvent::TooLongIdle),
      | "flushAndStop" => Some(DeliveryEvent::FlushAndStop),
      | "postStop" => {
        self.post_stopped = true;
        Some(DeliveryEvent::PostStop)
      },
      | other => panic!("unexpected Quint action {other}"),
    };
    if let Some(ev) = event {
      let before = self.sup.resend_buffer.non_acked.len();
      let stale =
        matches!(&ev, DeliveryEvent::AckFromReader(uid, _) if !self.sup.uid_confirmed || self.sup.uid != Some(*uid));
      let overdue = self.sup.bailout_at_ms.is_some_and(|deadline| self.now_ms >= deadline);
      match self.sup.handle(ev) {
        | Ok(effects) => {
          for effect in effects {
            match effect {
              | DeliveryEffect::ForwardToWriter(_, s) => self.last_forwarded.extend(s.seq),
              | DeliveryEffect::ScheduleUngate(d) => self.last_ungate_delay = i64::try_from(d).unwrap(),
              | _ => {},
            }
          }
        },
        | Err(_) => self.quarantined = true,
      }
      let after = self.sup.resend_buffer.non_acked.len();
      self.acked_with_wrong_uid |= stale && after < before;
      self.dropped_on_reconnect |= name == "reconnect" && before > 0 && after == 0;
      self.ungated_past_bailout |= name == "ungate" && overdue && self.sup.phase == DeliveryPhase::Active;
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
    json!({ "st": {
      "ackedWithWrongUid": self.acked_with_wrong_uid,
      "droppedOnReconnect": self.dropped_on_reconnect,
      "ungatedPastBailout": self.ungated_past_bailout,
      "phase": phase, "writerTerminated": wt, "earlyUngate": eu, "writerId": self.sup.writer_id,
      "uid": self.sup.uid.unwrap_or(0), "uidConfirmed": self.sup.uid_confirmed, "hasHandle": self.sup.has_handle,
      "seqCounter": self.sup.seq_counter, "nonAcked": non_acked, "lastForwarded": self.last_forwarded,
      "nowMs": self.now_ms, "bailoutAt": self.sup.bailout_at_ms.map_or(-1, |v| i64::try_from(v).unwrap()),
      "lastUngateDelay": self.last_ungate_delay, "quarantined": self.quarantined,
      "maxSilenceScheduled": self.sup.max_silence_scheduled, "postStopped": self.post_stopped,
    } })
  }
}

#[test]
fn reliable_delivery_replay() {
  for (run, rows) in load::<Value>(include_str!("remote_reliable_delivery_traces.json")) {
    let mut h = Harness::new(1);
    assert_eq!(mismatch(&rows, |a| h.apply(a)), None, "{run}");
  }
}

fn check_mutant(fixture: &str, run: &str, at: (usize, &str), diff_val: (&str, Value, Value)) {
  let traces = load::<Value>(fixture);
  let rows = traces.get(run).expect(run);
  let mut h = Harness::new(1);
  let diff = mismatch(rows, |a| h.apply(a)).expect(run);
  assert_eq!((diff.step, diff.action.as_str()), at, "{run}");
  assert_eq!((&diff.actual["st"][diff_val.0], &diff.expected["st"][diff_val.0]), (&diff_val.1, &diff_val.2), "{run}");
}

#[test]
fn reliable_delivery_reject_mutants() {
  for (run, step, action, field, actual, mutant) in [
    ("activeFlushWaitTest", 2, "flushAndStop", "phase", json!("FlushWait"), json!("Stopped")),
    ("resumeReadingIdleAndGatedTest", 4, "resumeReading", "earlyUngate", json!(true), json!(false)),
    ("resumeReadingIdleAndGatedTest", 5, "writerTerminatedEvent", "writerTerminated", json!(true), json!(false)),
  ] {
    let mut traces = load::<Value>(include_str!("remote_reliable_delivery_traces.json"));
    let rows = traces.get_mut(run).unwrap();
    rows[step].state["st"][field] = mutant.clone();
    let mut h = Harness::new(1);
    let diff = mismatch(rows, |a| h.apply(a)).expect("delivery mutant must diverge");
    assert_eq!((diff.step, diff.action.as_str()), (step, action), "{run}");
    assert_eq!((&diff.actual["st"][field], &diff.expected["st"][field]), (&actual, &mutant), "{run} {field}");
  }
  check_mutant(
    include_str!("remote_reliable_delivery_stale_ack_traces.json"),
    "staleAckIgnoredTest",
    (4, "ackFromReader(1, 0)"),
    ("nonAcked", json!([0, 1]), json!([1])),
  );
  check_mutant(
    include_str!("remote_reliable_delivery_drop_buffer_on_reconnect_traces.json"),
    "reconnectPreservesBufferTest",
    (3, "reconnect"),
    ("nonAcked", json!([0, 1]), json!([])),
  );
  check_mutant(
    include_str!("remote_reliable_delivery_skip_bailout_traces.json"),
    "gateBackoffAndBailoutQuarantineTest",
    (5, "ungate"),
    ("quarantined", json!(true), json!(false)),
  );
}
