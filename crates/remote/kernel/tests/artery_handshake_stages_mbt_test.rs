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

//! Artery handshake contract on live stream stages.

extern crate fraktor_remote_testkit;

mod support {
  mod quint_replay;
  mod test_host;
  mod test_node;
  mod test_time;
  pub(super) use quint_replay::{drive, is_cache_mode, replay_cached, Picks, Replayed};
  pub(super) use test_node::TestNode;
  pub(super) use test_time::TestTime;
}

mod artery_handshake_stages {
  mod streams;

  pub(super) use streams::{local, outbound, remote, Probe, Streams};
}

use artery_handshake_stages::{local, outbound, remote, Probe, Streams};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_remote_kernel::kernel::{
  control::{HandshakeReq, HandshakeRsp, UniqueAddress},
  handshake::AssociationState,
  serialization::artery::{ActorSystemTerminating, ArteryHeartbeat, Flush},
};
use fraktor_stream_kernel::{
  async_time::StageTimerRegistry,
  kernel::{materializer::StreamMaterializer, stage_actor::StreamSupervisor},
};
use quint_connect::runner::{run_test, Config, RunConfig};
use serde_json::{json, Value};
use std::{
  thread,
  time::{Duration, Instant},
};
use support::{drive, is_cache_mode, replay_cached, Picks, Replayed, TestNode, TestTime};

struct Walk {
  streams: Streams,
  event: &'static str,
  before: usize,
}

impl Walk {
  fn new() -> Self {
    Self { streams: Streams::new(AssociationState::new()), event: "Idle", before: 0 }
  }
  fn replies(&self) -> usize {
    let seen = self.streams.probe.seen();
    seen.responses + seen.notices + seen.flush.len() + seen.hints
  }
  fn late_handshake(&mut self, request: bool) -> &'static str {
    let message = if request {
      Message::new(HandshakeReq::new(remote(), local().address().clone()))
    } else {
      Message::new(HandshakeRsp::new(remote()))
    };
    self.streams.send(message, !request, false);
    if self.event == "Restarted" {
      "TakenBack"
    } else {
      "LateFrame"
    }
  }
  fn restart(&mut self, retire: bool) -> &'static str {
    if retire {
      self.streams.peer.quarantine(&remote(), false);
    }
    let live = UniqueAddress::new(remote().address().clone(), 3);
    self.streams.send_from(live.uid(), Message::new(HandshakeRsp::new(live)), true, false);
    if retire {
      "RetiredRestarted"
    } else {
      "Restarted"
    }
  }

  fn inbound(&mut self, action: &str, picks: &Picks<'_>) -> &'static str {
    if action == "lateHandshake" {
      return self.late_handshake(picks.get("isRequest"));
    }
    let s = &mut self.streams;
    match action {
      | "unknown" | "mutantUnknown" => {
        s.send(Message::new(17), false, false);
        "Unknown"
      },
      | "request" => {
        s.send(Message::new(HandshakeReq::new(remote(), local().address().clone())), false, false);
        "Replied"
      },
      | "restartPeer" => self.restart(picks.get("retireFirst")),
      | "mutantReplacePeer" => self.restart(false),
      | "earlierPayload" | "mutantDropEarlier" => {
        s.send(Message::new(21), false, false);
        "EarlierDelivery"
      },
      | "retiredPayload" => {
        s.send(Message::new(22), false, false);
        "Refused"
      },
      | "livePayload" | "mutantDropLive" => {
        s.send_from(3, Message::new(20), false, false);
        "LiveDelivery"
      },
      | "deliver" => {
        s.send(Message::new(18), true, false);
        "Accepted"
      },
      | "quarantined" | "mutantQuarantined" => {
        s.peer.quarantine(&remote(), false);
        s.send(Message::new(19), false, false);
        "Refused"
      },
      | "heartbeat" => {
        s.peer.quarantine(&remote(), false);
        s.send(Message::new(ArteryHeartbeat), true, false);
        "Silent"
      },
      | "flush" => {
        let control = picks.get::<bool>("onControl");
        s.send(Message::new(Flush), control, true);
        if control {
          "ControlFlush"
        } else {
          "Flush"
        }
      },
      | "ordinary" | "mutantOrdinary" | "control" | "missing" => {
        s.send(
          Message::new(ActorSystemTerminating::new(remote())),
          !matches!(action, "ordinary" | "mutantOrdinary"),
          action != "missing",
        );
        match action {
          | "control" => "ControlHint",
          | "missing" => "Missing",
          | _ => "OrdinaryHint",
        }
      },
      | "endControl" | "mutantLoseDeadline" => {
        s.end_control();
        "Draining"
      },
      | "expire" | "mutantIgnoreLate" => {
        s.tick(1);
        "Expired"
      },
      | _ => panic!("unexpected inbound event {action}"),
    }
  }
}

impl Replayed for Walk {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    if action == "idle" {
      return;
    }
    self.before = self.replies();
    match action {
      | "init" => *self = Self::new(),
      | "pull" => self.streams.start(),
      | "complete" => self.streams.send(Message::new(HandshakeRsp::new(remote())), true, false),
      | "retry" => self.streams.tick(1),
      | "timeout" => {
        for _ in 0..5 {
          self.streams.tick(1);
        }
      },
      | "inject" => {
        self.streams.tick(2);
        self.streams.data(23);
        self.event = "Injected";
      },
      | "probe" => {
        self.streams.tick(3);
        self.event = "Probed";
      },
      | "ordinaryUse" => {
        self.streams.start_ordinary();
        self.streams.tick(2);
        self.streams.ordinary_data(24);
        assert_eq!(self.streams.ordinary_probe.seen().requests, 2, "the ordinary lane injects a request");
        self.event = "OrdinaryUsed";
      },
      | "skipProbe" | "mutantLaneLocalUse" => {
        self.streams.tick(1);
        self.event = "ProbeSkipped";
      },
      | "probeAfterUse" => {
        self.streams.tick(3);
        self.event = "Probed";
      },
      | other => self.event = self.inbound(other, picks),
    }
  }
  fn observe(&self) -> Value {
    let s = &self.streams;
    let seen = s.probe.seen();
    let phase = match seen.error.as_deref() {
      | Some("Artery handshake timed out") => "TimedOut",
      | Some(other) => panic!("unexpected stream failure {other}"),
      | None if seen.pulled => "Active",
      | None if seen.requests > 0 => "Waiting",
      | None => "Start",
    };
    json!({"state":{
    "event":{"tag":self.event,"value":null},"phase":{"tag":phase,"value":null},
    "requests":seen.requests,"forwarded":seen.inbound>0 || !seen.data.is_empty(),
    "replies":self.replies()-self.before,
    "scheduled":s.control_timers.queued()+s.ordinary_timers.queued()>0,
    "harmless":seen.harmless>0
    }})
  }
}

fn config(step: &str, steps: usize, samples: usize) -> Config<RunConfig> {
  Config {
    test_name: format!("artery_handshake_stages {step}"),
    gen_config: RunConfig {
      spec: "specs/interface/artery_handshake_stages_contract.qnt".into(),
      main: None,
      init: Some("init".into()),
      step: Some(step.into()),
      seed: "0x2802".into(),
      max_samples: Some(samples),
      max_steps: Some(steps),
    },
  }
}

#[test]
#[ignore = "requires the Quint command or cached traces"]
fn artery_handshake_stages_match_quint_spec() {
  let (driver, log) = drive("step", Walk::new());
  let outcome = if is_cache_mode() {
    replay_cached(driver, "artery_handshake_stages_contract/step")
  } else {
    run_test(driver, config("step", 5, 180))
  };
  let mut actions = log.assert_followed(outcome);
  // Few random walks of `step` get past the replacement of a peer.
  let (driver, log) = drive("restartStep", Walk::new());
  let outcome = if is_cache_mode() {
    replay_cached(driver, "artery_handshake_stages_contract/restartStep")
  } else {
    run_test(driver, config("restartStep", 5, 40))
  };
  let restarted = log.assert_followed(outcome);
  for action in ["lateHandshake", "livePayload", "earlierPayload", "retiredPayload"] {
    assert!(restarted.contains(action), "no walk of restartStep takes {action}");
  }
  actions.extend(restarted);
  let (driver, log) = drive("takenBackStep", Walk::new());
  let outcome = if is_cache_mode() {
    replay_cached(driver, "artery_handshake_stages_contract/takenBackStep")
  } else {
    run_test(driver, config("takenBackStep", 6, 4))
  };
  let taken_back = log.assert_followed(outcome);
  let path = ["init", "unknown", "request", "mutantReplacePeer", "lateHandshake", "control", "expire"];
  assert_eq!(taken_back, path.map(str::to_owned).into());
  let all = [
    "init",
    "pull",
    "complete",
    "retry",
    "timeout",
    "unknown",
    "request",
    "deliver",
    "restartPeer",
    "lateHandshake",
    "livePayload",
    "earlierPayload",
    "retiredPayload",
    "quarantined",
    "heartbeat",
    "flush",
    "ordinary",
    "control",
    "endControl",
    "expire",
    "missing",
    "probe",
    "inject",
    "ordinaryUse",
    "skipProbe",
    "probeAfterUse",
    "idle",
  ];
  assert_eq!(actions, all.map(str::to_owned).into());
}

#[test]
#[ignore = "requires the Quint command or cached traces"]
fn artery_handshake_stages_reject_each_mutant() {
  for (step, action, field, steps, expected_value, actual_value) in [
    ("mutantStepStale", "mutantDropLive", "forwarded", 5, json!(false), json!(true)),
    // Admission that knows the current incarnation only loses what the replaced one still has in flight.
    ("mutantStepDropEarlier", "mutantDropEarlier", "forwarded", 4, json!(false), json!(true)),
    // A peer that refuses the late handshake keeps the other incarnation, so the hint quarantines nothing.
    ("mutantStepIgnoreLate", "mutantIgnoreLate", "harmless", 6, json!(false), json!(true)),
    ("mutantStepDeadline", "mutantLoseDeadline", "scheduled", 4, json!(false), json!(true)),
    ("mutantUnknown", "mutantUnknown", "forwarded", 1, json!(true), json!(false)),
    ("mutantOrdinary", "mutantOrdinary", "scheduled", 1, json!(true), json!(false)),
    ("mutantStepQuarantined", "mutantQuarantined", "forwarded", 3, json!(true), json!(false)),
    // With a timestamp of its own, the control lane probes a peer that the ordinary lane has just used.
    ("mutantStepLaneLocalUse", "mutantLaneLocalUse", "requests", 4, json!(2), json!(1)),
  ] {
    let (driver, log) = drive(step, Walk::new());
    let id = format!("artery_handshake_stages_contract/{step}");
    let outcome = if is_cache_mode() { replay_cached(driver, &id) } else { run_test(driver, config(step, steps, 1)) };
    let path = format!("state.{field}");
    log.assert_rejected(outcome, &[action], &[&path]);
    assert_eq!(*log.differing.borrow(), [path].into(), "{action}: exact divergent field");
    let (expected, actual) = log.mismatch.take().expect("the first divergent state");
    assert_eq!(
      (&expected["state"][field], &actual["state"][field]),
      (&expected_value, &actual_value),
      "{action}: {field} model and implementation"
    );
  }
}

#[test]
fn hosted_interpreter_probes_an_idle_registered_peer() {
  let node = TestNode::threaded("handshakeProbes");
  let supervisor = StreamSupervisor::start(&node.system).unwrap();
  let clock = supervisor.clock().unwrap();
  let timers = StageTimerRegistry::new(clock.clone());
  let probe = Probe::default();
  let graph = outbound(
    &probe,
    probe.peer(AssociationState::with_peer(remote().uid()), clock),
    &timers,
    TestTime::dilated(Duration::from_millis(40)),
  );
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  materializer.materialize_interpreter(graph, Some(timers)).unwrap();
  let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(10));
  while probe.seen().requests < 3 && Instant::now() < deadline {
    thread::sleep(TestTime::dilated(Duration::from_millis(5)));
  }
  let seen = probe.seen();
  materializer.shutdown();
  node.system.terminate();
  assert!(seen.pulled && seen.requests >= 3);
  assert!(seen.error.is_none());
}
