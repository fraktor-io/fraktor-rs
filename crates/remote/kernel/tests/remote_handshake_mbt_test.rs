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

//! 1:1 MBT replay of `crates/remote/kernel/specs/interface/remote_handshake_contract.qnt` against
//! `ArteryAssociation` (#2404). The fake outlet, timers, and clock record the effects the
//! association has on its ports.

extern crate fraktor_remote_testkit;

mod support {
  mod remote_mbt;

  pub(super) use remote_mbt::{call, load, mismatch};
}

use std::{
  cell::{Cell, RefCell},
  collections::BTreeSet,
  rc::Rc,
  time::Duration,
};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  compression::CompressionMessage,
  control::{HandshakeReq, HandshakeRsp, UniqueAddress},
  handshake::{
    ArteryAssociation, AssociationState, ControlSender, HandshakeMessage, HandshakeOutlet, HandshakeReply,
    HandshakeTransportSettings, OutboundItem,
  },
};
use fraktor_remote_kernel_domain::{framing::StreamId, handshake::HandshakePhase};
use fraktor_remote_port::{RemoteClockPort, RemoteTimerPort, TimerKey};
use serde_json::{json, Value};
use support::{call, load, mismatch};

#[derive(Default)]
struct Recorded {
  requests: u64,
  users: u64,
  output: Value,
  replies: u64,
  reply: Value,
}

#[derive(Clone, Default)]
struct Outlet(Rc<RefCell<Recorded>>);

impl HandshakeOutlet<u32> for Outlet {
  fn push(&mut self, item: OutboundItem<u32>) {
    let mut recorded = self.0.borrow_mut();
    match item {
      | OutboundItem::HandshakeReq(request) => {
        recorded.requests += 1;
        recorded.output = tagged("RequestSent", json!({ "from": peer(request.from()), "to": name(request.to()) }));
      },
      | OutboundItem::User(_) => {
        recorded.users += 1;
        recorded.output = unit("UserSent");
      },
    }
  }
}

impl ControlSender for Outlet {
  fn send_control(&mut self, reply: HandshakeReply) {
    let response = reply.into_response();
    let mut recorded = self.0.borrow_mut();
    recorded.replies += 1;
    recorded.reply = peer(response.from());
  }

  fn send_compression(&mut self, message: &CompressionMessage) {
    panic!("a handshake test shares no table: {message:?}");
  }
}

#[derive(Clone, Default)]
struct Timers(Rc<RefCell<BTreeSet<TimerKey>>>);

impl RemoteTimerPort for Timers {
  fn schedule_once(&mut self, key: TimerKey, _delay: Duration) {
    self.0.borrow_mut().insert(key);
  }

  fn schedule_with_fixed_delay(&mut self, key: TimerKey, _interval: Duration) {
    self.0.borrow_mut().insert(key);
  }

  fn cancel(&mut self, key: TimerKey) {
    self.0.borrow_mut().remove(&key);
  }
}

#[derive(Clone, Default)]
struct Clock(Rc<Cell<u64>>);

impl RemoteClockPort for Clock {
  fn now_nanos(&self) -> u64 {
    self.0.get()
  }
}

type Association = ArteryAssociation<u32, Outlet, Timers, Clock>;

const LOCAL_UID: u64 = 11;
const REMOTE_UID: u64 = 21;
const REPLACEMENT_UID: u64 = 22;

fn address(system: &str) -> Address {
  Address::with_host_port("akka", system, "host", 2552)
}

fn name(address: &Address) -> String {
  address.system().to_owned()
}

fn peer(unique: &UniqueAddress) -> Value {
  json!({ "address": name(unique.address()), "uid": unique.uid() })
}

fn unit(tag: &str) -> Value {
  json!({ "tag": tag, "value": { "#tup": [] } })
}

fn tagged(tag: &str, value: Value) -> Value {
  json!({ "tag": tag, "value": value })
}

fn handshake(arg: &str) -> HandshakeMessage {
  let remote = UniqueAddress::new(address("remote"), REMOTE_UID);
  match arg {
    | "ResponseFrom(remote)" => HandshakeMessage::Response(HandshakeRsp::new(remote)),
    | "ResponseFrom(zeroPeer)" => {
      HandshakeMessage::Response(HandshakeRsp::new(UniqueAddress::new(address("remote"), 0)))
    },
    | "ResponseFrom({ ...remote, uid: local.uid })" => {
      HandshakeMessage::Response(HandshakeRsp::new(UniqueAddress::new(address("remote"), LOCAL_UID)))
    },
    | "ResponseFrom(replacement)" => {
      HandshakeMessage::Response(HandshakeRsp::new(UniqueAddress::new(address("remote"), REPLACEMENT_UID)))
    },
    | "RequestFrom(inboundRequest)" => HandshakeMessage::Request(HandshakeReq::new(remote, address("local"))),
    | "RequestFrom({ ...inboundRequest, from: replacement })" => HandshakeMessage::Request(HandshakeReq::new(
      UniqueAddress::new(address("remote"), REPLACEMENT_UID),
      address("local"),
    )),
    | "RequestFrom({ ...inboundRequest, to: \"wrong\" })" => {
      HandshakeMessage::Request(HandshakeReq::new(remote, address("wrong")))
    },
    | "RequestFrom({ from: local, to: local.address })" => {
      HandshakeMessage::Request(HandshakeReq::new(UniqueAddress::new(address("local"), LOCAL_UID), address("local")))
    },
    | other => panic!("unexpected handshake message: {other}"),
  }
}

/// The model's `unregistered` (-1) for no peer UID, the UID otherwise.
fn model_uid(uid: Option<u64>) -> i64 {
  uid.map_or(-1, |uid| i64::try_from(uid).expect("a model UID"))
}

fn uid(arg: &str) -> u64 {
  match arg {
    | "remote.uid" => REMOTE_UID,
    | "replacement.uid" => REPLACEMENT_UID,
    | literal => literal.parse().expect("a UID"),
  }
}

fn message_value(message: &HandshakeMessage) -> Value {
  match message {
    | HandshakeMessage::Request(request) => {
      tagged("RequestFrom", json!({ "from": peer(request.from()), "to": name(request.to()) }))
    },
    | HandshakeMessage::Response(response) => tagged("ResponseFrom", peer(response.from())),
  }
}

struct Harness {
  association: Association,
  outlet: Outlet,
  timers: Timers,
  clock: Clock,
  incoming: Value,
  requests_at_callback: u64,
  idle_at_callback: bool,
  peer_at_callback: i64,
  renewed_at_callback: bool,
  responded_since_idle: bool,
  inject_ticked: bool,
  admissible_receipt: bool,
  history: Vec<String>,
  held_during_probe: bool,
  origin_was_known: bool,
  completion_dropped: bool,
}

impl Harness {
  fn new(state: AssociationState) -> Self {
    let (outlet, timers, clock) = (Outlet::default(), Timers::default(), Clock::default());
    let association = Association::new(
      UniqueAddress::new(address("local"), LOCAL_UID),
      address("remote"),
      HandshakeTransportSettings::DEFAULT.lane(StreamId::Control),
      state,
      outlet.clone(),
      timers.clone(),
      clock.clone(),
    );
    let mut harness = Self {
      association,
      outlet,
      timers,
      clock,
      incoming: Value::Null,
      requests_at_callback: 0,
      idle_at_callback: false,
      peer_at_callback: -1,
      renewed_at_callback: false,
      responded_since_idle: false,
      inject_ticked: false,
      admissible_receipt: false,
      history: Vec::new(),
      held_during_probe: false,
      origin_was_known: false,
      completion_dropped: false,
    };
    harness.fresh_lane();
    harness
  }

  /// The model counts the output of the current lane only.
  fn fresh_lane(&mut self) {
    *self.outlet.0.borrow_mut() =
      Recorded { output: unit("NothingSent"), reply: json!({ "address": "", "uid": 0 }), ..Recorded::default() };
    self.origin_was_known = false;
    self.completion_dropped = false;
    self.incoming = unit("NoIncoming");
    self.requests_at_callback = 0;
    self.idle_at_callback = false;
    self.peer_at_callback = -1;
    self.renewed_at_callback = false;
    self.responded_since_idle = false;
    self.inject_ticked = false;
  }

  fn apply(&mut self, action: &str) -> Value {
    self.step(action);
    self.history.push(action.to_owned());
    self.observe()
  }

  fn step(&mut self, action: &str) {
    let (name, args) = call(action);
    match name {
      | "init" => *self = Self::new(AssociationState::new()),
      | "initKnown" => *self = Self::new(AssociationState::with_peer(REMOTE_UID)),
      | "firstPull" | "nextPull" | "reentrantPull" | "reenterWith" | "pullStoppedLane" => self.association.pull(),
      | "retryTick" => self.association.on_timer(TimerKey::HandshakeRetry),
      | "offerUser" => self.association.offer(7).expect("the lane takes the offer"),
      | "sendUser" | "sendUserWith" => self.association.push_next(),
      | "acceptProbedInput" | "acceptProbedInputWith" => {
        let rearm = self.association.injection_due();
        self.association.push_next();
        self.held_during_probe = self.association.has_pending();
        if rearm {
          assert!(self.timers.0.borrow().contains(&TimerKey::InjectHandshake), "injection timer rearmed");
        }
      },
      | "injectTick" => {
        self.timers.0.borrow_mut().remove(&TimerKey::InjectHandshake);
        self.association.on_timer(TimerKey::InjectHandshake);
        self.inject_ticked = true;
      },
      | "idleElapsed" => {
        let interval = HandshakeTransportSettings::DEFAULT.liveness_probe_interval().as_nanos();
        self.clock.0.set(self.clock.0.get() + u64::try_from(interval).expect("interval"));
        self.responded_since_idle = false;
      },
      | "livenessTick" => self.association.on_timer(TimerKey::LivenessProbe),
      | "receiveHandshake" | "receiveWith" | "rejectLocalUid" => {
        let message = handshake(args[0]);
        let control = args[1] == "true";
        let responded = control
          && matches!(&message, HandshakeMessage::Response(response) if response.from().address() == &address("remote"));
        self.admissible_receipt = self.association.receive_handshake(message, control);
        self.responded_since_idle |= responded;
      },
      | "completeHandshake" | "completeKeepingDeferred" => {
        let requests = self.outlet.0.borrow().requests;
        let idle = self.association.idle_long_enough();
        let peer = model_uid(self.association.state().peer_uid());
        let running = self.association.phase().is_running();
        let (from, request) = match self.association.deferred().expect("admitted handshake") {
          | HandshakeMessage::Request(request) => (request.from().uid(), true),
          | HandshakeMessage::Response(response) => (response.from().uid(), false),
        };
        let reply = self.association.complete_handshake();
        // Quarantine retains the UID, so a matching UID alone cannot establish completion.
        let completed = self.association.state().peer_uid() == Some(from)
          && (!running || self.association.in_callback())
          && (!request || reply.is_some());
        if completed {
          self.requests_at_callback = requests;
          self.idle_at_callback = idle;
          self.peer_at_callback = peer;
          self.renewed_at_callback = idle && !self.association.idle_long_enough();
        } else {
          self.completion_dropped = true;
        }
        if let Some(reply) = reply {
          self.association.outlet_mut().send_control(reply);
        }
        self.admissible_receipt = false;
      },
      | "finishCallback" | "finishCallbackWith" => self.association.finish_callback(),
      | "receiveUser" | "receiveUserWith" | "receiveUserChecking" => {
        let origin = uid(args[0]);
        self.origin_was_known = self.association.state().is_known_origin(origin);
        self.incoming =
          if self.association.admit_user(origin) { tagged("Delivered", json!(origin)) } else { unit("Dropped") };
      },
      | "timeout" => self.association.on_timer(TimerKey::HandshakeTimeout),
      | "cancelLane" => self.association.cancel(),
      | "restartLane" => {
        self.association.restart_lane();
        self.fresh_lane();
      },
      | "retirePeer" => {
        self.association.quarantine_peer();
        self.fresh_lane();
      },
      | other => panic!("unexpected Quint action: {other}"),
    }
    if !self.association.phase().is_running()
      || self.association.has_demand()
      || matches!(name, "restartLane" | "retirePeer")
    {
      self.held_during_probe = false;
    }
    // The model clears its marker with the injection it marks (sendRequest); a liveness probe
    // sends a request but leaves the injection due (Handshake.scala:176-178).
    if !self.association.injection_due() {
      self.inject_ticked = false;
    }
  }

  // Finish the callback and offer input on a separate lane so these observations
  // cannot consume the next action of the trace.
  fn probe_lane(&self) -> (bool, bool) {
    let mut probe = Self::new(AssociationState::new());
    for action in &self.history {
      probe.step(action);
    }
    let lane = &mut probe.association;
    if lane.in_callback() {
      lane.finish_callback();
      if lane.phase() == HandshakePhase::TimedOut {
        return (true, false);
      }
    }
    if lane.has_demand() || lane.has_pending() || !lane.phase().passes_user_messages() {
      return (false, false);
    }
    if !lane.has_offer() {
      lane.offer(7).expect("empty lane accepts probe input");
    }
    lane.push_next();
    (false, lane.has_pending())
  }

  fn observe(&self) -> Value {
    let (deferred_deadline, input_after_probe) = self.probe_lane();
    let association = &self.association;
    let recorded = self.outlet.0.borrow();
    let timers = self.timers.0.borrow();
    let phase = match association.phase() {
      | HandshakePhase::Start => "Start",
      | HandshakePhase::Waiting => "Waiting",
      | HandshakePhase::Completed => "Completed",
      | HandshakePhase::TimedOut => "TimedOut",
      | HandshakePhase::Stopped => "Stopped",
    };
    let deferred = association
      .deferred()
      .map_or_else(|| unit("NoCompletion"), |message| tagged("Completing", message_value(message)));
    let retired: Vec<u64> = association.state().retired().iter().copied().collect();
    json!({
      "association": {
        "phase": phase,
        "inputAfterProbe": input_after_probe,
        "heldDuringProbe": self.held_during_probe,
        "deferredDeadline": deferred_deadline,
        "originWasKnown": self.origin_was_known,
        "completionDropped": self.completion_dropped,
        "peerUid": model_uid(association.state().peer_uid()),
        "retired": { "#set": retired },
        "timeoutArmed": timers.contains(&TimerKey::HandshakeTimeout),
        "retryArmed": timers.contains(&TimerKey::HandshakeRetry),
        "demand": association.has_demand(),
        "offer": association.has_offer(),
        "pending": association.has_pending(),
        "injectionDue": association.injection_due(),
        "idleLongEnough": association.idle_long_enough(),
        "requests": recorded.requests,
        "users": recorded.users,
        "output": recorded.output,
        "deferred": deferred,
        "inCallback": association.in_callback(),
        "requestsAtCallback": self.requests_at_callback,
        "replies": recorded.replies,
        "reply": recorded.reply,
        "incoming": self.incoming,
        "idleAtCallback": self.idle_at_callback,
        "peerAtCallback": self.peer_at_callback,
        "renewedAtCallback": self.renewed_at_callback,
        "respondedSinceIdle": self.responded_since_idle,
        "injectTicked": self.inject_ticked,
        "admissibleReceipt": self.admissible_receipt,
      }
    })
  }
}

#[test]
fn remote_handshake_runs_replay() {
  for (run, rows) in load::<Value>(include_str!("remote_handshake_traces.json")) {
    let mut harness = Harness::new(AssociationState::new());
    let diff = mismatch(&rows, |action| harness.apply(action));
    assert!(diff.is_none(), "{run}: {diff:#?}");
  }
}

fn divergence(fixture: &str, run: &str) -> (usize, String, Value, Value) {
  let traces = load::<Value>(fixture);
  let mut harness = Harness::new(AssociationState::new());
  let diff = mismatch(&traces[run], |action| harness.apply(action)).expect("the mutant diverges");
  (diff.step, diff.action, diff.actual["association"].clone(), diff.expected["association"].clone())
}

fn with(actual: &Value, changes: Value) -> Value {
  let mut expected = actual.clone();
  for (key, value) in changes.as_object().expect("changes") {
    expected[key] = value.clone();
  }
  expected
}

#[test]
fn remote_handshake_rejects_each_mutant() {
  rejects_callback_and_lane_mutants();
  let (step, action, actual, expected) =
    divergence(include_str!("remote_handshake_reject_local_uid_traces.json"), "bugRejectLocalUidTest");
  assert_eq!((step, action.as_str()), (1, "rejectLocalUid(ResponseFrom({ ...remote, uid: local.uid }), true)"));
  assert_eq!(actual["deferred"]["tag"], json!("Completing"));
  assert_eq!(expected, with(&actual, json!({ "deferred": unit("NoCompletion") })));

  let (step, action, actual, expected) = divergence(
    include_str!("remote_handshake_bug_deliver_to_unregistered_zero_traces.json"),
    "bugDeliverToUnregisteredZeroTest",
  );
  assert_eq!((step, action.as_str()), (1, "receiveUserWith(0, true)"));
  assert_eq!(
    (actual["incoming"].clone(), expected["incoming"].clone()),
    (unit("Dropped"), tagged("Delivered", json!(0)))
  );

  let (step, action, actual, expected) = divergence(
    include_str!("remote_handshake_bug_keep_deferred_after_completion_traces.json"),
    "bugKeepDeferredAfterCompletionTest",
  );
  assert_eq!((step, action.as_str()), (3, "completeKeepingDeferred"));
  assert_eq!(
    (actual["deferred"]["tag"].clone(), expected["deferred"]["tag"].clone()),
    (json!("NoCompletion"), json!("Completing"))
  );

  let (step, action, actual, expected) =
    divergence(include_str!("remote_handshake_ignore_while_stopped_traces.json"), "stoppedLaneAdmitsRequestTest");
  assert_eq!((step, action.as_str()), (3, "receiveHandshake(RequestFrom(inboundRequest), false)"));
  assert_eq!(expected, with(&actual, json!({ "deferred": unit("NoCompletion") })));

  let (step, action, actual, expected) =
    divergence(include_str!("remote_handshake_notify_stopped_lane_traces.json"), "stoppedLaneCompletionTest");
  assert_eq!((step, action.as_str()), (4, "completeHandshake"));
  assert_eq!(expected, with(&actual, json!({ "inCallback": true })));

  let (step, action, actual, expected) = divergence(
    include_str!("remote_handshake_bug_send_user_before_response_traces.json"),
    "bugSendUserBeforeResponseTest",
  );
  assert_eq!(
    (step, action.as_str(), actual["users"].clone(), expected["users"].clone()),
    (4, "sendUserWith(false)", json!(0), json!(1))
  );

  let (step, action, actual, expected) = divergence(
    include_str!("remote_handshake_bug_accept_wrong_destination_traces.json"),
    "bugAcceptWrongDestinationTest",
  );
  assert_eq!(
    (step, action.as_str()),
    (1, "receiveWith(RequestFrom({ ...inboundRequest, to: \"wrong\" }), true, false)")
  );
  assert_eq!(
    (actual["deferred"]["tag"].clone(), expected["deferred"]["tag"].clone()),
    (json!("NoCompletion"), json!("Completing"))
  );

  let (step, action, actual, expected) = divergence(
    include_str!("remote_handshake_bug_send_request_from_callback_traces.json"),
    "bugSendRequestFromCompletionCallbackTest",
  );
  assert_eq!((step, action.as_str()), (4, "reenterWith(false)"));
  assert_eq!(expected, with(&actual, json!({ "requests": 2, "output": expected["output"].clone(), "demand": false })));

  let (step, action, actual, expected) =
    divergence(include_str!("remote_handshake_skip_known_peer_request_traces.json"), "firstPullSendsRequestTest");
  assert_eq!((step, action.as_str()), (3, "firstPull"));
  assert_eq!(expected, with(&actual, json!({ "requests": 0, "output": unit("NothingSent") })));

  let (step, action, actual, expected) =
    divergence(include_str!("remote_handshake_reject_retired_uid_traces.json"), "quarantinedRequestRepliesTest");
  assert_eq!((step, action.as_str(), actual["replies"].clone()), (4, "completeHandshake", json!(1)));
  assert_eq!((&actual["peerUid"], &expected["peerUid"]), (&json!(REMOTE_UID), &json!(REMOTE_UID)));
  assert_eq!((&actual["completionDropped"], &expected["completionDropped"]), (&json!(false), &json!(true)));
  assert_eq!(
    (actual["inCallback"].clone(), expected["replies"].clone(), expected["inCallback"].clone()),
    (json!(true), json!(0), json!(false)),
    "the quarantined UID handshake is rejected only in the mutant"
  );

  let (step, action, actual, expected) =
    divergence(include_str!("remote_handshake_keep_deadline_traces.json"), "waitAndRetryTest");
  assert_eq!((step, action.as_str(), actual["timeoutArmed"].clone()), (6, "completeHandshake", json!(false)));
  assert_eq!(expected, with(&actual, json!({ "timeoutArmed": true })));

  let (step, action, actual, expected) =
    divergence(include_str!("remote_handshake_keep_lane_state_at_timeout_traces.json"), "timeoutAndCancellationTest");
  assert_eq!((step, action.as_str()), (4, "timeout"));
  assert_eq!(expected["phase"], json!("TimedOut"));
  assert_eq!(actual["timeoutArmed"], json!(false));
  assert_eq!(expected["timeoutArmed"], json!(true));

  let (step, action, actual, expected) =
    divergence(include_str!("remote_handshake_renew_every_registration_traces.json"), "requestTimestampsTest");
  assert_eq!((step, action.as_str(), actual["idleLongEnough"].clone()), (3, "completeHandshake", json!(true)));
  assert_eq!(expected, with(&actual, json!({ "idleLongEnough": false, "renewedAtCallback": true })));

  let (step, action, actual, expected) =
    divergence(include_str!("remote_handshake_drop_early_inject_traces.json"), "injectBeforeCompletionTest");
  assert_eq!((step, action.as_str(), actual["injectionDue"].clone()), (2, "injectTick", json!(true)));
  assert_eq!(expected, with(&actual, json!({ "injectionDue": false })));

  let (step, action, actual, expected) =
    divergence(include_str!("remote_handshake_skip_response_touch_traces.json"), "quarantinedHandshakeCompletesTest");
  assert_eq!(
    (step, action.as_str(), actual["idleLongEnough"].clone()),
    (12, "receiveHandshake(ResponseFrom(remote), true)", json!(false))
  );
  assert_eq!(expected, with(&actual, json!({ "idleLongEnough": true })));
}

fn rejects_callback_and_lane_mutants() {
  let (step, action, actual, expected) = divergence(
    include_str!("remote_handshake_hold_input_after_probe_traces.json"),
    "bugWaitForAnotherPullAfterProbeTest",
  );
  assert_eq!((step, action.as_str()), (7, "acceptProbedInputWith(false)"));
  assert_eq!((actual["pending"].as_bool(), expected["pending"].as_bool()), (Some(true), Some(false)));
  assert_eq!((actual["injectionDue"].as_bool(), expected["injectionDue"].as_bool()), (Some(false), Some(true)));

  let (step, action, actual, expected) =
    divergence(include_str!("remote_handshake_drop_callback_deadline_traces.json"), "bugDiscardCallbackDeadlineTest");
  assert_eq!((step, action.as_str()), (4, "finishCallbackWith(false)"));
  assert_eq!((&actual["phase"], &expected["phase"]), (&json!("TimedOut"), &json!("Start")));

  let (step, action, actual, expected) =
    divergence(include_str!("remote_handshake_drop_known_while_stopped_traces.json"), "bugDropKnownWhileStoppedTest");
  assert_eq!((step, action.as_str()), (4, "receiveUserChecking(remote.uid, false, true)"));
  assert_eq!((&actual["incoming"], &expected["incoming"]), (&tagged("Delivered", json!(REMOTE_UID)), &unit("Dropped")));
}
