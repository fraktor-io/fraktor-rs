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

//! `quint-connect` replay of `specs/interface/remote_handshake_contract.qnt` against `ArteryAssociation`
//! (#2404, #2497). The fake outlet, timers, and clock record the effects the
//! association has on its ports.

extern crate fraktor_remote_testkit;

use std::{
  cell::{Cell, RefCell},
  collections::BTreeSet,
  fmt,
  path::Path,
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
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;
use serde_json::{json, Value};

const SEED: &str = "0x2497";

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
  json!({ "tag": tag, "value": null })
}

fn tagged(tag: &str, value: Value) -> Value {
  json!({ "tag": tag, "value": value })
}

/// A peer of the spec. The spec names an address by its system.
#[derive(Clone, Debug, Deserialize)]
struct ModelPeer {
  address: String,
  uid: u64,
}

impl ModelPeer {
  fn unique(&self) -> UniqueAddress {
    UniqueAddress::new(address(&self.address), self.uid)
  }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum ModelHandshake {
  RequestFrom { from: ModelPeer, to: String },
  ResponseFrom(ModelPeer),
}

impl ModelHandshake {
  fn message(&self) -> HandshakeMessage {
    match self {
      | Self::RequestFrom { from, to } => HandshakeMessage::Request(HandshakeReq::new(from.unique(), address(to))),
      | Self::ResponseFrom(from) => HandshakeMessage::Response(HandshakeRsp::new(from.unique())),
    }
  }
}

/// A step of the spec with what its `lastAction` holds.
#[derive(Clone, Debug)]
struct Call {
  action: String,
  message: Option<ModelHandshake>,
  control_lane: bool,
  uid: u64,
}

impl Call {
  fn of(step: &dyn StepView) -> Self {
    let pick = |name| step.nondet_pick(name).cloned();
    Self {
      action: step.action_taken().to_owned(),
      message: pick("message").map(|message| ModelHandshake::deserialize(message).expect("a handshake message")),
      control_lane: pick("controlLane").is_some_and(|lane| bool::deserialize(lane).expect("a flag")),
      uid: pick("uid").map_or(0, |uid| u64::deserialize(uid).expect("a UID")),
    }
  }
}

/// The model's `unregistered` (-1) for no peer UID, the UID otherwise.
fn model_uid(uid: Option<u64>) -> i64 {
  uid.map_or(-1, |uid| i64::try_from(uid).expect("a model UID"))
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
  history: Vec<Call>,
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

  fn step(&mut self, call: &Call) {
    let name = call.action.as_str();
    match name {
      | "Init" => *self = Self::new(AssociationState::new()),
      | "InitKnown" => *self = Self::new(AssociationState::with_peer(REMOTE_UID)),
      | "FirstPull" | "NextPull" | "ReentrantPull" | "PullStoppedLane" => self.association.pull(),
      | "RetryTick" => self.association.on_timer(TimerKey::HandshakeRetry),
      | "OfferUser" => self.association.offer(7).expect("the lane takes the offer"),
      | "SendUser" => self.association.push_next(),
      | "AcceptProbedInput" => {
        let rearm = self.association.injection_due();
        self.association.push_next();
        self.held_during_probe = self.association.has_pending();
        if rearm {
          assert!(self.timers.0.borrow().contains(&TimerKey::InjectHandshake), "injection timer rearmed");
        }
      },
      | "InjectTick" => {
        self.timers.0.borrow_mut().remove(&TimerKey::InjectHandshake);
        self.association.on_timer(TimerKey::InjectHandshake);
        self.inject_ticked = true;
      },
      | "IdleElapsed" => {
        let interval = HandshakeTransportSettings::DEFAULT.liveness_probe_interval().as_nanos();
        self.clock.0.set(self.clock.0.get() + u64::try_from(interval).expect("interval"));
        self.responded_since_idle = false;
      },
      | "LivenessTick" => self.association.on_timer(TimerKey::LivenessProbe),
      | "ReceiveHandshake" => {
        let message = call.message.as_ref().expect("the step has a handshake").message();
        let control = call.control_lane;
        let responded = control
          && matches!(&message, HandshakeMessage::Response(response) if response.from().address() == &address("remote"));
        self.admissible_receipt = self.association.receive_handshake(message, control);
        self.responded_since_idle |= responded;
      },
      | "CompleteHandshake" => {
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
      | "FinishCallback" => self.association.finish_callback(),
      | "ReceiveUser" => {
        let origin = call.uid;
        self.origin_was_known = self.association.state().is_known_origin(origin);
        self.incoming =
          if self.association.admit_user(origin) { tagged("Delivered", json!(origin)) } else { unit("Dropped") };
      },
      | "Timeout" => self.association.on_timer(TimerKey::HandshakeTimeout),
      | "CancelLane" => self.association.cancel(),
      | "RestartLane" => {
        self.association.restart_lane();
        self.fresh_lane();
      },
      | "RetirePeer" => {
        self.association.quarantine_peer();
        self.fresh_lane();
      },
      | other => panic!("unexpected Quint action: {other}"),
    }
    if !self.association.phase().is_running()
      || self.association.has_demand()
      || matches!(name, "RestartLane" | "RetirePeer")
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
    for call in &self.history {
      probe.step(call);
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
    let known: Vec<u64> = association.state().known().iter().copied().collect();
    let retired: Vec<u64> = association.state().retired().iter().copied().collect();
    json!({
        "phase": phase,
        "inputAfterProbe": input_after_probe,
        "heldDuringProbe": self.held_during_probe,
        "deferredDeadline": deferred_deadline,
        "originWasKnown": self.origin_was_known,
        "completionDropped": self.completion_dropped,
        "peerUid": model_uid(association.state().peer_uid()),
        "known": known,
        "retired": retired,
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
    })
  }
}

/// `value` as the trace holds it: every number is a text.
fn in_trace(value: Value) -> Value {
  match value {
    | Value::Number(number) => Value::String(number.to_string()),
    | Value::Array(values) => values.into_iter().map(in_trace).collect(),
    | Value::Object(fields) => fields.into_iter().map(|(name, value)| (name, in_trace(value))).collect(),
    | other => other,
  }
}

/// What a test reads after the runner has consumed the driver.
#[derive(Clone, Default)]
struct Log {
  steps: Rc<Cell<usize>>,
  action: Rc<RefCell<String>>,
  divergence: Rc<RefCell<Option<String>>>,
}

impl fmt::Debug for Log {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "step {} {}", self.steps.get(), self.action.borrow())
  }
}

#[derive(Debug, Deserialize)]
#[serde(from = "Value")]
struct ComparedState {
  association: Value,
  log: Option<Log>,
}

impl From<Value> for ComparedState {
  fn from(association: Value) -> Self {
    Self { association, log: None }
  }
}

impl PartialEq for ComparedState {
  /// Records every field that differs as `field: spec value, implementation value`.
  fn eq(&self, other: &Self) -> bool {
    let (implementation, spec) = if self.log.is_some() { (self, other) } else { (other, self) };
    let expected = spec.association.as_object().expect("the association is a record");
    let actual = implementation.association.as_object().expect("the association is a record");
    assert!(expected.keys().eq(actual.keys()), "the driver observes every field of the spec");
    let differing: Vec<String> = expected
      .iter()
      .filter(|(field, want)| &actual[*field] != *want)
      .map(|(field, want)| format!("{field}: {want} is {}", actual[field]))
      .collect();
    if differing.is_empty() {
      return true;
    }
    let log = implementation.log.as_ref().expect("one side is the implementation");
    let step = log.steps.get().saturating_sub(1);
    *log.divergence.borrow_mut() = Some(format!("{step} {}, {}", log.action.borrow(), differing.join(", ")));
    false
  }
}

struct HandshakeDriver {
  harness: Harness,
  log: Log,
}

impl ReplayDriver for HandshakeDriver {
  type State = ComparedState;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["association"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let call = Call::of(step);
    self.log.steps.set(self.log.steps.get() + 1);
    call.action.clone_into(&mut self.log.action.borrow_mut());
    self.harness.step(&call);
    self.harness.history.push(call);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(ComparedState { association: in_trace(self.harness.observe()), log: Some(self.log.clone()) })
  }
}

impl State<HandshakeDriver> for ComparedState {
  fn from_driver(driver: &HandshakeDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for HandshakeDriver {
  type State = ComparedState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays `run`: nothing, or where the implementation left it.
fn replay(run: &str) -> Result<(), String> {
  let log = Log::default();
  let driver = HandshakeDriver { harness: Harness::new(AssociationState::new()), log: log.clone() };
  let result = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => ItfRunner::replay_entry(
      Path::new(env!("CARGO_MANIFEST_DIR")),
      &format!("remote_handshake_contract/{run}"),
      driver,
    ),
    | ReplayMode::Live => {
      let config = TestRunner {
        test_name: run.into(),
        gen_config: TestConfig {
          spec: "specs/interface/remote_handshake_contract.qnt".into(),
          main: Some("remote_handshake".into()),
          test: run.into(),
          max_samples: Some(1),
          seed: SEED.into(),
        },
      };
      run_test(driver, config)
    },
  };
  assert!(log.steps.get() > 0, "{run}: the replay takes a step");
  match (result, log.divergence.take()) {
    | (Ok(()), None) => Ok(()),
    | (Err(_), Some(divergence)) => Err(divergence),
    | (other, _) => panic!("{run}: the replay stopped without a divergence: {other:?}"),
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_handshake_runs_replay() {
  for run in [
    "firstPullSendsRequestTest",
    "waitAndRetryTest",
    "firstPullDuringCallbackTest",
    "requestCompletesAndRespondsTest",
    "quarantinedRequestRepliesTest",
    "quarantinedHandshakeCompletesTest",
    "earlierUidIsDeliveredTest",
    "earlierQuarantinedUidIsDroppedTest",
    "requestTimestampsTest",
    "requestAfterQuarantineRenewsTest",
    "responseFromLocalUidTouchesTest",
    "injectBeforeCompletionTest",
    "injectDuringCallbackTest",
    "injectThenLivenessProbeTest",
    "inputAfterLivenessProbeTest",
    "callbackDeadlineTest",
    "stoppedLaneUserDeliveryTest",
    "stoppedLaneStillRegistersTest",
    "stoppedLaneAdmitsRequestTest",
    "stoppedLaneCompletionTest",
    "zeroUidPeerTest",
    "timeoutAndCancellationTest",
    "deadlineBeforeFirstPullTest",
    "injectThenDrainPendingTest",
    "idleLivenessProbeTest",
  ] {
    assert_eq!(replay(run), Ok(()), "{run}");
  }
}

/// These runs of the spec take the broken step themselves. The replay must stop there, on these fields only.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_handshake_rejects_each_mutant() {
  for (run, divergence) in [
    ("bugSendUserBeforeResponseTest", r#"4 SendUser, demand: false is true, offer: false is true, output: {"tag":"UserSent","value":null} is {"tag":"RequestSent","value":{"from":{"address":"local","uid":"11"},"to":"remote"}}, users: "1" is "0""#),
    ("bugAcceptWrongDestinationTest", r#"1 ReceiveHandshake, admissibleReceipt: true is false, deferred: {"tag":"Completing","value":{"tag":"RequestFrom","value":{"from":{"address":"remote","uid":"21"},"to":"wrong"}}} is {"tag":"NoCompletion","value":null}"#),
    ("bugSendRequestFromCompletionCallbackTest", r#"4 ReentrantPull, demand: false is true, requests: "2" is "1""#),
    ("bugDeliverToUnregisteredZeroTest", r#"1 ReceiveUser, incoming: {"tag":"Delivered","value":"0"} is {"tag":"Dropped","value":null}"#),
    ("bugRejectLocalUidTest", r#"1 ReceiveHandshake, deferred: {"tag":"NoCompletion","value":null} is {"tag":"Completing","value":{"tag":"ResponseFrom","value":{"address":"remote","uid":"11"}}}"#),
    ("bugKeepDeferredAfterCompletionTest", r#"3 CompleteHandshake, deferred: {"tag":"Completing","value":{"tag":"ResponseFrom","value":{"address":"remote","uid":"21"}}} is {"tag":"NoCompletion","value":null}"#),
    ("bugWaitForAnotherPullAfterProbeTest", "7 AcceptProbedInput, idleLongEnough: true is false, injectTicked: true is false, injectionDue: true is false, inputAfterProbe: true is false, offer: true is false, pending: false is true"),
    ("bugDiscardCallbackDeadlineTest", r#"4 FinishCallback, deferredDeadline: true is false, phase: "Start" is "TimedOut", timeoutArmed: true is false"#),
    ("bugDropKnownWhileStoppedTest", r#"4 ReceiveUser, incoming: {"tag":"Dropped","value":null} is {"tag":"Delivered","value":"21"}"#),
    ("bugForgetEarlierUidTest", r#"3 ReceiveUser, incoming: {"tag":"Dropped","value":null} is {"tag":"Delivered","value":"21"}"#),
    ("bugSkipFirstRequestForKnownPeerTest", r#"1 FirstPull, output: {"tag":"NothingSent","value":null} is {"tag":"RequestSent","value":{"from":{"address":"local","uid":"11"},"to":"remote"}}, requests: "0" is "1""#),
    ("bugRejectRetiredUidTest", r#"3 CompleteHandshake, completionDropped: true is false, inCallback: false is true, peerAtCallback: "-1" is "21", replies: "0" is "1", reply: {"address":"","uid":"0"} is {"address":"local","uid":"11"}"#),
    ("bugKeepLaneStateAtTimeoutTest", "3 Timeout, retryArmed: true is false, timeoutArmed: true is false"),
    ("bugKeepDeadlineAfterLaneCompletesTest", "3 CompleteHandshake, timeoutArmed: true is false"),
    ("bugRenewEveryRegistrationTest", "3 CompleteHandshake, idleLongEnough: false is true, renewedAtCallback: true is false"),
    ("bugSkipResponseTouchTest", "3 ReceiveHandshake, idleLongEnough: true is false"),
    ("bugDropEarlyInjectTest", "2 InjectTick, injectionDue: false is true"),
    ("bugIgnoreWhileStoppedTest", r#"3 ReceiveHandshake, deferred: {"tag":"NoCompletion","value":null} is {"tag":"Completing","value":{"tag":"RequestFrom","value":{"from":{"address":"remote","uid":"21"},"to":"local"}}}"#),
    ("bugNotifyStoppedLaneTest", "4 CompleteHandshake, inCallback: true is false"),
  ] {
    let actual = replay(run);
    assert_eq!(actual, Err(divergence.to_owned()), "{run}");
  }
}
