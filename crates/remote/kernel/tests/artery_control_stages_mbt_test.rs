// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replay both walks of the control contract through actor-hosted graph interpreters on a clock that the
//! test moves.

extern crate fraktor_remote_testkit;

mod support {
  mod control_stream;
  mod quint_replay;
  mod test_host;
  mod test_node;
  mod test_time;

  pub(super) use control_stream::{
    delivery, delivery_stage, msg, numbered, recv, reply, Delivery, Host, Inbound, Report, Run, TestAssociation, RESEND,
  };
  pub(super) use quint_replay::{drive, is_cache_mode, replay_cached, Picks, Replayed};
  pub(super) use test_time::TestTime;
}

use std::{
  collections::BTreeSet,
  sync::{
    mpsc::{self, Receiver},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  artery::control_stages::{
    handles::OutboundControlIngress, DeliveryInput, InboundControlJunctionStage, OutboundControlJunctionStage,
    SystemMessageAckerStage,
  },
  control::{HandshakeReq, UniqueAddress},
  control_junction::JunctionMessage::{self, Control, Ordinary},
  handshake::OutboundItem,
  system_message::{delivery::DeliveryItem, SystemMessageReply},
};
use fraktor_remote_kernel_domain::system_message::ReplyKind::{Ack, Nack};
use fraktor_stream_kernel::kernel::{stage::callback::AsyncCallback, traversal::NotUsed};
use quint_connect::runner::{run_test, Config, RunConfig};
use serde::Serialize;
use serde_json::{json, Value};
use support::{
  delivery, delivery_stage, drive, is_cache_mode, msg, numbered, recv, replay_cached, reply, Delivery, Host, Inbound,
  Picks, Replayed, Report, Run, TestAssociation, TestTime, RESEND,
};

type Acker = Run<(u64, DeliveryItem<u64>), u64, NotUsed>;

#[derive(Default, Serialize)]
struct Counters {
  controls: usize,
  ordinary: usize,
  notified: usize,
  forwarded: usize,
  nacks: usize,
  delivered: usize,
  ack: u64,
  sequence: u64,
  dead: usize,
  quarantined: bool,
  resent: usize,
  completed: bool,
  expired: bool,
  disposed: bool,
  closed: bool,
  late: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
  None,
  LeakControl,
  ForgetSender,
  SkipTick,
  NumberOther,
  AnswerOther,
  KeepRequest,
  LoseHandshake,
  LoseClear,
}

/// The time after which a deadline has passed. The scheduler rounds it up to its next tick of 10 ms.
fn after(delay: Duration) -> Duration {
  TestTime::dilated(delay) + Duration::from_millis(10)
}

struct Streams {
  outbound: Run<u64, JunctionMessage<u64>, OutboundControlIngress<u64>>,
  inbound: Inbound,
  observed: Receiver<SystemMessageReply>,
  acker: Acker,
  replies: Receiver<SystemMessageReply>,
  sender: Delivery,
  reports: Receiver<Report>,
  counts: Counters,
  fault: Fault,
  host: Host,
}

impl Streams {
  fn new(fault: Fault) -> Self {
    let mut host = Host::new(false);
    let outbound = host.run(OutboundControlJunctionStage::new(1));
    let (inbound, sender, reports) = delivery(&host, 1);
    let (tx, observed) = mpsc::channel();
    let attach = inbound.mat.attach(Arc::new(move |item| {
      if let Some(value) = item {
        tx.send(*value).unwrap();
      }
    }));
    let (tx, replies) = mpsc::channel();
    let acker = host.run(SystemMessageAckerStage::new(9, move |_, response| tx.send(response).unwrap()));
    host.settle();
    attach.value().expect("the observer is registered").unwrap();
    Self { outbound, inbound, observed, acker, replies, sender, reports, counts: Counters::default(), fault, host }
  }

  fn control(&mut self, item: JunctionMessage<SystemMessageReply>) {
    self.inbound.send(item);
    self.host.settle();
  }

  fn intercept(&mut self) {
    let value = reply(Ack, 8, 1);
    self.control(Control(value));
    self.counts.notified += usize::from(recv(&self.observed) == value);
    if self.fault == Fault::LeakControl {
      self.control(Ordinary(value));
    }
    self.counts.forwarded += self.inbound.output.try_iter().count();
  }

  fn receive(&mut self, n: u64, origin: u64) {
    self.acker.send((origin, msg(n)));
    self.host.settle();
    let response = recv(&self.replies);
    self.counts.nacks += usize::from(response.kind() == Nack);
    self.counts.ack = response.seq_no().raw();
    self.counts.delivered += self.acker.output.try_iter().count();
  }

  fn send(&mut self, n: u64) {
    self.sender.system(n);
    self.host.settle();
  }

  fn restart_delivery(&mut self, give_up: Duration) {
    let (association, reports) = TestAssociation::new();
    self.sender = self.host.run(delivery_stage(1, give_up, self.inbound.mat.clone(), &association));
    self.reports = reports;
    self.host.settle();
  }

  /// Whether the delivery stage stopped with message 1 pending.
  fn gave_up_message(&self) -> bool {
    self.reports.try_iter().eq([Report::DeadLetter(1), Report::Quarantined])
  }

  fn sender_completed(&self) -> bool {
    self.sender.end.value().is_some_and(|end| end.is_ok())
  }

  fn expire(&mut self) {
    self.restart_delivery(Duration::from_millis(5));
    self.send(1);
    assert_eq!(self.sender.item(), msg(1), "expire.sequence");
    self.host.node.advance(after(RESEND));
    let failed = self.sender.end.value().is_some_and(|end| end.is_err_and(|e| e.to_string().contains("gave up")));
    self.counts.expired = failed && self.gave_up_message();
  }

  fn dispose(&mut self) {
    self.restart_delivery(Duration::from_secs(5));
    self.send(1);
    assert_eq!(self.sender.item(), msg(1), "dispose.sequence");
    self.inbound.finish();
    self.host.settle();
    self.counts.disposed = self.gave_up_message();
  }

  fn acknowledge(&mut self) {
    self.control(Control(reply(Ack, 9, 1)));
    self.counts.completed = self.sender_completed();
  }

  fn retry(&mut self) {
    if self.fault == Fault::SkipTick {
      // The reply comes before the clock moves, so there is nothing left to retry.
      self.control(Control(reply(Ack, 9, 1)));
      self.sender.completed();
    }
    self.host.node.advance(after(RESEND));
    self.counts.resent += self.sender.output.try_iter().count();
  }
}

impl Replayed for Streams {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    match action {
      | "init" | "finish" => {},
      | "inject" => {
        self.outbound.mat.send_control_message(7);
        self.host.settle();
        self.counts.controls += usize::from(self.outbound.next() == Control(7));
      },
      | "ordinary" => {
        self.outbound.send(8);
        self.host.settle();
        self.counts.ordinary += usize::from(self.outbound.next() == Ordinary(8));
      },
      | "intercept" => self.intercept(),
      | "pass" => {
        let item = reply(Ack, 8, 2);
        self.control(Ordinary(item));
        self.counts.forwarded += usize::from(self.inbound.next() == item);
      },
      | "gap" => self.receive(picks.get("incoming"), 1),
      | "accept" => self.receive(1, 1),
      | "duplicate" => self.receive(1, if self.fault == Fault::ForgetSender { 2 } else { 1 }),
      | "send" => {
        self.send(1);
        let DeliveryItem::Sequenced(envelope) = self.sender.item() else { panic!("the message has a number") };
        self.counts.sequence = envelope.seq_no().raw();
      },
      | "overflow" => {
        self.send(2);
        let reports: Vec<_> = self.reports.try_iter().collect();
        self.counts.dead = reports.iter().filter(|report| **report == Report::DeadLetter(2)).count();
        self.counts.quarantined = reports.contains(&Report::Quarantined);
        self.sender.finish();
        self.host.settle();
      },
      | "retry" => self.retry(),
      | "acknowledge" => self.acknowledge(),
      | "expire" => self.expire(),
      | "dispose" => self.dispose(),
      | "close" => {
        self.counts.closed = self.inbound.end.value().is_some_and(|end| end.is_ok()) && self.sender_completed();
      },
      | "attachLate" => {
        self.restart_delivery(Duration::from_secs(5));
        self.counts.late = self.sender_completed();
      },
      | other => panic!("unknown control action {other}"),
    }
  }

  fn observe(&self) -> Value {
    json!({"state":self.counts})
  }
}

/// One delivery stage whose outlet has demand only when a step asks, and the acker of the other system.
struct Lane {
  host: Host,
  association: TestAssociation,
  reports: Receiver<Report>,
  sender: Delivery,
  ask: AsyncCallback<()>,
  acker: Acker,
  replies: Receiver<SystemMessageReply>,
  last: Value,
  pushes: usize,
  lost: usize,
  quarantined: bool,
  accepted: usize,
  answers: usize,
  fault: Fault,
}

impl Lane {
  fn new(fault: Fault) -> Self {
    let mut host = Host::new(false);
    let control = host.run(InboundControlJunctionStage::new());
    let (association, reports) = TestAssociation::new();
    // One more than the model keeps pending: a full buffer refuses a message before it looks at the incarnation.
    let (sender, ask) = host.run_valve(delivery_stage(2, Duration::from_secs(5), control.mat, &association));
    let (tx, replies) = mpsc::channel();
    let acker = host.run(SystemMessageAckerStage::new(9, move |_, response| tx.send(response).unwrap()));
    host.settle();
    let last = json!({"tag": "Nothing", "value": null});
    let (pushes, lost, accepted, answers) = (0, 0, 0, 0);
    Self {
      host,
      association,
      reports,
      sender,
      ask,
      acker,
      replies,
      last,
      pushes,
      lost,
      quarantined: false,
      accepted,
      answers,
      fault,
    }
  }

  fn ask(&mut self) {
    self.ask.invoke(());
    self.host.settle();
  }

  fn push(&mut self, input: DeliveryInput<u64>) {
    self.sender.send(OutboundItem::User(input));
    self.host.settle();
  }

  fn system(&mut self) {
    self.push(DeliveryInput::System(1));
  }

  fn other(&mut self) {
    let input = if self.fault == Fault::NumberOther { DeliveryInput::System(7) } else { DeliveryInput::Other(7) };
    self.push(input);
  }

  fn request(&mut self) {
    let address = |port| Address::with_host_port("pekko", "peer", "127.0.0.1", port);
    let request = HandshakeReq::new(UniqueAddress::new(address(25520), 1), address(25521));
    self.sender.send(OutboundItem::HandshakeReq(request));
    self.host.settle();
  }

  /// Lets the resend interval of the last system message pass.
  fn tick(&mut self) {
    self.host.node.advance(after(RESEND));
  }

  fn clear(&mut self, notice: u32) {
    if self.fault != Fault::LoseClear {
      self.push(DeliveryInput::Clear(notice));
    }
  }

  fn accept_other(&mut self) {
    let item = if self.fault == Fault::AnswerOther { numbered(1, 7) } else { DeliveryItem::Unsequenced(7) };
    self.acker.send((1, item));
    self.host.settle();
    self.accepted += self.acker.output.try_iter().filter(|message| *message == 7).count();
    self.answers += self.replies.try_iter().count();
  }

  fn collect(&mut self) {
    for item in self.sender.output.try_iter() {
      self.pushes += 1;
      self.last = match item {
        | OutboundItem::HandshakeReq(_) => json!({"tag": "Request", "value": null}),
        | OutboundItem::User(DeliveryItem::Unsequenced(_)) => json!({"tag": "Plain", "value": null}),
        | OutboundItem::User(DeliveryItem::Sequenced(envelope)) => {
          json!({"tag": "System", "value": envelope.seq_no().raw()})
        },
      };
    }
    for report in self.reports.try_iter() {
      match report {
        | Report::DeadLetter(_) => self.lost += 1,
        | Report::Quarantined => self.quarantined = true,
      }
    }
  }
}

impl Replayed for Lane {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    match action {
      | "init" => {},
      | "passRequest" => {
        self.ask();
        self.request();
      },
      | "passOther" => {
        self.ask();
        self.other();
        self.accept_other();
      },
      | "number" | "settle" => {
        self.ask();
        self.system();
      },
      | "tickFirst" | "tickAgain" => {
        self.ask();
        self.tick();
      },
      | "refuseRequest" if self.fault == Fault::KeepRequest => self.push(DeliveryInput::Other(0)),
      | "refuseRequest" => self.request(),
      | "holdOther" => self.other(),
      | "releaseOther" => self.ask(),
      | "renew" if self.fault == Fault::LoseHandshake => {},
      | "renew" => self.association.handshake(10),
      | "ignoreClear" | "consumeClear" => {
        self.ask();
        self.clear(picks.get("notice"));
      },
      | "restart" | "renumber" => self.system(),
      | "replace" => {
        self.association.handshake(11);
        self.ask();
        self.tick();
      },
      | other => panic!("unknown delivery action {other}"),
    }
    self.collect();
  }

  fn observe(&self) -> Value {
    json!({"state": {
      "last": self.last,
      "pushes": self.pushes,
      "lost": self.lost,
      "quarantined": self.quarantined,
      "accepted": self.accepted,
      "answers": self.answers,
    }})
  }
}

/// Replays the walk of `step`. Without a `divergence` it returns the actions that the walk took. With one,
/// the walk must part from the code at that action, on these values only.
fn replay<T: Replayed>(target: T, step: &str, divergence: Option<(&str, &[&str])>) -> BTreeSet<String> {
  let (driver, log) = drive(step, target);
  let outcome = if is_cache_mode() {
    replay_cached(driver, &format!("artery_control_stages_contract/{step}"))
  } else {
    run_test(
      driver,
      Config {
        test_name: format!("artery_control_stages_{step}"),
        gen_config: RunConfig {
          spec: "specs/interface/artery_control_stages_contract.qnt".into(),
          main: None,
          init: Some("init".to_owned()),
          step: Some(step.to_owned()),
          max_samples: Some(1),
          max_steps: Some(15),
          seed: "0x2802".to_owned(),
        },
      },
    )
  };
  if let Some((action, fields)) = divergence {
    log.assert_rejected(outcome, &[action], fields);
    return BTreeSet::new();
  }
  log.assert_followed(outcome)
}

const CONTROL: [&str; 16] = [
  "init",
  "inject",
  "ordinary",
  "intercept",
  "pass",
  "gap",
  "accept",
  "duplicate",
  "send",
  "overflow",
  "retry",
  "acknowledge",
  "expire",
  "dispose",
  "close",
  "attachLate",
];

const DELIVERY: [&str; 16] = [
  "init",
  "passRequest",
  "passOther",
  "number",
  "tickFirst",
  "refuseRequest",
  "tickAgain",
  "holdOther",
  "releaseOther",
  "renew",
  "ignoreClear",
  "restart",
  "consumeClear",
  "renumber",
  "replace",
  "settle",
];

#[test]
#[ignore = "requires Quint or the cached trace in the remote replay suite"]
fn artery_control_stages_matches_quint_spec() {
  let control = replay(Streams::new(Fault::None), "controlStep", None);
  assert_eq!(control, CONTROL.map(str::to_owned).into(), "missing control action");
  let delivery = replay(Lane::new(Fault::None), "deliveryStep", None);
  assert_eq!(delivery, DELIVERY.map(str::to_owned).into(), "missing delivery action");
}

#[test]
#[ignore = "requires Quint or the cached trace in the remote replay suite"]
fn artery_control_stages_rejects_each_mutant() {
  for (fault, action, field) in [
    (Fault::LeakControl, "intercept", "state.forwarded"),
    (Fault::ForgetSender, "duplicate", "state.delivered"),
    (Fault::SkipTick, "retry", "state.resent"),
  ] {
    replay(Streams::new(fault), "controlStep", Some((action, &[field])));
  }
  let numbering: &[&str] = &["state.last", "state.lost"];
  for (fault, action, fields) in [
    (Fault::NumberOther, "passOther", &["state.last"][..]),
    (Fault::AnswerOther, "passOther", &["state.answers"][..]),
    (Fault::KeepRequest, "tickAgain", &["state.last"][..]),
    (Fault::LoseHandshake, "restart", numbering),
    (Fault::LoseClear, "consumeClear", &["state.lost"][..]),
  ] {
    replay(Lane::new(fault), "deliveryStep", Some((action, fields)));
  }
}
