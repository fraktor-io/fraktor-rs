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

//! Replay the control contract through four actor-hosted graph interpreters.

extern crate fraktor_remote_testkit;

mod support {
  mod control_stream;
  mod quint_replay;
  mod test_host;
  mod test_node;
  mod test_time;

  pub(super) use control_stream::{delivery, msg, recv, reply, wait, Delivery, Host, Inbound, Run};
  pub(super) use quint_replay::{drive, is_cache_mode, replay_cached, Picks, Replayed};
  pub(super) use test_time::TestTime;
}

use std::{
  sync::{
    mpsc::{self, Receiver},
    Arc,
  },
  time::Duration,
};

use fraktor_remote_kernel::kernel::{
  artery::control_stages::{
    handles::OutboundControlIngress, OutboundControlJunctionStage, SystemMessageAckerStage, SystemMessageDeliveryStage,
  },
  control_junction::JunctionMessage::{self, Control, Ordinary},
  system_message::{SystemMessageEnvelope, SystemMessageReply},
};
use fraktor_remote_kernel_domain::system_message::ReplyKind::{Ack, Nack};
use fraktor_stream_kernel::kernel::traversal::NotUsed;
use quint_connect::runner::{run_test, Config, RunConfig};
use serde::Serialize;
use serde_json::{json, Value};
use support::{
  delivery, drive, is_cache_mode, msg, recv, replay_cached, reply, wait, Delivery, Host, Inbound, Picks, Replayed, Run,
  TestTime,
};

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
}

struct Streams {
  outbound: Run<u64, JunctionMessage<u64>, OutboundControlIngress<u64>>,
  inbound: Inbound,
  observed: Receiver<SystemMessageReply>,
  acker: Run<(u64, SystemMessageEnvelope<u64>), u64, NotUsed>,
  replies: Receiver<SystemMessageReply>,
  sender: Delivery,
  dead: Receiver<Vec<u64>>,
  counts: Counters,
  fault: Fault,
  host: Host,
}

impl Streams {
  fn new(fault: Fault) -> Self {
    let host = Host::new(true);
    let outbound = host.run(OutboundControlJunctionStage::new(1));
    let (inbound, sender, dead) = delivery(&host, 1);
    let (tx, observed) = mpsc::channel();
    let attach = inbound.mat.attach(Arc::new(move |item| {
      if let Some(value) = item {
        tx.send(*value).unwrap();
      }
    }));
    wait(|| attach.value()).unwrap();
    let (tx, replies) = mpsc::channel();
    let acker = host.run(SystemMessageAckerStage::new(9, move |_, response| tx.send(response).unwrap()));
    Self { outbound, inbound, observed, acker, replies, sender, dead, counts: Counters::default(), fault, host }
  }

  fn intercept(&mut self) {
    let value = reply(Ack, 8, 1);
    self.inbound.send(Control(value));
    self.counts.notified += usize::from(recv(&self.observed) == value);
    if self.fault == Fault::LeakControl {
      self.inbound.send(Ordinary(value));
    }
    self.inbound.await_pull();
    self.counts.forwarded += self.inbound.output.try_iter().count();
  }

  fn receive(&mut self, n: u64, origin: u64) {
    self.acker.send((origin, msg(n)));
    let response = recv(&self.replies);
    self.counts.nacks += usize::from(response.kind() == Nack);
    self.counts.ack = response.seq_no().raw();
    self.acker.await_pull();
    self.counts.delivered += self.acker.output.try_iter().count();
  }

  fn restart_delivery(&mut self, give_up: Duration) {
    let (tx, dead) = mpsc::channel();
    self.sender = self.host.run(SystemMessageDeliveryStage::new(
      9,
      1,
      TestTime::dilated(Duration::from_millis(50)),
      TestTime::dilated(give_up),
      self.inbound.mat.clone(),
      move |messages| drop(tx.send(messages)),
    ));
    self.dead = dead;
  }

  fn expire(&mut self) {
    self.restart_delivery(Duration::from_millis(5));
    self.sender.send(1);
    assert_eq!(self.sender.next(), msg(1), "expire.sequence");
    let end = wait(|| self.sender.end.value());
    self.counts.expired = end.is_err_and(|e| e.to_string().contains("gave up")) && recv(&self.dead) == [1];
  }

  fn dispose(&mut self) {
    self.restart_delivery(Duration::from_secs(5));
    self.sender.send(1);
    assert_eq!(self.sender.next(), msg(1), "dispose.sequence");
    self.inbound.finish();
    self.counts.disposed = recv(&self.dead) == [1];
  }

  fn tick(&mut self) {
    if self.fault == Fault::SkipTick {
      // Drain before the tick, preventing the materializer from issuing the retry.
      self.inbound.send(Control(reply(Ack, 9, 1)));
      self.sender.completed();
      self.counts.resent += self.sender.output.try_iter().count();
    } else {
      self.counts.resent += usize::from(self.sender.next() == msg(1));
    }
  }
}

impl Replayed for Streams {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    match action {
      | "init" | "finish" => {},
      | "inject" => {
        self.outbound.mat.send_control_message(7);
        self.counts.controls += usize::from(self.outbound.next() == Control(7));
      },
      | "ordinary" => {
        self.outbound.send(8);
        self.counts.ordinary += usize::from(self.outbound.next() == Ordinary(8));
      },
      | "intercept" => self.intercept(),
      | "pass" => {
        let item = reply(Ack, 8, 2);
        self.inbound.send(Ordinary(item));
        self.counts.forwarded += usize::from(self.inbound.next() == item);
      },
      | "gap" => self.receive(picks.get("incoming"), 1),
      | "accept" => self.receive(1, 1),
      | "duplicate" => self.receive(1, if self.fault == Fault::ForgetSender { 2 } else { 1 }),
      | "send" => {
        self.sender.send(1);
        self.counts.sequence = self.sender.next().seq_no().raw();
      },
      | "overflow" => {
        self.sender.send(2);
        let discarded = recv(&self.dead);
        self.counts.dead = discarded.len();
        self.counts.quarantined = discarded == [2];
        self.sender.finish();
      },
      | "tick" => self.tick(),
      | "acknowledge" => {
        self.inbound.send(Control(reply(Ack, 9, 1)));
        self.sender.completed();
        self.counts.completed = self.sender.end.is_completed();
      },
      | "expire" => self.expire(),
      | "dispose" => self.dispose(),
      | "close" => {
        self.counts.closed = wait(|| self.inbound.end.value()).is_ok() && wait(|| self.sender.end.value()).is_ok();
      },
      | "attachLate" => {
        self.restart_delivery(Duration::from_secs(5));
        self.counts.late = wait(|| self.sender.end.value()).is_ok();
      },
      | other => panic!("unknown control action {other}"),
    }
  }

  fn observe(&self) -> Value {
    json!({"state":self.counts})
  }
}

fn replay(fault: Fault, divergence: Option<(&str, &str)>) {
  let (driver, log) = drive("control stages", Streams::new(fault));
  let outcome = if is_cache_mode() {
    replay_cached(driver, "artery_control_stages_contract/step")
  } else {
    run_test(
      driver,
      Config {
        test_name: "artery_control_stages".to_owned(),
        gen_config: RunConfig {
          spec: "specs/interface/artery_control_stages_contract.qnt".into(),
          main: None,
          init: Some("init".to_owned()),
          step: Some("step".to_owned()),
          max_samples: Some(1),
          max_steps: Some(15),
          seed: "0x2802".to_owned(),
        },
      },
    )
  };
  if let Some((action, field)) = divergence {
    log.assert_rejected(outcome, &[action], &[field]);
  } else {
    let actions = log.assert_followed(outcome);
    assert_eq!(
      actions,
      [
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
        "tick",
        "acknowledge",
        "expire",
        "dispose",
        "close",
        "attachLate"
      ]
      .map(str::to_owned)
      .into(),
      "missing control action"
    );
  }
}

#[test]
#[ignore = "requires Quint or the cached trace in the remote replay suite"]
fn artery_control_stages_matches_quint_spec() {
  replay(Fault::None, None);
}

#[test]
#[ignore = "requires Quint or the cached trace in the remote replay suite"]
fn artery_control_stages_rejects_each_mutant() {
  replay(Fault::LeakControl, Some(("intercept", "state.forwarded")));
  replay(Fault::ForgetSender, Some(("duplicate", "state.delivered")));
  replay(Fault::SkipTick, Some(("tick", "state.resent")));
}
