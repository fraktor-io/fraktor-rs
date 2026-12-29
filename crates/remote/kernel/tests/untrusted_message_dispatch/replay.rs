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

//! Replay of `specs/interface/untrusted_message_dispatch_contract.qnt` on the dispatcher of a running
//! system. Every message gets a system of its own, because the settings are read when it starts.

use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::receive_timeout::ReceiveTimeout, dispatch::SystemMessage as KernelSystemMessage, message::Message as Payload,
};
use quint_connect::runner::{run_test, Config, RunConfig};
use serde::Deserialize;
use serde_json::{json, Value};

use super::{envelope, selection, DispatchHost, Settings, CHILD, INNER, RECEPTIONIST};
use crate::support::{drive, is_cache_mode, replay_cached, Picks, Replayed};

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Recipient {
  RemoteDaemon,
  RootGuardian,
  ReceptionistRef,
  RemoteActor,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum SelectedPath {
  ReceptionistPath,
  ChildPath,
}

#[derive(Clone, Copy, Debug, Deserialize)]
struct SelectionMessage {
  path: SelectedPath,
  harmful: bool,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Message {
  Ordinary,
  Harmful,
  #[serde(rename = "SystemMessage")]
  System,
  Selection(SelectionMessage),
}

impl Message {
  fn payload(self) -> Payload {
    match self {
      | Self::Ordinary => Payload::new("hello"),
      | Self::Harmful => Payload::new(ReceiveTimeout::new(Duration::ZERO)),
      | Self::System => Payload::new(KernelSystemMessage::Terminate),
      | Self::Selection(SelectionMessage { path, harmful }) => {
        let path = match path {
          | SelectedPath::ReceptionistPath => RECEPTIONIST,
          | SelectedPath::ChildPath => CHILD,
        };
        selection(path, if harmful { Self::Harmful.payload() } else { Self::Ordinary.payload() })
      },
    }
  }
}

fn unit(variant: &str) -> Value {
  json!({ "tag": variant, "value": null })
}

fn with(variant: &str, value: &str) -> Value {
  json!({ "tag": variant, "value": unit(value) })
}

/// The delivery of the model for what got the message. A stopping actor stops the ones below it first.
fn delivery(delivered: &[String]) -> Value {
  let local = |path: &str| match path {
    | RECEPTIONIST => "Receptionist",
    | CHILD => "Child",
    | INNER => "InnerReceptionist",
    | other => panic!("the model has no actor {other}"),
  };
  let Some(last) = delivered.last() else { return unit("NotDelivered") };
  if let Some(path) = last.strip_prefix("stopped ") {
    assert!(delivered.iter().all(|line| line.starts_with("stopped ")), "{delivered:?}");
    return with("SystemMessageSent", local(path));
  }
  assert_eq!(delivered.len(), 1, "one message arrives once: {delivered:?}");
  if let Some(path) = last.strip_prefix("told ") {
    with("Told", local(path))
  } else if last.starts_with("sent ") {
    unit("ToRemoteActor")
  } else if last.starts_with("warning: Unknown message [") || last.contains(" to /remote/") {
    unit("ToDaemon")
  } else if last.starts_with("dead letter: ") {
    unit("NobodySelected")
  } else {
    panic!("the model has no such delivery: {last}")
  }
}

/// The entry of the model for a logged line.
fn entry(line: &str) -> Value {
  let texts = [
    ("debug []: received daemon message [", "DaemonMessageReceived"),
    ("debug []: received message [", "MessageReceived"),
    ("debug []: received remote-destined message [", "RemoteMessageReceived"),
    ("debug [SECURITY]: dropping daemon message [", "DaemonMessageDropped"),
    ("debug [SECURITY]: operating in UntrustedMode, dropping inbound actor selection to [", "SelectionDropped"),
    (
      "debug [SECURITY]: operating in UntrustedMode, dropping inbound PossiblyHarmful message of type [",
      "HarmfulMessageDropped",
    ),
    ("error []: dropping message [", "UnknownRecipient"),
  ];
  let known = texts.into_iter().find(|(text, _)| line.starts_with(text));
  unit(known.unwrap_or_else(|| panic!("the model has no such entry: {line}")).1)
}

struct Walk {
  delivery: Value,
  log: Vec<Value>,
}

impl Default for Walk {
  fn default() -> Self {
    Self { delivery: unit("NotDelivered"), log: Vec::new() }
  }
}

impl Walk {
  fn dispatch(&mut self, settings: Settings, recipient: Recipient, message: Message) {
    let mut host = DispatchHost::start(settings);
    let recipient = match recipient {
      | Recipient::RemoteDaemon => host.own("/remote"),
      | Recipient::RootGuardian => host.own("/"),
      | Recipient::ReceptionistRef => host.own(RECEPTIONIST),
      | Recipient::RemoteActor => host.resolve("fraktor://peer@127.0.0.1:25521/user/echo"),
    };
    let seen = host.dispatch(envelope(recipient, message.payload()));
    self.delivery = delivery(&seen.delivered);
    self.log = seen.logged.iter().map(|line| entry(line)).collect();
  }
}

/// The settings of the negative controls about untrusted mode.
const UNTRUSTED: Settings = Settings { untrusted: true, log_receive: false, debug_enabled: true };

impl Replayed for Walk {
  /// A mutant changes what the walk expects. The code gets the message that the mutant is about.
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    let selection = |path, harmful| Message::Selection(SelectionMessage { path, harmful });
    let (settings, recipient, message) = match action {
      | "init" => return *self = Self::default(),
      | "dispatch" => {
        let settings = Settings {
          untrusted: picks.get("untrusted"),
          log_receive: picks.get("logReceive"),
          debug_enabled: picks.get("debugEnabled"),
        };
        (settings, picks.get("recipient"), picks.get("message"))
      },
      | "mutantAllowNonRootAnchorSelection" => {
        (UNTRUSTED, Recipient::ReceptionistRef, selection(SelectedPath::ReceptionistPath, false))
      },
      | "mutantAllowChildOfTrustedPath" => {
        (UNTRUSTED, Recipient::RootGuardian, selection(SelectedPath::ChildPath, false))
      },
      | "mutantAllowHarmfulInSelection" => {
        (UNTRUSTED, Recipient::RootGuardian, selection(SelectedPath::ReceptionistPath, true))
      },
      | "mutantLogReceiveIgnoringDebugFlag" => {
        let settings = Settings { untrusted: false, log_receive: true, debug_enabled: false };
        (settings, Recipient::ReceptionistRef, Message::Ordinary)
      },
      | "mutantForwardRemoteWhenUntrusted" => (UNTRUSTED, Recipient::RemoteActor, Message::Ordinary),
      | other => panic!("the driver does not know the action `{other}`"),
    };
    self.dispatch(settings, recipient, message);
  }

  fn observe(&self) -> Value {
    json!({ "state": { "delivery": self.delivery, "log": self.log } })
  }
}

fn config(step: &str) -> Config<RunConfig> {
  Config {
    test_name: format!("untrusted_message_dispatch {step}"),
    gen_config: RunConfig {
      spec: "specs/interface/untrusted_message_dispatch_contract.qnt".into(),
      main: None,
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(20),
      max_steps: Some(20),
      seed: "0x457".to_owned(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn untrusted_message_dispatch_matches_quint_spec() {
  let (driver, log) = drive("step", Walk::default());
  let outcome = if is_cache_mode() {
    replay_cached(driver, "untrusted_message_dispatch_contract/step")
  } else {
    run_test(driver, config("step"))
  };
  assert_eq!(log.assert_followed(outcome), ["init", "dispatch"].map(str::to_owned).into());
}

/// Every walk below breaks one rule. The replay must stop at the message the rule is about, and the test
/// names the delivery and the entries on both sides.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn untrusted_message_dispatch_rejects_each_mutant() {
  let (delivery, entries) = ("state.delivery", "state.log");
  let state = |delivery: Value, log: &[&str]| {
    let log: Vec<Value> = log.iter().map(|entry| unit(entry)).collect();
    json!({ "state": { "delivery": delivery, "log": log } })
  };
  let dropped = |entry: &str| state(unit("NotDelivered"), &[entry]);
  let told = |actor: &str| with("Told", actor);
  let both = [delivery, entries];
  for (action, differing, model, code) in [
    (
      "mutantAllowNonRootAnchorSelection",
      &both[..],
      state(told("InnerReceptionist"), &[]),
      dropped("SelectionDropped"),
    ),
    ("mutantAllowChildOfTrustedPath", &both[..], state(told("Child"), &[]), dropped("SelectionDropped")),
    ("mutantAllowHarmfulInSelection", &both[..], state(told("Receptionist"), &[]), dropped("SelectionDropped")),
    (
      "mutantLogReceiveIgnoringDebugFlag",
      &[entries][..],
      state(told("Receptionist"), &["MessageReceived"]),
      state(told("Receptionist"), &[]),
    ),
    ("mutantForwardRemoteWhenUntrusted", &both[..], state(unit("ToRemoteActor"), &[]), dropped("UnknownRecipient")),
  ] {
    let step = format!("{action}Step");
    let (driver, log) = drive(&step, Walk::default());
    let outcome = if is_cache_mode() {
      replay_cached(driver, &format!("untrusted_message_dispatch_contract/{step}"))
    } else {
      run_test(driver, config(&step))
    };
    log.assert_rejected(outcome, &[action], differing);
    let (at, expected, observed) = log.first_mismatch.take().expect("a mismatch");
    assert_eq!(at, action);
    for field in ["delivery", "log"] {
      assert_eq!(expected["state"][field], model["state"][field], "`{action}` expects this {field}");
    }
    assert_eq!(observed, code, "`{action}`");
  }
}
