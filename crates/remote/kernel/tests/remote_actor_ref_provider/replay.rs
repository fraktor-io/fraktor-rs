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

//! Replays the contract of the provider on systems that run it.

use std::{cell::RefCell, collections::BTreeSet, path::Path, rc::Rc};

use fraktor_actor_domain::actor::Address as ActorAddress;
use fraktor_actor_kernel::kernel::{
  actor::{actor_path::ActorPath, actor_ref::ActorRef},
  dispatch::SystemMessage,
  message::Message,
  serialization::SerializationExtension,
};
use fraktor_remote_kernel::kernel::{
  control::ProtoWriter, remote_provider::RemoteSettings, serialization::MiscMessageSerializer,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as ReplayResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};

use super::{ProviderHost, HOST, PORT};

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Address {
  SelfLocal,
  SelfRemote,
  Peer,
  PeerWithWrongProtocol,
  OtherLocal,
}

impl Address {
  fn actual(self) -> ActorAddress {
    match self {
      | Self::SelfLocal => ActorAddress::new("fraktor", "own"),
      | Self::SelfRemote => ActorAddress::with_host_port("fraktor", "own", HOST, PORT),
      | Self::Peer => ActorAddress::with_host_port("fraktor", "peer", HOST, PORT + 1),
      | Self::PeerWithWrongProtocol => ActorAddress::with_host_port("fraktor.tcp", "peer", HOST, PORT + 1),
      | Self::OtherLocal => ActorAddress::new("fraktor", "other"),
    }
  }

  fn text(self) -> &'static str {
    match self {
      | Self::SelfLocal => "fraktor://own",
      | Self::SelfRemote => "fraktor://own@127.0.0.1:25520",
      | Self::Peer => "fraktor://peer@127.0.0.1:25521",
      | Self::PeerWithWrongProtocol => "fraktor.tcp://peer@127.0.0.1:25521",
      | Self::OtherLocal => "fraktor://other",
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Below {
  Running,
  Nobody,
  Temporary,
}

#[derive(Clone, Copy, Debug, Deserialize)]
struct Place {
  address: Address,
  below: Below,
}

impl Place {
  fn text(self) -> String {
    let below = match self.below {
      | Below::Running => "/user/echo",
      | Below::Nobody => "/user/nobody",
      | Below::Temporary => "/temp/gone",
    };
    format!("{}{below}", self.address.text())
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Text {
  IgnorePath,
  NoPath,
  PathAt(Place),
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Reference {
  Ignore,
  Local,
  RootGuardian,
  Remote,
  EmptyLocal,
  DeadLetters,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum External {
  OwnLocalAddress,
  TransportAddress,
  Unreachable,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Answer {
  #[serde(rename = "NoAnswer")]
  Nothing,
  Resolved(Reference),
  Anchored(Reference),
  Addressed(External),
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Watcher {
  OrdinaryActor,
  RemoteWatcher,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Payload {
  #[serde(rename = "OrdinaryPayload")]
  Ordinary,
  #[serde(rename = "WatchPayload")]
  Watch,
  #[serde(rename = "UnwatchPayload")]
  Unwatch,
  #[serde(rename = "TerminatePayload")]
  Terminate,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Delivery {
  NothingSent,
  OnWire,
  ToRemoteWatcher,
  DroppedWithWarning,
  DroppedSilently,
  ToDeadLettersWithError,
  ToDeadLetters,
  WatcherIsTold,
  SuppressedDeadLetter,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Life {
  NotStarted,
  Up,
  StartFailed,
  Stopping,
  Ended,
}

/// What can be seen of the model. What the cache keeps shows in `asked` of a later call.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct View {
  system: Life,
  watches: bool,
  listens: bool,
  answer: Answer,
  asked: bool,
  logged: bool,
  delivery: Delivery,
  shut_down: bool,
  flushed: bool,
}

impl View {
  const INITIAL: Self = Self {
    system: Life::NotStarted,
    watches: false,
    listens: false,
    answer: Answer::Nothing,
    asked: false,
    logged: false,
    delivery: Delivery::NothingSent,
    shut_down: false,
    flushed: false,
  };

  /// A system that just started.
  const fn up(watches: bool) -> Self {
    Self { system: Life::Up, watches, listens: true, ..Self::INITIAL }
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Divergence {
  action: String,
  expected: View,
  actual: View,
}

#[derive(Debug, Default)]
struct Log {
  action: String,
  actions: BTreeSet<String>,
  divergence: Option<Divergence>,
}

#[derive(Debug, Deserialize)]
struct Comparison {
  state: View,
  #[serde(skip)]
  log: Option<Rc<RefCell<Log>>>,
}

impl PartialEq for Comparison {
  fn eq(&self, other: &Self) -> bool {
    let (actual, model) = if self.log.is_some() { (self, other) } else { (other, self) };
    if actual.state == model.state {
      return true;
    }
    let mut log = actual.log.as_ref().expect("one side is the code under test").borrow_mut();
    let divergence = Divergence { action: log.action.clone(), expected: model.state, actual: actual.state };
    log.divergence.get_or_insert(divergence);
    false
  }
}

/// How the walk gets the references that the contract resolves from a text.
#[derive(Clone, Copy, Debug)]
enum Source {
  /// A caller asks the provider.
  Provider,
  /// A message carries the text, and the serializer reads the reference (`MiscMessageSerializer.scala:458-462`).
  Message,
}

impl Source {
  fn resolve(self, host: &ProviderHost, text: &str) -> ActorRef {
    match self {
      | Self::Provider => host.provider().resolve_actor_ref_str(text),
      | Self::Message => {
        // `ContainerFormats.ActorRef`, whose only field is the path.
        let mut bytes = ProtoWriter::new();
        bytes.bytes::<1>(text.as_bytes());
        let serialization = host.system.extension(&SerializationExtension).expect("the serialization extension");
        let message = serialization.deserialize(&bytes.finish(), MiscMessageSerializer::DEFAULT_ID, "G");
        message.expect("a reference").downcast_ref::<ActorRef>().expect("a reference").clone()
      },
    }
  }
}

struct Walk {
  source: Source,
  driven: bool,
  host: Option<ProviderHost>,
  view: View,
  log: Rc<RefCell<Log>>,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> T {
  let picked = step.nondet_pick(name).unwrap_or_else(|| panic!("the step picks `{name}`"));
  T::deserialize(picked.clone()).unwrap_or_else(|error| panic!("`{name}` is no known value: {error}"))
}

impl Walk {
  fn host(&mut self) -> &mut ProviderHost {
    self.host.as_mut().expect("the system runs")
  }

  fn start(&mut self, watches: bool, binds: bool) {
    self.view = View::INITIAL;
    let settings: RemoteSettings = ProviderHost::settings(watches);
    match ProviderHost::start(self.driven, settings, binds) {
      | Ok(host) => {
        drop(host.take_lines());
        self.view.system = Life::Up;
        self.view.watches = host.remote_watcher().is_some();
        self.view.listens = host.transport().listens();
        self.host = Some(host);
      },
      | Err(error) => {
        assert!(error.to_string().ends_with("the port is in use"), "{error}");
        self.view.system = Life::StartFailed;
      },
    }
  }

  /// Runs one call of a caller, and notes what it asked the transport and logged.
  fn call(&mut self, call: impl FnOnce(&ProviderHost) -> Answer) {
    let host = self.host.as_ref().expect("the system runs");
    drop(host.take_lines());
    let asked = host.transport().asked();
    let answer = call(host);
    self.view.answer = answer;
    self.view.asked = host.transport().asked() > asked;
    self.view.logged = host.take_lines().iter().any(|line| line.starts_with("error: No root guardian at "));
    self.view.delivery = Delivery::NothingSent;
  }

  /// Sends something to the actor of the other system, and finds out where it went.
  fn send(&mut self, fails: bool, send: impl FnOnce(&mut ProviderHost, &ActorRef)) {
    let host = self.host.as_mut().expect("the system runs");
    let place = Place { address: Address::Peer, below: Below::Running };
    let remote = self.source.resolve(host, &place.text());
    drop((host.take_lines(), host.transport().take_sent()));
    host.transport().fail_sends(fails);
    send(&mut *host, &remote);
    host.transport().fail_sends(false);
    host.settle(if self.view.watches { "remote-watcher" } else { "remoting-terminator" });
    let (mut lines, sent) = (host.take_lines(), host.transport().take_sent());
    // The listener of the dead letters logs each of them as well.
    lines.retain(|line| !line.starts_with("info: Message ["));
    let delivery = match (sent.len(), lines.iter().map(String::as_str).collect::<Vec<_>>().as_slice()) {
      | (1, []) => Delivery::OnWire,
      | (0, []) => Delivery::DroppedSilently,
      | (0, ["watcher: WatchRemote" | "watcher: UnwatchRemote"]) => Delivery::ToRemoteWatcher,
      | (0, [line]) if line.starts_with("warning: Dropped remote Watch: disabled for [") => {
        Delivery::DroppedWithWarning
      },
      | (
        0,
        ["error: swallowing exception during message send (the wire is cut)", "dead letter: ping to /deadLetters"],
      ) => Delivery::ToDeadLettersWithError,
      | (0, ["dead letter: ping to /user/echo"]) => Delivery::ToDeadLetters,
      | (0, ["/user/echo is gone, confirmed: false, address: false"]) => Delivery::WatcherIsTold,
      | (0, ["dead letter: suppressed Terminate() to /deadLetters"]) => Delivery::SuppressedDeadLetter,
      | (0, [line]) if line.starts_with("dead letter: Watch(") => Delivery::ToDeadLetters,
      | other => panic!("a message goes to one place: {other:?}"),
    };
    self.view = View { answer: Answer::Nothing, asked: false, logged: false, delivery, ..self.view };
  }

  /// Has `watcher` watch the remote actor or stop to do so. An actor sends neither when it has done it already,
  /// so it does the opposite first.
  fn watch(&mut self, watcher: Watcher, watches: bool) {
    let host = self.host();
    let watcher = match watcher {
      | Watcher::OrdinaryActor => host.echo.clone(),
      | Watcher::RemoteWatcher => host.remote_watcher().expect("the walk has a remote watcher"),
    };
    for watches in [!watches, watches] {
      self.send(false, |host, remote| {
        let system = host.system.downgrade();
        if watches {
          system.watch(&watcher, remote);
        } else {
          system.unwatch(&watcher, remote);
        }
      });
    }
  }

  /// Has the transport drop an envelope that it took, while `/user/echo` watches the remote actor.
  fn drop_envelope(&mut self, payload: Payload) {
    self.send(false, |host, remote| host.system.watch(&host.echo, remote));
    self.send(false, |host, remote| {
      let (watchee, watcher) = (remote.clone(), host.echo.clone());
      host.drop_envelope(match payload {
        | Payload::Ordinary => Message::new("ping".to_owned()),
        | Payload::Watch => Message::with_display(SystemMessage::Watch { watchee, watcher }),
        | Payload::Unwatch => Message::with_display(SystemMessage::Unwatch { watchee, watcher }),
        | Payload::Terminate => Message::with_display(SystemMessage::Terminate),
      });
    });
  }

  fn resolve_text(&mut self, text: Text) {
    let source = self.source;
    self.call(|host| {
      let text = match text {
        | Text::IgnorePath => ActorRef::ignore().path().to_string(),
        | Text::NoPath => "no path".to_owned(),
        | Text::PathAt(place) => place.text(),
      };
      Answer::Resolved(kind(host, &source.resolve(host, &text)))
    });
  }

  fn terminate(&mut self) {
    self.host().terminate();
    let ended = self.host().system.is_terminated();
    let transport = self.host().transport();
    self.view = View {
      system: if ended { Life::Ended } else { Life::Stopping },
      answer: Answer::Nothing,
      asked: false,
      logged: false,
      delivery: Delivery::NothingSent,
      shut_down: transport.shutdowns() > 0,
      flushed: transport.is_flushed(),
      ..self.view
    };
  }

  fn end_transport(&mut self, fails: bool) {
    self.host().end_transport(!fails);
    self.view.flushed = self.host().transport().is_flushed();
    self.view.system = Life::Ended;
  }

  fn restart(&mut self) {
    if self.view.system == Life::Up {
      self.terminate();
    }
    if self.view.system == Life::Stopping {
      self.end_transport(false);
    }
    self.host = None;
    self.view = View::INITIAL;
  }
}

/// Tells what kind of a reference a caller got.
fn kind(host: &ProviderHost, reference: &ActorRef) -> Reference {
  if *reference == ActorRef::ignore() {
    Reference::Ignore
  } else if *reference == host.system.dead_letters() {
    Reference::DeadLetters
  } else if reference.is_empty_local() {
    Reference::EmptyLocal
  } else if !reference.is_local() {
    Reference::Remote
  } else if reference.path() == *host.provider().root_path() {
    Reference::RootGuardian
  } else {
    assert_eq!(*reference, host.echo);
    Reference::Local
  }
}

impl ReplayDriver for Walk {
  type State = Comparison;

  /// A mutant changes what the walk expects. The code gets the same input as for the rule it breaks.
  fn step(&mut self, step: &dyn StepView) -> ReplayResult<()> {
    // Quint names the start of a walk after its `step` when the walk before it came to an end early.
    let action = match step.action_taken() {
      | "step" => "init".to_owned(),
      | other if other.ends_with("Step") => "init".to_owned(),
      | other => other.to_owned(),
    };
    self.log.borrow_mut().action.clone_from(&action);
    let own = |below| Text::PathAt(Place { address: Address::SelfRemote, below });
    match action.as_str() {
      | "init" => self.restart(),
      | "start" => self.start(pick(step, "watches"), true),
      | "failToBind" | "mutantTransportBindFailureStartsSystem" => self.start(false, false),
      | "resolveText" => self.resolve_text(pick(step, "text")),
      | "mutantCachesEmptyLocal" => self.resolve_text(own(Below::Nobody)),
      | "mutantResolvesOwnRemoteAsRemote" => self.resolve_text(own(Below::Running)),
      | "resolvePath" => {
        let place = Place { address: pick(step, "address"), below: pick(step, "below") };
        let path = ActorPath::from_string(&place.text()).expect("a path");
        self.call(|host| Answer::Resolved(kind(host, &host.system.resolve_actor_ref(&path))));
      },
      | "selectAt" | "mutantAcceptsWrongProtocol" => {
        let address = if action == "selectAt" { pick(step, "address") } else { Address::PeerWithWrongProtocol };
        let text = Place { address, below: Below::Running }.text();
        self.call(|host| Answer::Anchored(kind(host, host.system.actor_selection_from_string(&text).anchor())));
      },
      | "askExternalAddress" => {
        let address = pick::<Address>(step, "address").actual();
        self.call(|host| {
          Answer::Addressed(match host.provider().external_address_for(&address) {
            | None => External::Unreachable,
            | Some(found) if found == Address::SelfLocal.actual() => External::OwnLocalAddress,
            | Some(found) => {
              assert_eq!(found, ProviderHost::own_address());
              External::TransportAddress
            },
          })
        });
      },
      | "tellRemote" | "mutantDropsRemoteTellSilently" => {
        self.send(false, |host, remote| remote.tell("ping".to_owned(), host.echo.clone()));
      },
      | "tellRemoteWhileTransportFails" => {
        self.send(true, |host, remote| remote.tell("ping".to_owned(), host.echo.clone()));
      },
      | "watchRemote" => self.watch(pick(step, "watcher"), true),
      | "mutantInterceptsWatcherOwnWatch" => self.watch(Watcher::RemoteWatcher, true),
      | "unwatchRemote" => self.watch(pick(step, "watcher"), false),
      | "transportDropsEnvelope" => self.drop_envelope(pick(step, "payload")),
      | "mutantPublishesDroppedWatch" => self.drop_envelope(Payload::Watch),
      | "terminate" | "mutantShutdownSkipsTransport" => self.terminate(),
      | "transportEnds" => self.end_transport(pick(step, "fails")),
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.log.borrow_mut().actions.insert(action);
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Comparison> {
    Ok(Comparison { state: self.view, log: Some(Rc::clone(&self.log)) })
  }
}

impl State<Walk> for Comparison {
  fn from_driver(driver: &Walk) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl Driver for Walk {
  type State = Comparison;

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

fn replay(source: Source, driven: bool, init: &str, step: &str, entry: &str) -> (ReplayResult<()>, Rc<RefCell<Log>>) {
  let log = Rc::new(RefCell::new(Log::default()));
  let walk = Walk { source, driven, host: None, view: View::INITIAL, log: Rc::clone(&log) };
  let outcome = match ReplayMode::from_env().expect("a valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry = format!("remote_actor_ref_provider_contract/{entry}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry, walk)
    },
    | ReplayMode::Live => run_test(
      walk,
      Config {
        test_name: format!("remote_actor_ref_provider {entry}"),
        gen_config: RunConfig {
          spec: "specs/interface/remote_actor_ref_provider_contract.qnt".into(),
          main: None,
          init: Some(init.to_owned()),
          step: Some(step.to_owned()),
          max_samples: Some(40),
          max_steps: Some(12),
          seed: "0x453".to_owned(),
        },
      },
    ),
  };
  (outcome, log)
}

fn assert_follows(source: Source, driven: bool) {
  let (outcome, log) = replay(source, driven, "init", "step", "init");
  let log = log.borrow();
  assert_eq!(log.divergence, None, "the code parts from the walk");
  outcome.expect("the replay runs to its end");
  let actions = [
    "init",
    "start",
    "failToBind",
    "resolveText",
    "resolvePath",
    "selectAt",
    "askExternalAddress",
    "tellRemote",
    "tellRemoteWhileTransportFails",
    "watchRemote",
    "unwatchRemote",
    "transportDropsEnvelope",
    "terminate",
    "transportEnds",
  ];
  assert_eq!(log.actions, actions.map(str::to_owned).into());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_actor_ref_provider_matches_quint_spec() {
  assert_follows(Source::Provider, true);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_actor_ref_provider_matches_quint_spec_on_threads() {
  assert_follows(Source::Provider, false);
}

/// Replays the walk with `mutant`, and returns where the code parts from it.
fn divergence_of(source: Source, mutant: &str) -> Divergence {
  let step = format!("{mutant}Step");
  let (outcome, log) = replay(source, true, "init", &step, &step);
  let divergence = log.borrow().divergence.clone();
  divergence.unwrap_or_else(|| panic!("the code follows {mutant}: {outcome:?}"))
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_actor_ref_provider_rejects_each_mutant() {
  assert_rejects_each_mutant(Source::Provider);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn deserialized_references_match_quint_spec() {
  assert_follows(Source::Message, true);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn deserialized_references_reject_each_mutant() {
  assert_rejects_each_mutant(Source::Message);
}

fn assert_rejects_each_mutant(source: Source) {
  let resolved = |watches, reference| View { answer: Answer::Resolved(reference), asked: true, ..View::up(watches) };
  let ended = |watches| View { shut_down: true, ..View::up(watches) };

  let found = divergence_of(source, "mutantCachesEmptyLocal");
  let actual = resolved(found.actual.watches, Reference::EmptyLocal);
  let action = "mutantCachesEmptyLocal".to_owned();
  assert_eq!(found, Divergence { action, expected: View { asked: false, ..actual }, actual }, "nothing is kept");

  let found = divergence_of(source, "mutantAcceptsWrongProtocol");
  let up = View { asked: true, ..View::up(found.actual.watches) };
  let expected = View { answer: Answer::Anchored(Reference::Remote), ..up };
  let actual = View { answer: Answer::Anchored(Reference::EmptyLocal), logged: true, ..up };
  let action = "mutantAcceptsWrongProtocol".to_owned();
  assert_eq!(found, Divergence { action, expected, actual }, "the protocol is refused and logged");

  let found = divergence_of(source, "mutantResolvesOwnRemoteAsRemote");
  let watches = found.actual.watches;
  let (expected, actual) = (resolved(watches, Reference::Remote), resolved(watches, Reference::Local));
  let action = "mutantResolvesOwnRemoteAsRemote".to_owned();
  assert_eq!(found, Divergence { action, expected, actual }, "the own address leads to the actor");

  let found = divergence_of(source, "mutantInterceptsWatcherOwnWatch");
  let expected = View { delivery: Delivery::ToRemoteWatcher, ..View::up(true) };
  let actual = View { delivery: Delivery::OnWire, ..View::up(true) };
  let action = "mutantInterceptsWatcherOwnWatch".to_owned();
  assert_eq!(found, Divergence { action, expected, actual }, "the remote watcher watches over the wire");

  let found = divergence_of(source, "mutantDropsRemoteTellSilently");
  let up = View::up(found.actual.watches);
  let expected = View { delivery: Delivery::DroppedSilently, ..up };
  let action = "mutantDropsRemoteTellSilently".to_owned();
  let actual = View { delivery: Delivery::OnWire, ..up };
  assert_eq!(found, Divergence { action, expected, actual }, "a message is sent");

  let found = divergence_of(source, "mutantShutdownSkipsTransport");
  let watches = found.actual.watches;
  let expected = View { system: Life::Ended, ..ended(watches) };
  let actual = View { system: Life::Stopping, ..ended(watches) };
  let action = "mutantShutdownSkipsTransport".to_owned();
  assert_eq!(found, Divergence { action, expected, actual }, "the system waits for the transport");

  let found = divergence_of(source, "mutantTransportBindFailureStartsSystem");
  let expected = View { system: Life::Up, ..View::INITIAL };
  let actual = View { system: Life::StartFailed, ..View::INITIAL };
  let action = "mutantTransportBindFailureStartsSystem".to_owned();
  assert_eq!(found, Divergence { action, expected, actual }, "no system without its transport");

  let found = divergence_of(source, "mutantPublishesDroppedWatch");
  let up = View::up(found.actual.watches);
  let expected = View { delivery: Delivery::ToDeadLetters, ..up };
  let actual = View { delivery: Delivery::WatcherIsTold, ..up };
  let action = "mutantPublishesDroppedWatch".to_owned();
  assert_eq!(found, Divergence { action, expected, actual }, "the watcher learns that the watch was dropped");
}
