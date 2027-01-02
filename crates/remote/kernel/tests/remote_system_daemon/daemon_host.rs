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

//! A remote daemon on a real actor system, with children that end when the test lets them.

use std::{
  collections::{BTreeMap, BTreeSet},
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::ActorRef,
    actor_selection::{ActorSelectionMessage, SelectionPathElement},
    actor_system::WeakActorSystem,
    deploy::Deploy,
    logging::{Debug, Error, LogEvent, LogLevel, Warning},
    setup::ActorSystemSetup,
    supervision::ActorError,
    system_guardian::{TerminationHook, TerminationHookDone},
    Actor, ActorContext, ActorIdentity, Identify, Props,
  },
  dispatch::{DispatcherPrerequisites, Dispatchers, Throughput},
  event::EventClass,
  message::Message,
};
use fraktor_remote_kernel::kernel::{
  remote_daemon::RemoteSystemDaemon,
  serialization::remote_deployment::{ActorFactoryRegistry, DaemonMsgCreate, RemoteDeploymentAllowList},
};

use super::{Ending, HeldDispatcher, OpenCreation, Outcome, Request, Supervisor, TestProvider, Trust, View};
use crate::support::{TestNode, TestSignals};

/// The children of the contract.
const CHILDREN: [usize; 3] = [1, 2, 3];
const LISTED_CLASS: &str = "test.Fixture$Listed";
const LISTED_CANONICAL: &str = "test.Fixture.Listed";
const OTHER_CLASS: &str = "test.Fixture$Other";

/// How a daemon starts: its system, the terminator, the allow list, untrusted mode and the provider.
pub(crate) type StartDaemon =
  fn(&WeakActorSystem, ActorRef, RemoteDeploymentAllowList, bool, TestProvider) -> RemoteSystemDaemon;

/// A child whose own child holds it back when it stops.
struct Deployed {
  dispatcher: String,
}

impl Actor for Deployed {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let held = Props::empty().with_dispatcher(self.dispatcher.as_str());
    drop(context.actor_of(held, "held").expect("a free name"));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[derive(Default)]
struct Seen {
  hook_dones: AtomicUsize,
  probes: AtomicUsize,
  /// The answers to the probes, by their number.
  answers: Mutex<BTreeMap<usize, Option<ActorRef>>>,
  log: Mutex<Vec<String>>,
}

pub(crate) struct DaemonHost {
  pub(crate) node: TestNode,
  pub(crate) provider: TestProvider,
  pub(crate) daemon: RemoteSystemDaemon,
  factories: ActorFactoryRegistry,
  probe: ActorRef,
  held: Vec<HeldDispatcher>,
  /// The last actor in the place of each child.
  children: BTreeMap<usize, ActorRef>,
  seen: Arc<Seen>,
  outcome: Outcome,
  creation: Option<OpenCreation>,
  /// A hook did not return after the creation that it waited for.
  hook_is_stuck: bool,
}

fn factories() -> ActorFactoryRegistry {
  let mut factories = ActorFactoryRegistry::default();
  for (class, canonical) in [(LISTED_CLASS, LISTED_CANONICAL), (OTHER_CLASS, "test.Fixture.Other")] {
    let factory = |args: &[Message]| {
      let child = *args.first()?.downcast_ref::<usize>()?;
      Some(Props::new(move || Deployed { dispatcher: format!("held-{child}") }))
    };
    factories.register_nested(class, canonical, factory).expect("a free name");
  }
  factories
}

impl DaemonHost {
  pub(crate) fn new(trust: Trust) -> Self {
    Self::with_daemon(trust, RemoteSystemDaemon::start)
  }

  /// Starts the daemon that `start` makes, with a provider that works on the real system.
  pub(crate) fn with_daemon(trust: Trust, start: StartDaemon) -> Self {
    let held: Vec<_> = CHILDREN.iter().map(|_| HeldDispatcher::default()).collect();
    let dispatchers = CHILDREN.iter().zip(&held).fold(Dispatchers::with_defaults(), |all, (child, held)| {
      all.with_executor(&format!("held-{child}"), Arc::new(held.clone()), Throughput::new(5))
    });
    let prerequisites = DispatcherPrerequisites::new(Arc::new(TestSignals));
    let mut node =
      TestNode::driven_with("daemon", ActorSystemSetup::empty().with_setup(prerequisites).with_setup(dispatchers));
    let seen = Arc::new(Seen::default());
    let system = &mut node.system;

    let noted = Arc::clone(&seen);
    let terminator = system.function_ref("terminator", move |_, message| {
      assert!(message.is::<TerminationHookDone>(), "the terminator gets {message:?}");
      noted.hook_dones.fetch_add(1, Ordering::SeqCst);
    });
    let noted = Arc::clone(&seen);
    let probe = system.function_ref("probe", move |_, message| {
      let answer = message.downcast_ref::<ActorIdentity>().expect("an identity");
      let number = *answer.correlation_id().downcast_ref::<usize>().expect("the number of a probe");
      noted.answers.lock().expect("answers").insert(number, answer.actor_ref().cloned());
    });
    Self::record_log(&mut node, &seen);

    let system = &node.system;
    let provider = TestProvider::new(system.downgrade());
    let allow_list = match trust {
      | Trust::Listed => RemoteDeploymentAllowList::enabled([LISTED_CANONICAL]),
      | Trust::Open | Trust::Untrusted => RemoteDeploymentAllowList::disabled(),
    };
    let is_untrusted = trust == Trust::Untrusted;
    let daemon = start(&system.downgrade(), terminator, allow_list, is_untrusted, provider.clone());
    let (factories, children, outcome) = (factories(), BTreeMap::new(), Outcome::Quiet);
    Self {
      node,
      provider,
      daemon,
      factories,
      probe,
      held,
      children,
      seen,
      outcome,
      creation: None,
      hook_is_stuck: false,
    }
  }

  fn record_log(node: &mut TestNode, seen: &Arc<Seen>) {
    let noted = Arc::clone(seen);
    let log = node.system.function_ref("log", move |_, message| {
      let line = |level: &str, event: &dyn LogEvent| {
        let text = event.message().map(ToString::to_string).unwrap_or_default();
        (event.log_source() == "RemoteSystemDaemon").then(|| format!("{level}: {text}"))
      };
      let line = message
        .downcast_ref::<Debug>()
        .and_then(|event| line("debug", event))
        .or_else(|| message.downcast_ref::<Warning>().and_then(|event| line("warning", event)))
        .or_else(|| message.downcast_ref::<Error>().and_then(|event| line("error", event)));
      noted.log.lock().expect("log").extend(line);
    });
    let stream = node.system.event_stream();
    stream.set_log_level(LogLevel::Debug);
    for class in [EventClass::of::<Debug>(), EventClass::of::<Warning>(), EventClass::of::<Error>()] {
      assert!(stream.subscribe(Some(log.clone()), class));
    }
  }

  pub(crate) const fn supervisor_of(child: usize) -> Supervisor {
    if child == 3 {
      Supervisor::East
    } else {
      Supervisor::West
    }
  }

  fn node_of(supervisor: Supervisor) -> &'static str {
    match supervisor {
      | Supervisor::West => "peer@west:2552",
      | Supervisor::East => "peer@east:2552",
    }
  }

  pub(crate) fn supervisor(supervisor: Supervisor) -> ActorRef {
    let path = format!("pekko://{}/user/parent#7", Self::node_of(supervisor));
    ActorRef::for_remote_path(ActorPath::from_string(&path).expect("a path"))
  }

  /// The elements of the path of `child` below `/remote`, as `RemoteActorRefProvider.scala:478` makes them.
  pub(crate) fn elements(child: usize) -> Vec<String> {
    let name = format!("pekko/{}/user/parent/c{child}", Self::node_of(Self::supervisor_of(child)));
    name.split('/').map(str::to_owned).collect()
  }

  pub(crate) fn message(&self, child: usize, request: Request) -> DaemonMsgCreate {
    self.message_of(child, request, Self::supervisor(Self::supervisor_of(child)))
  }

  pub(crate) fn message_of(&self, child: usize, request: Request, supervisor: ActorRef) -> DaemonMsgCreate {
    let class = if request == Request::OtherClass { OTHER_CLASS } else { LISTED_CLASS };
    let props = self.factories.props(class, vec![Message::new(child)]).expect("a registered class");
    let place = if request == Request::Misplaced { "user" } else { "remote" };
    let path = format!("pekko://daemon@here:2552/{place}/{}#41", Self::elements(child).join("/"));
    DaemonMsgCreate::new(props, Deploy::default(), path, supervisor)
  }

  pub(crate) fn tell<M: Send + Sync + 'static>(&self, message: M) {
    self.daemon.actor_ref().tell(message, self.probe.clone());
  }

  pub(crate) fn settle(&mut self) {
    self.node.advance(Duration::ZERO);
  }

  /// Sends the deployment, and tells what came of it by the actor or by the log.
  pub(crate) fn deploy(&mut self, child: usize, request: Request) {
    let before = self.provider.created().len();
    let logged = self.log().len();
    self.tell(self.message(child, request));
    self.note_deployment(child, before, logged);
  }

  fn note_deployment(&mut self, child: usize, before: usize, logged: usize) {
    self.settle();
    let created = self.provider.created().split_off(before);
    if let Some((_, actor)) = created.first() {
      self.children.insert(child, actor.clone());
    }
    let refused: Vec<Outcome> = self.log()[logged..].iter().filter_map(|line| Self::refusal(line)).collect();
    self.outcome = match (created.len(), refused.as_slice()) {
      | (1, []) => Outcome::Created,
      | (0, [refusal]) => *refusal,
      | other => panic!("a deployment came to {other:?}"),
    };
  }

  /// An actor of this system that has ended.
  pub(crate) fn ended_actor(&mut self) -> ActorRef {
    let actor = self.node.system.actor_of(Props::empty());
    self.node.system.stop(&actor);
    self.settle();
    assert!(self.node.system.is_actor_terminated(&actor), "{actor} has ended");
    actor
  }

  /// Sends a deployment whose creation stays open until [`Self::end_creation`].
  pub(crate) fn start_creation(&mut self, child: usize) {
    let message = self.message(child, Request::ListedClass);
    let ended = self.ended_actor();
    self.creation = Some(OpenCreation::start(child, message, ended, self.daemon.actor_ref(), &self.provider));
    self.outcome = Outcome::Quiet;
  }

  pub(crate) fn end_creation(&mut self, ending: Ending) {
    let creation = self.creation.take().expect("an open creation");
    let (before, logged, child) = (self.provider.created().len(), self.log().len(), creation.child);
    let (has_returned, hook_waits) = creation.finish(ending);
    self.hook_is_stuck = hook_waits;
    if has_returned {
      self.note_deployment(child, before, logged);
    } else {
      self.outcome = Outcome::Unwound;
    }
  }

  fn refusal(line: &str) -> Option<Outcome> {
    if line.starts_with("debug: does not accept deployments (untrusted) for [") {
      Some(Outcome::RefusedUntrusted)
    } else if line.contains(&format!("but class [class {OTHER_CLASS}] is not white-listed! Target path: [")) {
      Some(Outcome::RefusedClass)
    } else if line.starts_with("debug: remote path does not match path from message [") {
      Some(Outcome::RefusedPath)
    } else if line.starts_with("error: Skipping [") && line.ends_with(" while terminating") {
      Some(Outcome::RefusedTerminating)
    } else if line.starts_with("error: exception while processing remote command [") {
      Some(Outcome::Failed)
    } else {
      None
    }
  }

  /// Lets the actors below the children in this place go on.
  pub(crate) fn run_held(&mut self, child: usize) {
    self.settle();
    while self.held[child - 1].run() {
      self.settle();
    }
  }

  /// Ends `child`. One that nobody has told to stop ends by itself.
  pub(crate) fn end_child(&mut self, child: usize) {
    if let Some(actor) = self.children.get(&child).cloned() {
      self.node.system.stop(&actor);
      self.run_held(child);
      assert!(self.node.system.is_actor_terminated(&actor), "{actor} has ended");
    }
    self.outcome = Outcome::Quiet;
  }

  /// The notice that the death watch on another node sends.
  pub(crate) fn end_supervisor(&mut self, supervisor: Supervisor) {
    let supervisor = Self::supervisor(supervisor);
    self.provider.end_supervisor(&supervisor);
    self.daemon.actor_ref().send_death_watch_notification(&supervisor, true, false);
    self.settle();
    self.outcome = Outcome::Quiet;
  }

  pub(crate) fn end_address(&mut self, supervisor: Supervisor) {
    let node = Self::supervisor(supervisor);
    let address: Address = node.path().root().address().clone();
    self.daemon.address_terminated(&address);
    self.settle();
    self.outcome = Outcome::Quiet;
  }

  pub(crate) fn hook(&mut self) {
    if let Some(creation) = &mut self.creation {
      creation.hook(self.daemon.actor_ref());
    } else {
      self.tell(TerminationHook);
    }
    self.settle();
    self.outcome = Outcome::Quiet;
  }

  pub(crate) fn select_child(&mut self, child: usize) {
    self.outcome = if self.is_found(child) { Outcome::Reached } else { Outcome::Missed };
  }

  /// Asks for the identity behind `elements` below `/remote`. `None` is no answer, and `Some(None)` is
  /// the answer that nobody is there.
  pub(crate) fn identify(&mut self, elements: Vec<SelectionPathElement>) -> Option<Option<ActorRef>> {
    let number = self.seen.probes.fetch_add(1, Ordering::SeqCst);
    self.tell(ActorSelectionMessage::new(Message::new(Identify::new(number)), elements, false));
    self.settle();
    self.seen.answers.lock().expect("answers").get(&number).cloned()
  }

  pub(crate) fn names(elements: Vec<String>) -> Vec<SelectionPathElement> {
    elements.into_iter().map(SelectionPathElement::ChildName).collect()
  }

  fn is_found(&mut self, child: usize) -> bool {
    self.identify(Self::names(Self::elements(child))) != Some(None)
  }

  pub(crate) fn child(&self, child: usize) -> ActorRef {
    self.children[&child].clone()
  }

  /// The last actor that answered a probe.
  pub(crate) fn last_answer(&self) -> Option<ActorRef> {
    self.seen.answers.lock().expect("answers").last_key_value().and_then(|(_, answer)| answer.clone())
  }

  pub(crate) fn hook_dones(&self) -> usize {
    self.seen.hook_dones.load(Ordering::SeqCst)
  }

  pub(crate) fn log(&self) -> Vec<String> {
    self.seen.log.lock().expect("log").clone()
  }

  /// Looks at every child through the daemon, and at the actors themselves.
  pub(crate) fn view(&mut self) -> View {
    let (mut running, mut stopping, mut orphaned) = (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
    for child in CHILDREN {
      let actor = self.children.get(&child).cloned();
      let lives = actor.as_ref().is_some_and(|actor| !self.node.system.is_actor_terminated(actor));
      match self.identify(Self::names(Self::elements(child))) {
        | Some(Some(found)) => {
          assert_eq!(Some(found), actor, "the daemon finds the actor that it has created");
          running.insert(child);
        },
        // A stopping actor keeps the question, as it takes no user message any more.
        | None => {
          assert!(lives, "nobody answers for a child that has ended");
          stopping.insert(child);
        },
        | Some(None) if lives => {
          orphaned.insert(child);
        },
        | Some(None) => {},
      }
    }
    let watched = [Supervisor::West, Supervisor::East];
    let is_watched = |it: &Supervisor| self.provider.watched().contains(&Self::supervisor(*it));
    let watched = watched.into_iter().filter(is_watched).collect();
    View {
      running,
      stopping,
      orphaned,
      creating: self.creation.iter().map(|creation| creation.child).collect(),
      hook_waits: self.hook_is_stuck || self.creation.as_ref().is_some_and(OpenCreation::hook_waits),
      watched,
      hook_dones: self.hook_dones(),
      outcome: self.outcome,
    }
  }

  /// Lets every child end, and then the system.
  pub(crate) fn finish(&mut self) {
    if self.creation.is_some() {
      self.end_creation(Ending::Refused);
    }
    drop(self.node.system.terminate());
    self.settle();
    for child in CHILDREN {
      self.run_held(child);
    }
    assert!(self.node.system.is_terminated(), "the system ends");
  }
}
