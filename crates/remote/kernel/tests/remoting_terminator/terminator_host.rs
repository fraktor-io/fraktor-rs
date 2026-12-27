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

//! An actor system with a `RemotingTerminator` that is a termination hook of its real `/system` guardian.

use std::{
  mem,
  sync::{Arc, Mutex, MutexGuard, PoisonError},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    fsm::{SubscribeTransitionCallBack, Transition},
    logging::{LogEvent, Warning},
    system_guardian::{RegisterTerminationHook, TerminationHook, TerminationHookDone},
    ActorIdentity, Identify, Props,
  },
  dispatch::INTERNAL_DISPATCHER_ID,
  event::EventClass,
  timing::timeout::Timeout,
  Done,
};
use fraktor_remote_kernel::kernel::shutdown::RemotingTerminatorInternals;
use fraktor_remote_kernel_domain::shutdown::RemotingTerminatorPhase;
use serde::Deserialize;

use super::{ShutdownRefused, TestTransport};
use crate::support::{TestNode, TestTime};

/// How long the test waits for a system on threads.
const LIMIT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
pub(crate) enum Phase {
  Uninitialized,
  Idle,
  WaitDaemonShutdown,
  WaitTransportShutdown,
  Finished,
}

impl From<RemotingTerminatorPhase> for Phase {
  fn from(phase: RemotingTerminatorPhase) -> Self {
    match phase {
      | RemotingTerminatorPhase::Uninitialized => Self::Uninitialized,
      | RemotingTerminatorPhase::Idle => Self::Idle,
      | RemotingTerminatorPhase::WaitDaemonShutdown => Self::WaitDaemonShutdown,
      | RemotingTerminatorPhase::WaitTransportShutdown => Self::WaitTransportShutdown,
      | RemotingTerminatorPhase::Finished => Self::Finished,
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
pub(crate) enum SystemLife {
  Up,
  Stopping,
  Ended,
}

/// The fields of the state of the spec that show outside of the actor.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct View {
  pub(crate) phase: Phase,
  pub(crate) system: SystemLife,
  pub(crate) registrations: usize,
  pub(crate) daemon_hooks: usize,
  pub(crate) transport_shutdowns: usize,
  pub(crate) hook_dones: usize,
  pub(crate) warnings: usize,
}

impl View {
  pub(crate) const INITIAL: Self = Self {
    phase: Phase::Uninitialized,
    system: SystemLife::Up,
    registrations: 0,
    daemon_hooks: 0,
    transport_shutdowns: 0,
    hook_dones: 0,
    warnings: 0,
  };
}

pub(crate) struct TerminatorHost {
  /// Whether the test drives the system, or threads run it.
  driven: bool,
  node: TestNode,
  terminator: ActorRef,
  daemon: ActorRef,
  transport: Arc<TestTransport>,
  seen: Arc<Mutex<View>>,
}

fn lock(seen: &Mutex<View>) -> MutexGuard<'_, View> {
  seen.lock().unwrap_or_else(PoisonError::into_inner)
}

impl TerminatorHost {
  /// Starts the actor that `props` makes for the guardian it is given.
  pub(crate) fn new(driven: bool, props: impl FnOnce(ActorRef) -> Props) -> Self {
    let name = "terminator";
    let mut node = if driven { TestNode::driven(name) } else { TestNode::threaded(name) };
    let seen = Arc::new(Mutex::new(View::INITIAL));

    // What the terminator tells the guardian passes here on its way to the real one.
    let (noted, guardian) = (Arc::clone(&seen), node.system.system_guardian());
    let guardian = node.system.function_ref("guardian", move |sender, message| {
      let terminator = sender.expect("the terminator names itself").clone();
      if message.is::<RegisterTerminationHook>() {
        lock(&noted).registrations += 1;
        guardian.tell(RegisterTerminationHook, terminator);
      } else if message.is::<TerminationHookDone>() {
        lock(&noted).hook_dones += 1;
        guardian.tell(TerminationHookDone, terminator);
      } else {
        panic!("the guardian gets {message:?}");
      }
    });
    let noted = Arc::clone(&seen);
    let daemon = node.system.function_ref("remote", move |_, message| {
      assert!(message.is::<TerminationHook>(), "the daemon is only asked to stop its children");
      lock(&noted).daemon_hooks += 1;
    });
    let noted = Arc::clone(&seen);
    let listener = node.system.function_ref("transitions", move |_, message| {
      if let Some(transition) = message.downcast_ref::<Transition<RemotingTerminatorPhase>>() {
        lock(&noted).phase = transition.to.into();
      }
    });
    let noted = Arc::clone(&seen);
    let warnings = node.system.function_ref("warnings", move |_, message| {
      let warning = message.downcast_ref::<Warning>().expect("a warning");
      let text = warning.message().map(ToString::to_string).unwrap_or_default();
      if warning.log_source().ends_with("/remoting-terminator") && text.starts_with("unhandled event ") {
        lock(&noted).warnings += 1;
      }
    });
    assert!(node.system.event_stream().subscribe(Some(warnings), EventClass::of::<Warning>()));

    let props = props(guardian).with_dispatcher(INTERNAL_DISPATCHER_ID);
    let terminator = node.system.system_actor_of(props, "remoting-terminator").expect("a free name");
    terminator.tell(SubscribeTransitionCallBack(listener), terminator.no_sender());
    let mut host = Self { driven, node, terminator, daemon, transport: Arc::default(), seen };
    host.settle();
    host
  }

  pub(crate) fn receive_internals(&mut self) {
    let internals = RemotingTerminatorInternals::new(Arc::clone(&self.transport), self.daemon.clone());
    self.terminator.tell(internals, self.terminator.no_sender());
    self.settle();
  }

  pub(crate) fn terminate_system(&mut self) {
    let hooks = {
      let mut seen = lock(&self.seen);
      seen.system = SystemLife::Stopping;
      seen.daemon_hooks
    };
    self.node.system.terminate();
    self.wait("the hook runs, or the system ends without one", |host| {
      host.node.system.is_terminated() || lock(&host.seen).daemon_hooks > hooks
    });
    self.settle();
  }

  pub(crate) fn daemon_answers(&mut self) {
    self.terminator.tell(TerminationHookDone, self.daemon.clone());
    self.settle();
  }

  pub(crate) fn end_transport(&mut self, outcome: Result<Done, ShutdownRefused>) {
    self.transport.end(outcome);
    self.wait("the system ends behind the transport", |host| host.node.system.is_terminated());
  }

  pub(crate) fn view(&self) -> View {
    let mut view = *lock(&self.seen);
    view.transport_shutdowns = self.transport.shutdowns();
    if self.node.system.is_actor_terminated(&self.terminator) {
      view.phase = Phase::Finished;
    }
    if self.node.system.is_terminated() {
      view.system = SystemLife::Ended;
    }
    view
  }

  /// Takes the steps that are left until the system has ended.
  pub(crate) fn finish(&mut self) {
    loop {
      match self.view().phase {
        | Phase::Uninitialized | Phase::Idle => self.terminate_system(),
        | Phase::WaitDaemonShutdown => self.daemon_answers(),
        | Phase::WaitTransportShutdown => self.end_transport(Ok(Done)),
        | Phase::Finished => break,
      }
    }
    assert_eq!(self.view().system, SystemLife::Ended);
  }

  pub(crate) fn node(&mut self) -> &mut TestNode {
    &mut self.node
  }

  /// Replaces the transport of the host, and returns the one that was handed over.
  pub(crate) fn take_transport(&mut self) -> Arc<TestTransport> {
    mem::take(&mut self.transport)
  }

  /// Waits until the terminator has done everything that it was told so far.
  fn settle(&mut self) {
    if self.driven {
      self.node.advance(Duration::ZERO);
    } else if !self.node.system.is_actor_terminated(&self.terminator) {
      let limit = TestTime::dilated(LIMIT);
      let answer = self.terminator.ask_with_timeout(Identify::new(()), Timeout::new(limit)).try_await_result(limit);
      // Only a live actor answers with itself. Any other answer means that it is on its way out.
      let lives = answer.is_ok_and(|it| it.downcast_ref::<ActorIdentity>().is_some_and(|it| it.actor_ref().is_some()));
      if !lives {
        self.wait("the terminator stops", |host| host.node.system.is_actor_terminated(&host.terminator));
      }
    }
  }

  fn wait(&mut self, what: &str, is_reached: impl Fn(&Self) -> bool) {
    if self.driven {
      self.node.advance(Duration::ZERO);
      assert!(is_reached(self), "{what}");
      return;
    }
    let limit = Instant::now() + TestTime::dilated(LIMIT);
    while !is_reached(self) {
      assert!(Instant::now() < limit, "{what}");
      thread::sleep(TestTime::dilated(Duration::from_millis(1)));
    }
  }
}
