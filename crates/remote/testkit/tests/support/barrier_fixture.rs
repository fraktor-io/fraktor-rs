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

use std::{net::SocketAddr, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    supervision::{ActorError, Directive, FailureCause, RestartLimit, RestartWindow, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  message::Message,
};
use fraktor_remote_testkit::testconductor::{
  barrier::BarrierCoordinator,
  controller::ControllerQuery,
  messages::{EnterBarrier, ToClient},
};
use fraktor_testkit::{event_filter::EventFilter, fraktorspec::FraktorSpec, test_kit::TestProbe};

use super::fixture::{done, node, Fixture};

/// `BarrierSpec.Failed`.
#[derive(Clone)]
pub(crate) struct Failed {
  reference: ActorRef,
  cause: FailureCause,
}

/// Tells the test actor its child, and each failure of it.
struct Parent {
  child: ActorRef,
  test_actor: ActorRef,
}

impl Parent {
  fn props(child: impl Fn() -> Props + Send + Sync + 'static, test_actor: ActorRef) -> Props {
    Props::with_context(move |ctx| {
      let child = ctx.actor_of_anonymous(child());
      ctx.tell(&child, ControllerQuery::GetSockAddr);
      Self { child, test_actor: test_actor.clone() }
    })
  }
}

impl Actor for Parent {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<SocketAddr>().is_some() || message.downcast_ref::<&str>().is_some() {
      ctx.tell(&self.test_actor, self.child.clone());
    }
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let (reference, test_actor) = (self.child.clone(), self.test_actor.clone());
    SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded).with_decider(
      move |_, cause| {
        test_actor.tell(Failed { reference: reference.clone(), cause: cause.clone() }, test_actor.no_sender());
        Directive::Restart
      },
    )
  }
}

/// `EventFilter[E](occurrences = 1)`.
pub(crate) fn once<E: 'static>() -> EventFilter {
  EventFilter::of::<E>().with_occurrences(1)
}

/// What the cases of the barriers ask of their spec.
pub(crate) trait BarrierFixture {
  fn quiet(&mut self, max: Duration);

  fn probe(&mut self) -> TestProbe;

  fn probes<const N: usize>(&mut self) -> [TestProbe; N];

  /// A coordinator whose failures the test actor gets.
  fn barrier(&mut self) -> ActorRef;

  /// A controller that listens, and whose failures the test actor gets.
  fn controller(&mut self, participants: u32) -> ActorRef;

  /// A controller with one client for each name, which has let them start.
  fn started<const N: usize>(&mut self, names: [&str; N]) -> (ActorRef, [TestProbe; N]);

  fn register<const N: usize>(&self, target: &ActorRef, names: [&str; N], probes: &[TestProbe; N]);

  /// `enter` with the time of the settings.
  fn enter(&self, probe: &TestProbe, target: &ActorRef, name: &str);

  fn enter_within(&self, probe: &TestProbe, target: &ActorRef, name: &str, timeout: Duration);

  /// Each probe passes the barrier `name`.
  fn passes<const N: usize>(&mut self, name: &str, probes: [&mut TestProbe; N]);

  /// Each probe is told that the barrier `name` has failed.
  fn fails<const N: usize>(&mut self, name: &str, probes: [&mut TestProbe; N]);

  /// `noMsg`.
  fn no_msg<const N: usize>(&mut self, probes: [&mut TestProbe; N]);

  /// The failure `E` of `reference` that the test actor gets within `max`.
  fn expect_failed<E: Clone + 'static>(&mut self, reference: &ActorRef, max: Duration) -> E;
}

impl BarrierFixture for FraktorSpec {
  fn quiet(&mut self, max: Duration) {
    let max = self.dilated(max);
    self.test_kit_mut().expect_no_message(max);
  }

  fn probe(&mut self) -> TestProbe {
    TestProbe::new(self.system_mut())
  }

  fn probes<const N: usize>(&mut self) -> [TestProbe; N] {
    [(); N].map(|()| self.probe())
  }

  fn barrier(&mut self) -> ActorRef {
    let settings = self.settings();
    let parent = Parent::props(move || BarrierCoordinator::props(settings), self.test_actor());
    let parent = self.system_mut().actor_of(parent);
    self.tell(&parent, "");
    self.expect_msg_type()
  }

  fn controller(&mut self, participants: u32) -> ActorRef {
    let props = self.controller_props(participants);
    let parent = Parent::props(move || props.clone(), self.test_actor());
    self.system_mut().actor_of(parent);
    self.expect_msg_type()
  }

  fn started<const N: usize>(&mut self, names: [&str; N]) -> (ActorRef, [TestProbe; N]) {
    let controller = self.controller(u32::try_from(N).expect("a few clients"));
    let mut probes = self.probes();
    self.register(&controller, names, &probes);
    for probe in &mut probes {
      assert_eq!(probe.expect_msg_type::<ToClient>(), done());
    }
    (controller, probes)
  }

  fn register<const N: usize>(&self, target: &ActorRef, names: [&str; N], probes: &[TestProbe; N]) {
    for (name, probe) in names.into_iter().zip(probes) {
      self.tell(target, node(name, probe.ref_handle()));
    }
  }

  fn enter(&self, probe: &TestProbe, target: &ActorRef, name: &str) {
    probe.send(target, EnterBarrier { name: name.to_owned(), timeout: None });
  }

  fn enter_within(&self, probe: &TestProbe, target: &ActorRef, name: &str, timeout: Duration) {
    probe.send(target, EnterBarrier { name: name.to_owned(), timeout: Some(self.dilated(timeout)) });
  }

  fn passes<const N: usize>(&mut self, name: &str, probes: [&mut TestProbe; N]) {
    for probe in probes {
      assert_eq!(probe.expect_msg_type::<ToClient>(), ToClient::barrier_result(name, true));
    }
  }

  fn fails<const N: usize>(&mut self, name: &str, probes: [&mut TestProbe; N]) {
    for probe in probes {
      assert_eq!(probe.expect_msg_type::<ToClient>(), ToClient::barrier_result(name, false));
    }
  }

  fn no_msg<const N: usize>(&mut self, probes: [&mut TestProbe; N]) {
    self.quiet(Duration::from_secs(1));
    for probe in probes {
      probe.expect_no_message(Duration::ZERO);
    }
  }

  fn expect_failed<E: Clone + 'static>(&mut self, reference: &ActorRef, max: Duration) -> E {
    let received = self.test_kit_mut().receive_n(1, max);
    let failed = received[0].downcast_ref::<Failed>().expect("a failure");
    assert_eq!(failed.reference, *reference);
    failed.cause.with_ref(E::clone).expect("nobody else reads it").expect("the failure of this case")
  }
}
