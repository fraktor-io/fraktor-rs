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

//! A controller that starts again listens at the same address (`Conductor.scala:540-542`).

use std::{
  collections::BTreeSet,
  net::{Ipv4Addr, SocketAddr, TcpListener},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    supervision::{ActorError, Directive, RestartLimit, RestartWindow, SupervisorStrategy},
    Actor, ActorContext, Props, Status,
  },
  message::Message,
};
use fraktor_remote_testkit::testconductor::{
  controller::{Controller, ControllerQuery},
  messages::ToClient,
  RoleName,
};
use fraktor_testkit::fraktorspec::FraktorSpec;

use crate::support::{done, node, role, Fixture};

/// Fails at each message.
struct Failing;

impl Actor for Failing {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Err(ActorError::message("the sibling of the controller fails"))
  }
}

/// Restarts the controller together with its sibling, which gets all messages.
struct Parent {
  sibling: ActorRef,
}

impl Parent {
  fn props(controller: Props, test_actor: ActorRef) -> Props {
    Props::with_context(move |ctx| {
      let controller = ctx.actor_of_anonymous(controller.clone());
      ctx.tell(&test_actor, controller);
      Self { sibling: ctx.actor_of_anonymous(Props::new(|| Failing)) }
    })
  }
}

impl Actor for Parent {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.sibling.forward(message, ctx);
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::all_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded)
      .with_decider(|_, _| Directive::Restart)
  }
}

#[test]
fn a_restarted_controller_listens_at_the_same_fixed_port() {
  let mut spec = FraktorSpec::new("ControllerRestart");
  let free = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).and_then(|listener| listener.local_addr());
  let address = free.expect("a free port");
  let controller = Controller::props(1, address, spec.settings());
  let parent = Parent::props(controller, spec.test_actor());
  let parent = spec.system_mut().actor_of(parent);
  let controller = spec.expect_msg_type::<ActorRef>();
  spec.tell(&controller, node("a", spec.test_actor()));
  assert_eq!(spec.expect_msg_type::<ToClient>(), done());
  spec.tell(&controller, ControllerQuery::GetNodes);
  assert_eq!(spec.expect_msg_type::<BTreeSet<RoleName>>(), BTreeSet::from([role("a")]));

  spec.tell(&parent, "fail");
  spec.system_mut().run_until_idle();

  spec.tell(&controller, ControllerQuery::GetNodes);
  assert_eq!(spec.expect_msg_type::<BTreeSet<RoleName>>(), BTreeSet::new(), "the controller has started again");
  spec.tell(&controller, ControllerQuery::GetSockAddr);
  let wait = spec.dilated(Duration::from_secs(3));
  let answer = spec.test_kit_mut().receive_n(1, wait).remove(0);
  if let Some(status) = answer.downcast_ref::<Status>() {
    panic!("the new controller does not listen: {status:?}");
  }
  assert_eq!(answer.downcast_ref::<SocketAddr>(), Some(&address));
  spec.finish(&parent);
  TcpListener::bind(address).expect("the controller has closed its socket");
}
