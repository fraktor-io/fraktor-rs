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

use std::{
  net::{Ipv4Addr, SocketAddr},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, address::AddressFromUriString, PoisonPill, Props};
use fraktor_remote_testkit::testconductor::{
  controller::{Controller, NodeInfo},
  messages::{ClientOp, ToClient},
  RoleName, TestConductorSettings,
};
use fraktor_testkit::fraktorspec::FraktorSpec;

pub(crate) fn role(name: &str) -> RoleName {
  RoleName::new(name)
}

pub(crate) fn node(name: &str, fsm: ActorRef) -> NodeInfo {
  NodeInfo { name: role(name), addr: AddressFromUriString::apply("pekko://sys"), fsm }
}

pub(crate) fn done() -> ToClient {
  ToClient(ClientOp::Done)
}

/// What all cases ask of their spec beside its own methods.
pub(crate) trait Fixture {
  fn dilated(&self, duration: Duration) -> Duration;

  /// `pekko.testconductor.barrier-timeout = 5s`.
  fn settings(&self) -> TestConductorSettings;

  /// Sends `message` with the test actor as the sender.
  fn tell<M: Send + Sync + 'static>(&self, target: &ActorRef, message: M);

  fn controller_props(&self, participants: u32) -> Props;

  /// `actor ! PoisonPill`, and `finally have no failure messages left` for the messages of this case.
  fn finish(&mut self, actor: &ActorRef);
}

impl Fixture for FraktorSpec {
  fn dilated(&self, duration: Duration) -> Duration {
    self.test_kit_settings().dilated(duration)
  }

  fn settings(&self) -> TestConductorSettings {
    TestConductorSettings::new(self.dilated(Duration::from_secs(5)))
  }

  fn tell<M: Send + Sync + 'static>(&self, target: &ActorRef, message: M) {
    target.tell(message, self.test_actor());
  }

  fn controller_props(&self, participants: u32) -> Props {
    Controller::props(participants, SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), self.settings())
  }

  fn finish(&mut self, actor: &ActorRef) {
    self.tell(actor, PoisonPill);
    self.test_kit_mut().expect_no_message(Duration::ZERO);
    self.terminate();
  }
}
