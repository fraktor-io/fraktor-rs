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
  collections::BTreeMap,
  net::{Ipv4Addr, SocketAddr},
  sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, address::AddressFromUriString};
use fraktor_remote_testkit::testconductor::{
  controller::{ClientDisconnected, Controller, NodeInfo},
  messages::{ClientOp, ToClient},
  RoleName, TestConductorSettings,
};
use fraktor_testkit::fraktorspec::FraktorSpec;
use serde::Deserialize;

/// The connections of the model.
const LINKS: [&str; 6] = ["a1", "a2", "b1", "b2", "c1", "c2"];

/// How often the last step has told each connection to start, and that the startup has failed.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub(crate) struct View {
  pub(crate) done: BTreeMap<String, u64>,
  pub(crate) rejected: BTreeMap<String, u64>,
}

impl View {
  pub(crate) fn quiet() -> Self {
    let nobody = BTreeMap::from(LINKS.map(|link| (link.to_owned(), 0)));
    Self { done: nobody.clone(), rejected: nobody }
  }
}

pub(crate) struct StartupHost {
  spec: FraktorSpec,
  controller: ActorRef,
  links: BTreeMap<String, ActorRef>,
  seen: Arc<Mutex<View>>,
}

fn lock(seen: &Mutex<View>) -> MutexGuard<'_, View> {
  seen.lock().unwrap_or_else(PoisonError::into_inner)
}

fn note(seen: &Mutex<View>, link: &str, told: &ToClient) {
  let mut seen = lock(seen);
  let counts = match &told.0 {
    | ClientOp::Done => &mut seen.done,
    | ClientOp::BarrierResult(result) if result.name == "initial startup" && !result.success => &mut seen.rejected,
    | ClientOp::BarrierResult(_) => return,
  };
  *counts.entry(link.to_owned()).or_default() += 1;
}

impl StartupHost {
  /// Starts a controller that waits for `participants`.
  pub(crate) fn new(participants: u32) -> Self {
    let mut spec = FraktorSpec::new("startup");
    let seen = Arc::new(Mutex::new(View::quiet()));
    let system = spec.system_mut();
    let links = LINKS.map(|link| {
      let noted = Arc::clone(&seen);
      let client = system.function_ref(link, move |_, message| {
        if let Some(told) = message.downcast_ref() {
          note(&noted, link, told);
        }
      });
      (link.to_owned(), client)
    });
    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let controller = system.actor_of(Controller::props(participants, address, TestConductorSettings::default()));
    system.run_until_idle();
    Self { spec, controller, links: links.into(), seen }
  }

  fn send<M: Send + Sync + 'static>(&mut self, message: M) {
    *lock(&self.seen) = View::quiet();
    self.controller.tell(message, self.controller.no_sender());
    self.spec.system_mut().run_until_idle();
  }

  pub(crate) fn register(&mut self, node: RoleName, link: &str) {
    let addr = AddressFromUriString::apply("pekko://sys");
    self.send(NodeInfo { name: node, addr, fsm: self.links[link].clone() });
  }

  pub(crate) fn disconnect(&mut self, node: RoleName) {
    self.send(ClientDisconnected { name: node });
  }

  pub(crate) fn view(&self) -> View {
    lock(&self.seen).clone()
  }

  pub(crate) fn finish(&mut self) {
    self.spec.terminate();
  }
}
