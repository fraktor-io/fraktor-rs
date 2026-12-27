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
  collections::BTreeSet,
  mem,
  net::{Ipv4Addr, SocketAddr},
  sync::{Arc, Mutex, MutexGuard, PoisonError},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    address::AddressFromUriString,
    logging::{Error, LogEvent, Warning},
    scheduler::Scheduler,
    setup::{ActorSystemSetup, SchedulerSetup},
  },
  event::EventClass,
};
use fraktor_remote_testkit::testconductor::{
  controller::{ClientDisconnected, Controller, NodeInfo},
  fault::{BarrierTimeoutError, ClientLostError, DuplicateNodeError, FailedBarrierError, WrongBarrierError},
  messages::{BarrierResult, ClientOp, EnterBarrier, FailBarrier, RemoveNode, ToClient},
  RoleName, TestConductorSettings,
};
use fraktor_testkit::{fraktorspec::FraktorSpec, manual_scheduler::ManualScheduler};
use serde::Deserialize;

/// A second of the model. The coordinator reads the real clock, which moves by far less.
const SECOND: Duration = Duration::from_secs(60);

/// No client of the model waits longer.
const LONGEST: u64 = 10;

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
pub(crate) enum Failure {
  #[default]
  NoFault,
  BarrierTimeout,
  FailedBarrier,
  DuplicateNode,
  WrongBarrier,
  BarrierEmpty,
  ClientLost,
}

/// What the clients and the log have seen of the last step.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
pub(crate) struct View {
  pub(crate) fault: Failure,
  pub(crate) passed: BTreeSet<String>,
  pub(crate) refused: BTreeSet<String>,
  pub(crate) waited: u64,
}

pub(crate) struct ControllerHost {
  spec: FraktorSpec,
  scheduler: Arc<ManualScheduler>,
  controller: ActorRef,
  clients: Vec<(String, ActorRef)>,
  seen: Arc<Mutex<View>>,
}

fn lock(seen: &Mutex<View>) -> MutexGuard<'_, View> {
  seen.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Returns which failure of the coordinator the log names.
fn fault_of(error: &Error) -> Option<Failure> {
  [
    (error.is_cause::<BarrierTimeoutError>(), Failure::BarrierTimeout),
    (error.is_cause::<FailedBarrierError>(), Failure::FailedBarrier),
    (error.is_cause::<DuplicateNodeError>(), Failure::DuplicateNode),
    (error.is_cause::<WrongBarrierError>(), Failure::WrongBarrier),
    (error.is_cause::<ClientLostError>(), Failure::ClientLost),
  ]
  .into_iter()
  .find_map(|(is_cause, fault)| is_cause.then_some(fault))
}

fn note(seen: &Mutex<View>, name: &str, result: &BarrierResult) {
  // `remote_testconductor_startup_mbt_test` replays the startup.
  if result.name == "initial startup" {
    return;
  }
  let mut seen = lock(seen);
  let told = if result.success { &mut seen.passed } else { &mut seen.refused };
  // A client that waits and gives up another barrier is told twice (`Conductor.scala:458,464`).
  told.insert(name.to_owned());
}

impl ControllerHost {
  pub(crate) fn new() -> Self {
    let scheduler = Arc::new(ManualScheduler::new());
    let supplied = Arc::clone(&scheduler);
    let setup = SchedulerSetup::new(move |_, _, _| Arc::clone(&supplied) as Arc<dyn Scheduler>);
    let mut spec = FraktorSpec::with_setup("barriers", ActorSystemSetup::empty().with_setup(setup));
    let seen = Arc::new(Mutex::new(View::default()));

    let system = spec.system_mut();
    let clients = ["a", "b", "c"].map(|name| {
      let noted = Arc::clone(&seen);
      let client = system.function_ref(name, move |_, message| {
        if let Some(ToClient(ClientOp::BarrierResult(result))) = message.downcast_ref() {
          note(&noted, name, result);
        }
      });
      (name.to_owned(), client)
    });
    let noted = Arc::clone(&seen);
    let log = system.function_ref("log", move |_, message| {
      let failure = message.downcast_ref::<Error>().and_then(fault_of);
      let warning = message.downcast_ref::<Warning>().and_then(LogEvent::message);
      if let Some(fault) = failure {
        lock(&noted).fault = fault;
      } else if warning.is_some_and(|text: &str| text.starts_with("cannot remove")) {
        lock(&noted).fault = Failure::BarrierEmpty;
      }
    });
    for class in [EventClass::of::<Error>(), EventClass::of::<Warning>()] {
      assert!(system.event_stream().subscribe(Some(log.clone()), class));
    }
    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let controller = system.actor_of(Controller::props(0, address, TestConductorSettings::default()));
    system.run_until_idle();
    Self { spec, scheduler, controller, clients: clients.into(), seen }
  }

  fn client(&self, name: &RoleName) -> ActorRef {
    self.clients.iter().find(|(role, _)| role == name.name()).expect("a role of the model").1.clone()
  }

  /// Sends `message` to the controller from the client `name`.
  fn send<M: Send + Sync + 'static>(&mut self, name: &RoleName, message: M) {
    mem::take(&mut *lock(&self.seen));
    self.controller.tell(message, self.client(name));
    self.spec.system_mut().run_until_idle();
  }

  pub(crate) fn register(&mut self, node: &RoleName) {
    let addr = AddressFromUriString::apply("pekko://sys");
    self.send(node, NodeInfo { name: node.clone(), addr, fsm: self.client(node) });
  }

  pub(crate) fn enter(&mut self, node: &RoleName, name: String, seconds: u32) {
    self.send(node, EnterBarrier { name, timeout: Some(SECOND * seconds) });
  }

  pub(crate) fn give_up(&mut self, node: &RoleName, name: String) {
    self.send(node, FailBarrier { name });
  }

  pub(crate) fn remove(&mut self, node: &RoleName) {
    self.send(node, RemoveNode { node: node.clone() });
  }

  pub(crate) fn disconnect(&mut self, node: &RoleName) {
    self.send(node, ClientDisconnected { name: node.clone() });
  }

  /// Lets time pass until the open barrier fails.
  pub(crate) fn time_out(&mut self) {
    mem::take(&mut *lock(&self.seen));
    for waited in 1..=LONGEST {
      self.scheduler.time_passes(SECOND);
      self.spec.system_mut().run_until_idle();
      let mut seen = lock(&self.seen);
      if seen.fault != Failure::NoFault {
        seen.waited = waited;
        return;
      }
    }
  }

  pub(crate) fn view(&self) -> View {
    lock(&self.seen).clone()
  }

  pub(crate) fn finish(&mut self) {
    self.spec.terminate();
  }
}
