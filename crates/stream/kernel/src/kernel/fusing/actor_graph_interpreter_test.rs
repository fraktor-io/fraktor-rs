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

use alloc::{boxed::Box, vec, vec::Vec};
use std::{sync::Mutex, thread};

use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, Props},
  message::Message,
};

use super::ActorGraphInterpreter;
use crate::kernel::{
  error::StreamError,
  fusing::{GraphInterpreterShell, SnapshotRequest},
  interpreter::{Connection, GraphInterpreter},
  materializer::{StreamMaterializer, StreamSnapshot},
  shape::InletId,
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
  sync::Arc,
  tests::QueueBoundary,
};

struct Silent;

impl OutHandler for Silent {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl InHandler for Silent {
  fn on_push(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

fn reporting(name: &'static str, started: &Arc<Mutex<Vec<&'static str>>>) -> GraphInterpreter {
  let mut stage = StageLogic::new(vec![], vec![]);
  let started = started.clone();
  stage.set_pre_start(move |cx| {
    started.lock().unwrap().push(name);
    cx.complete_stage();
    Ok(())
  });
  GraphInterpreter::new(vec![stage], vec![])
}

/// Registers one shell from inside the actor's turn and then one from another thread, while the
/// root's demand spends the whole quota of that turn. Returns the order in which the two started,
/// and the unstarted shells that a question between the two registrations saw.
fn start_order(asked: bool) -> (Vec<&'static str>, Vec<usize>) {
  let mut system = ActorSystem::new("ShellOrder", Arc::new(QueueBoundary::new()));
  let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  system.run_until_idle();
  let (started, unstarted) = (Arc::new(Mutex::new(Vec::new())), Arc::new(Mutex::new(Vec::new())));
  let seen = unstarted.clone();
  let asker = system.function_ref("asker", move |_, message| {
    if let Some(snapshot) = message.downcast_ref::<StreamSnapshot>() {
      seen.lock().unwrap().push(snapshot.new_interpreters().len());
    }
  });

  let (mut source, mut sink) = (StageLogic::new(vec![], vec![0]), StageLogic::new(vec![0], vec![]));
  source.set_out_handler(0, Box::new(Silent));
  sink.set_in_handler(0, Box::new(Silent));
  let log = started.clone();
  sink.set_pre_start(move |cx| {
    let host = cx.sub_fusing_materializer().expect("host").clone();
    let island = host.materialize_interpreter(reporting("first", &log), None)?;
    if asked {
      island.tell(Message::new(SnapshotRequest), asker.clone());
    }
    let second = reporting("second", &log);
    thread::spawn(move || host.materialize_interpreter(second, None).map(drop)).join().expect("registered")?;
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  });
  let root = GraphInterpreter::new(vec![source, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  let shell = GraphInterpreterShell::with_interpreter(1, "root", root);
  let actor = ActorGraphInterpreter::with_materializer_init("", 1, shell, materializer);
  let slot = Mutex::new(Some(actor));
  let _island = system.actor_of(Props::new(move || slot.lock().unwrap().take().expect("spawned once")));
  system.run_until_idle();
  let order = started.lock().unwrap().clone();
  let answers = unstarted.lock().unwrap().clone();
  (order, answers)
}

#[test]
fn a_snapshot_does_not_change_the_order_in_which_shells_start() {
  // `registerShell` prepends and the head starts first (`ActorGraphInterpreter.scala:980-1001`).
  assert_eq!(start_order(false), (vec!["second", "first"], vec![]));
  assert_eq!(start_order(true), (vec!["second", "first"], vec![1]));
}
