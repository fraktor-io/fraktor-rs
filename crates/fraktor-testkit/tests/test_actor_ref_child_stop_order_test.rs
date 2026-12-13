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

//! #1230: a calling-thread parent stops its calling-thread children by name.
//! Pekko's `terminate` asks the children to stop with `children.foreach(stop)`
//! over the `TreeMap` keyed by name (`dungeon/FaultHandling.scala:188`), and
//! `CallingThreadDispatcher.systemDispatch` runs each `Terminate` as it is
//! sent.

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actor_ref::TestActorRef;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct PostStopRecorder {
  name: &'static str,
  log: Arc<Mutex<Vec<&'static str>>>,
}

impl Actor for PostStopRecorder {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(self.name);
    Ok(())
  }
}

#[test]
fn a_calling_thread_parent_stops_its_children_in_name_order() {
  let mut spec = FraktorSpec::new("ChildStopOrder");
  let log = Arc::new(Mutex::new(Vec::new()));
  let parent = TestActorRef::new(spec.system_mut(), || Idle).actor_ref();
  for name in ["b", "a"] {
    let log = Arc::clone(&log);
    TestActorRef::with_supervisor_and_name(
      spec.system_mut(),
      move || PostStopRecorder { name, log: Arc::clone(&log) },
      &parent,
      name,
    )
    .expect("the name is free");
  }
  spec.system_mut().stop(&parent);
  spec.system_mut().run_until_idle();
  assert_eq!(*log.lock().unwrap(), ["a", "b"]);
  spec.terminate();
}
