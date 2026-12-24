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

//! `TestActorRef.watch` and `unwatch` have reached the actor when they return.
//! In Pekko they call the cell of the actor (`TestActorRef.scala:142`, `:151`);
//! here its calling-thread mailbox handles the `Watch` as it is sent.

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Terminated};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actor_ref::TestActorRef;
use fraktor_testkit::test_actors::echo_actor_props;

/// Keeps who ended, and whether the notice confirms its existence.
#[derive(Clone, Default)]
struct Watcher(Arc<Mutex<Vec<(ActorRef, bool)>>>);

impl Actor for Watcher {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(notice) = message.downcast_ref::<Terminated>() {
      self.0.lock().unwrap().push((notice.target().clone(), notice.existence_confirmed()));
    }
    Ok(())
  }
}

#[test]
fn a_test_actor_has_taken_a_watch_or_unwatch_when_the_call_returns() {
  let mut spec = FraktorSpec::new("TestActorRefWatch");
  let notices = Watcher::default();
  let watcher = TestActorRef::new(spec.system_mut(), {
    let notices = notices.clone();
    move || notices.clone()
  });
  let [watched, unwatched] =
    [(); 2].map(|()| TestActorRef::from_props(spec.system_mut(), echo_actor_props()).actor_ref());
  assert_eq!(watcher.watch(&watched), watched);
  assert_eq!(watcher.watch(&unwatched), unwatched);
  assert_eq!(watcher.unwatch(&unwatched), unwatched);
  for subject in [&unwatched, &watched] {
    spec.system_mut().stop(subject);
  }
  spec.system_mut().run_until_idle();
  assert_eq!(*notices.0.lock().unwrap(), [(watched, true)]);
  spec.terminate();
}
