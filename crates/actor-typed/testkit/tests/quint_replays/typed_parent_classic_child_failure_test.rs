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

//! What a typed parent decides for a classic child that fails with a cause
//! that is not an `Exception` (`ActorAdapter.scala:55-58`, `:264-265`).

use std::{
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    supervision::{ActorError, FailureCause, FailureKind},
    Actor, ActorContext as ClassicActorContext, Props as ClassicProps,
  },
  message::Message,
};
use fraktor_actor_typed_kernel::{adapter::typed::TypedActorContextOps, behavior::Behaviors, context::ActorContext};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, ManualTime};

use crate::assertion_error::AssertionErrorSource;

/// Fails with an assertion error once it gets a message.
struct Child {
  restarted_for: Arc<Mutex<Vec<FailureKind>>>,
}

impl Actor for Child {
  fn receive(&mut self, context: &mut ClassicActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    context.actor_of(AssertionErrorSource::props(), "source")?;
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ClassicActorContext<'_>, reason: &FailureCause) -> Result<(), ActorError> {
    self.restarted_for.lock().expect("restarts").push(reason.kind());
    Ok(())
  }
}

#[test]
fn a_typed_parent_restarts_a_classic_child_that_fails_with_no_exception() {
  let kit = ActorTestKit::with_setup("NonExceptionOfClassicChild", ManualTime::config());
  let time = ManualTime::from_system(kit.system());
  let restarted_for = Arc::new(Mutex::new(Vec::new()));
  let started: Arc<Mutex<Option<ClassicActorRef>>> = Arc::default();
  let (of_child, starting) = (Arc::clone(&restarted_for), Arc::clone(&started));
  let parent = kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
    let restarted_for = Arc::clone(&of_child);
    let child = ctx.actor_of(ClassicProps::new(move || Child { restarted_for: Arc::clone(&restarted_for) }));
    *starting.lock().expect("child") = child;
    Behaviors::ignore()
  }));
  time.time_passes(Duration::ZERO);
  let child = started.lock().expect("child").clone().expect("the kernel starts a classic child");

  child.tell(Message::new(()), child.no_sender());
  time.time_passes(Duration::ZERO);

  let restarted_for = restarted_for.lock().expect("restarts").clone();
  assert_eq!(restarted_for, [FailureKind::NonException], "the typed parent restarts its classic child");
  let classic = kit.system().classic();
  assert!(!classic.is_actor_terminated(&child), "the classic child survives");
  let parent = parent.classic_ref().expect("a local actor");
  assert!(!classic.is_actor_terminated(&parent), "the typed parent does not fail");
}
