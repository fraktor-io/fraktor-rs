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

use std::future::Future;
use std::panic::{self, AssertUnwindSafe};
use std::pin::pin;
use std::sync::{mpsc, Arc};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use super::TerminationWatcher;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::logging::Error;
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::sync::SpinLockFactory;
use crate::kernel::tests::ChannelBoundary;

struct FailingWaker;

impl Wake for FailingWaker {
  fn wake(self: Arc<Self>) {
    panic!("the waker fails");
  }
}

/// #2830: the system that waits reports a waker that fails, and the actor stops
/// as usual, whichever system it lives in.
#[test]
fn a_failing_waker_does_not_fail_the_stop_of_a_watched_actor() {
  for is_foreign in [false, true] {
    let mut home = ActorSystem::new("FailingWakerHome", Arc::new(ChannelBoundary::new()));
    let mut other = ActorSystem::new("FailingWakerOther", Arc::new(ChannelBoundary::new()));
    let (failures_to, failures) = mpsc::channel();
    let listener = home.function_ref("failures", move |_: Option<&ActorRef>, message: Message| {
      if message.is::<Error>() {
        match failures_to.send(()) {
          | Ok(()) | Err(_) => {},
        }
      }
    });
    assert!(home.event_stream().subscribe(Some(listener), EventClass::of::<Error>()));
    let actor_home = if is_foreign { &mut other } else { &mut home };
    let actor = actor_home.function_ref("actor", |_, _| {});
    let watcher = TerminationWatcher::new(&SpinLockFactory);
    let mut ended = pin!(watcher.watch(&home.downgrade(), &actor, Duration::from_secs(3_600)));
    let waker = Waker::from(Arc::new(FailingWaker));
    assert!(ended.as_mut().poll(&mut Context::from_waker(&waker)).is_pending());
    let actor_home = if is_foreign { &mut other } else { &mut home };

    let outcome = panic::catch_unwind(AssertUnwindSafe(|| actor_home.stop(&actor)));

    assert!(outcome.is_ok(), "the panic does not reach the caller of stop");
    assert_eq!(failures.try_iter().count(), 1, "the waiting system reports the failure");
    assert!(matches!(ended.as_mut().poll(&mut Context::from_waker(Waker::noop())), Poll::Ready(Ok(()))));
    home.terminate();
    other.terminate();
  }
}
