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

//! A logged failure whose values panic as they are dropped, when a logger or nobody holds the event
//! last (#3927, #3944). Every case runs in a child process of this binary, whose end is part of the
//! check: the panic must not end the process, and neither must a second one while the first unwinds.
//!
//! Pekko leaves the `Throwable` of an event to the garbage collector, and only forgets a handled
//! message (`actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:578`).

use std::env;
use std::error;
use std::fmt;
use std::num::NonZeroUsize;
use std::process::Command;
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{
  Error, InitializeLogger, LoggerInitialized, LoggerSpec, LoggersSetup,
};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, FailureCause};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::event::EventStream;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const IN_CHILD: &str = "FRAKTOR_LOGGED_FAILURE_DROP_CHILD";

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: impl FnOnce()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// An error of the user. Its drop tells its name and panics.
#[derive(Debug)]
struct Brittle {
  name: &'static str,
  dropped: mpsc::Sender<&'static str>,
}

impl fmt::Display for Brittle {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.name)
  }
}

impl error::Error for Brittle {}

impl Drop for Brittle {
  fn drop(&mut self) {
    self.dropped.send(self.name).expect("the test listens");
    panic!("the drop of {} panics (expected)", self.name);
  }
}

/// A logger of the user that keeps no copy of a message, and drops the event as it handles it. The
/// publisher may hold the message for a moment longer, so the logger waits until it is the last.
struct Forgetful(mpsc::Sender<&'static str>);

impl Actor for Forgetful {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<InitializeLogger>() {
      context.tell(&context.sender(), LoggerInitialized);
    } else if message.is::<Error>() {
      drop(sole_owner_of(message));
      self.0.send("handled").expect("the test listens");
    }
    Ok(())
  }

  fn retains_message_during_receive(&self) -> bool {
    false
  }
}

fn sole_owner_of(mut message: Message) -> Error {
  loop {
    match message.try_into_inner() {
      | Ok(event) => return event,
      | Err(shared) => message = shared,
    }
    thread::yield_now();
  }
}

/// Returns the event of a failure with two more below it, which holds the last handle of each.
fn nested_failure(tell: &mpsc::Sender<&'static str>) -> Error {
  let [outer, middle, inner] =
    ["outer", "middle", "inner"].map(|name| ActorError::from(Brittle { name, dropped: tell.clone() }));
  let failure = FailureCause::from(outer.with_cause(middle.with_cause(inner)));
  Error::with_failure_cause(&failure, "test".to_owned(), 0, "a failure with two below it")
}

/// Publishes a nested failure in a system with `loggers`, and waits until `seen` has happened.
/// The actors run on threads of a pool, whose fatal end would end the process.
fn publish(loggers: impl FnOnce(mpsc::Sender<&'static str>) -> Vec<LoggerSpec>, seen: &[&str]) {
  let (tell, told) = mpsc::channel();
  let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let setup = ActorSystemSetup::empty()
    .with_setup(LoggersSetup::defaults().with_loggers(loggers(tell.clone())))
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5)));
  let mut system = ActorSystem::with_setup("LoggedFailureDrop", Arc::new(ChannelBoundary::new()), setup);

  system.event_stream().publish(nested_failure(&tell));

  let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(10));
  let happened: Vec<_> = seen.iter().map(|_| told.recv_timeout(limit).expect("every value goes")).collect();
  assert_eq!(happened, seen);
  drop(system.terminate_and_run());
  assert_eq!(told.try_recv().ok(), None, "each value goes once");
}

#[test]
fn the_default_logger_drops_every_failure_of_the_event() {
  in_a_child_process("the_default_logger_drops_every_failure_of_the_event", || {
    publish(|_| vec![LoggerSpec::default_logger()], &["outer", "middle", "inner"]);
  });
}

/// The logger goes on behind the drop, so the panic does not fail it.
#[test]
fn a_logger_that_drops_the_event_itself_does_not_fail() {
  in_a_child_process("a_logger_that_drops_the_event_itself_does_not_fail", || {
    let forgetful = |tell: mpsc::Sender<_>| LoggerSpec::new("Forgetful", Props::new(move || Forgetful(tell.clone())));
    publish(|tell| vec![forgetful(tell)], &["outer", "middle", "inner", "handled"]);
  });
}

/// A system always has a logger, so the event goes to a stream of its own without a subscriber. The
/// publisher drops it, and its call returns.
#[test]
fn an_event_that_nobody_keeps_does_not_fail_its_publisher() {
  in_a_child_process("an_event_that_nobody_keeps_does_not_fail_its_publisher", || {
    let (tell, told) = mpsc::channel();
    let mut system = ActorSystem::new("LoggedFailureDrop", Arc::new(ChannelBoundary::new()));
    let stream = EventStream::new(system.downgrade(), false);
    stream.publish(nested_failure(&tell));
    let dropped: Vec<_> = told.try_iter().collect();
    assert_eq!(dropped, ["outer", "middle", "inner"], "every value is gone when the call returns");
    drop(system.terminate_and_run());
  });
}
