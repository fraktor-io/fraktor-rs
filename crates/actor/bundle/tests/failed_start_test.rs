// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! How a system ends whose start fails, when it was given a guardian (#2720).
//!
//! Pekko starts that guardian before the loggers and the extensions
//! (`ActorRefProvider.scala:620-627`), and it terminates a system whose start
//! fails (`ActorSystem.scala:1107-1111`). So the guardian runs, it stops like
//! any other actor, and then the system ends.

use std::iter;
use std::num::NonZeroUsize;
use std::panic::{self, AssertUnwindSafe};
use std::sync::{mpsc, Arc};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::extension::{Extension, ExtensionError, ExtensionId, ExtensionPreparation};
use fraktor_actor_kernel::kernel::actor::logging::{InitializeLogger, LoggerSpec, LoggersSetup};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

/// What fails, in the order of the start.
#[derive(Clone, Copy, Debug)]
enum Failing {
  Preparation,
  Logger,
  Extension,
  /// An extension that unwinds out of the constructor.
  Panic,
}

/// Tells the test when it starts and stops, and when its system has ended.
struct Guardian(mpsc::Sender<&'static str>);

impl Actor for Guardian {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.0.send("started").expect("the test listens");
    let ended = self.0.clone();
    let end = context.system().register_on_termination(move || ended.send("ended").expect("the test listens"));
    end.expect("the system runs");
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.0.send("stopped").expect("the test listens");
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Answers the system as no logger does (`Logging.scala:168-176`).
struct WrongLogger;

impl Actor for WrongLogger {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<InitializeLogger>() {
      context.sender().tell("not-initialized", context.self_ref());
    };
    Ok(())
  }
}

struct Prepared;

impl Extension for Prepared {}

struct PreparedId;

impl ExtensionId for PreparedId {
  type Ext = Prepared;

  fn create_extension(&self, _system: &mut ActorSystem) -> Result<Prepared, ExtensionError> {
    Ok(Prepared)
  }
}

fn broken() -> ExtensionError {
  ExtensionError::new("RuntimeException", "the start fails")
}

fn setup(failing: Failing, is_pooled: bool) -> ActorSystemSetup {
  let mut setup = ActorSystemSetup::empty();
  if is_pooled {
    let threads = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
    let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5));
    setup = setup.with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory))).with_setup(dispatchers);
  }
  match failing {
    | Failing::Preparation => setup.with_setup(ExtensionPreparation::new::<PreparedId>(|_| Err(broken()))),
    | Failing::Logger => {
      let logger = LoggerSpec::new("WrongLogger", Props::new(|| WrongLogger));
      setup.with_setup(LoggersSetup::defaults().with_loggers(vec![logger]))
    },
    | Failing::Extension | Failing::Panic => setup,
  }
}

#[test]
fn a_system_whose_start_fails_ends_after_its_guardian_has_stopped() {
  for failing in [Failing::Preparation, Failing::Logger, Failing::Extension, Failing::Panic] {
    for is_pooled in [false, true] {
      let (tell, told) = mpsc::channel();
      let started = panic::catch_unwind(AssertUnwindSafe(|| {
        ActorSystem::try_with_guardian_init(
          "FailedStart",
          Some(Arc::new(ChannelBoundary::new())),
          setup(failing, is_pooled),
          Props::new(move || Guardian(tell.clone())),
          |_| if matches!(failing, Failing::Panic) { panic!("the extension panics") } else { Err(broken()) },
        )
      }));

      let case = format!("{failing:?} fails, the guardian runs on a pool: {is_pooled}");
      assert!(!matches!(started, Ok(Ok(_))), "{case}");
      let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(10));
      let seen: Vec<_> = iter::from_fn(|| told.recv_timeout(limit).ok()).take(3).collect();
      assert_eq!(seen, ["started", "stopped", "ended"], "{case}");
    }
  }
}
