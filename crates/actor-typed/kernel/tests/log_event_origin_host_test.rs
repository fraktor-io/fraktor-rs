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

//! What the log of a typed actor tells about time and thread, on a host with a
//! wall clock and thread names and on one that has only a monotonic clock and
//! context ids, as a `no_std` host does (#3878).
//!
//! In Pekko v2.0.0 every entry carries the thread as `sourceThread`
//! (`actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorMdc.scala:31`).

use std::cell::Cell;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::{Info, LogEvent, LogLevel, Mdc};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::ClassicActorSystemProvider;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_port::{define_execution_host, ExecutionHost, PanicPayload};
use fraktor_actor_typed_kernel::actor_system::ActorSystem;
use fraktor_actor_typed_kernel::behavior::Behaviors;
use fraktor_actor_typed_kernel::context::ActorContext;
use fraktor_actor_typed_kernel::logging::TraceLogEvent;

const UPTIME: Duration = Duration::from_millis(12_345);
const CONTEXT_ID: usize = 7;

thread_local! {
  static HAS_WALL_CLOCK_AND_THREAD_NAMES: Cell<bool> = const { Cell::new(false) };
}

struct Host;

impl ExecutionHost for Host {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(CONTEXT_ID)
  }

  fn wait_time(&self) -> Option<Duration> {
    Some(UPTIME)
  }

  fn random_u64(&self) -> u64 {
    0
  }

  fn wall_clock_millis(&self) -> Option<i64> {
    HAS_WALL_CLOCK_AND_THREAD_NAMES.get().then_some(1_000)
  }

  fn current_thread_name(&self) -> Option<String> {
    HAS_WALL_CLOCK_AND_THREAD_NAMES.get().then(|| String::from("main"))
  }
}

define_execution_host!(Host);

struct Boundary;

impl ShardBoundary for Boundary {
  fn close(&self) {}

  fn monotonic_time(&self) -> Option<Duration> {
    static STARTED: LazyLock<Instant> = LazyLock::new(Instant::now);
    Some(STARTED.elapsed())
  }
}

/// What a log entry tells of its origin.
#[derive(Clone, Debug, PartialEq)]
struct Origin {
  timestamp: Option<i64>,
  uptime: Option<Duration>,
  thread_name: Option<String>,
  context_id: Option<usize>,
  source_thread: Option<String>,
}

fn source_thread(mdc: &Mdc) -> Option<String> {
  mdc.get("sourceThread").and_then(|value| value.downcast_ref::<String>()).cloned()
}

/// Logs one `INFO` and one `TRACE` entry from a typed actor, and returns what
/// each tells of its origin.
fn logged_origins(name: &str) -> Vec<Origin> {
  let guardian = Behaviors::receive(|context: &mut dyn ActorContext<()>, _message| {
    context.log().info("info");
    context.log().trace("trace");
    Behaviors::same()
  });
  let setup = ActorSystemSetup::empty().with_setup(LoggingSettings::defaults().with_log_level(LogLevel::Debug));
  let mut system = ActorSystem::with_setup(guardian, name, Arc::new(Boundary), setup);
  let origins = Arc::new(Mutex::new(Vec::new()));
  let classic = system.classic_system_mut();
  let recorder = {
    let origins = Arc::clone(&origins);
    classic.function_ref("recorder", move |_, message| {
      if let Some(event) = message.downcast_ref::<Info>().filter(|event| event.message() == Some("info")) {
        origins.lock().unwrap().push(Origin {
          timestamp: event.timestamp(),
          uptime: event.uptime(),
          thread_name: event.thread_name().map(str::to_owned),
          context_id: event.context_id(),
          source_thread: source_thread(event.mdc()),
        });
      }
      if let Some(event) = message.downcast_ref::<TraceLogEvent>() {
        origins.lock().unwrap().push(Origin {
          timestamp: event.timestamp(),
          uptime: event.uptime(),
          thread_name: event.thread_name().map(str::to_owned),
          context_id: event.context_id(),
          source_thread: source_thread(event.mdc()),
        });
      }
    })
  };
  for class in [EventClass::of::<Info>(), EventClass::of::<TraceLogEvent>()] {
    assert!(classic.event_stream().subscribe(Some(recorder.clone()), class));
  }
  system.tell(());
  system.classic_system_mut().run_until_idle();
  let origins = origins.lock().unwrap().clone();
  origins
}

#[test]
fn an_entry_of_a_host_without_wall_clock_and_thread_name_has_the_uptime_and_the_context() {
  let origin = Origin {
    timestamp: None,
    uptime: Some(UPTIME),
    thread_name: None,
    context_id: Some(CONTEXT_ID),
    source_thread: Some(String::from("ctx-7")),
  };
  assert_eq!(logged_origins("embedded"), [origin.clone(), origin]);
}

#[test]
fn an_entry_of_a_host_with_wall_clock_and_thread_name_has_those_of_pekko_alone() {
  HAS_WALL_CLOCK_AND_THREAD_NAMES.set(true);
  let origin = Origin {
    timestamp: Some(1_000),
    uptime: None,
    thread_name: Some(String::from("main")),
    context_id: None,
    source_thread: Some(String::from("main")),
  };
  assert_eq!(logged_origins("named"), [origin.clone(), origin]);
}
