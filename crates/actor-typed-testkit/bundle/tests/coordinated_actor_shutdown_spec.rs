// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Tests reaching [`CoordinatedShutdown`] from a running typed [`ActorSystem`]
//! and from [`ActorContext::system`](fraktor_actor_typed_kernel::context::ActorContext::system)
//! (#2777), including the example from Apache Pekko v2.0.0
//! `docs/src/test/scala/docs/actor/typed/CoordinatedActorShutdownSpec.scala:29-62`.

use std::{
  any::Any,
  error::Error,
  sync::{Arc, Barrier, Mutex},
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{
  actor_system::coordinated_shutdown::{
    settings::{CoordinatedShutdownConfig, CoordinatedShutdownSettings},
    ActorSystemTerminateReason, CoordinatedShutdown, CoordinatedShutdownId,
  },
  setup::ActorSystemSetup,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::{ActorSystem, ActorSystemView},
  behavior::{Behavior, Behaviors, Signal},
  pattern::AskPattern,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, behavior_test_kit::ActorSystemStub, TestKitSettings};

enum MyActorMessage {
  Stop { reply_to: ActorRef<()> },
}

fn my_actor_behavior(events: Arc<Mutex<Vec<&'static str>>>) -> Behavior<MyActorMessage> {
  let stop_events = Arc::clone(&events);
  Behaviors::receive_with_signal(
    move |_ctx, msg: MyActorMessage| match msg {
      | MyActorMessage::Stop { reply_to } => {
        events.lock().expect("events lock").push("my-actor-stop");
        reply_to.tell(());
        Behaviors::stopped()
      },
    },
    move |_ctx, signal| {
      if matches!(signal, Signal::PostStop) {
        stop_events.lock().expect("events lock").push("my-actor-post-stop");
      }
      Behaviors::same()
    },
  )
}

#[test]
fn running_typed_system_registers_shutdown_task_that_runs_in_phase_on_terminate() {
  let mut kit = ActorTestKit::new("CoordinatedShutdownRunningTyped");
  let events = Arc::new(Mutex::new(Vec::<&'static str>::new()));

  let shutdown = CoordinatedShutdown::get(kit.system());
  let e1 = Arc::clone(&events);
  shutdown
    .add_task("before-service-unbind", "first-phase-task", move || {
      e1.lock().expect("events lock").push("before-service-unbind");
      async { Ok(()) }
    })
    .expect("add before-service-unbind task");

  let e2 = Arc::clone(&events);
  shutdown
    .add_task("service-unbind", "second-phase-task", move || {
      e2.lock().expect("events lock").push("service-unbind");
      async { Ok(()) }
    })
    .expect("add service-unbind task");

  kit.shutdown_test_kit();

  assert_eq!(*events.lock().expect("events lock"), vec!["before-service-unbind", "service-unbind"]);
  let reason: Arc<dyn Any> = shutdown.shutdown_reason().expect("shutdown reason recorded");
  assert!(reason.is::<ActorSystemTerminateReason>(), "terminated with ActorSystemTerminateReason");
}

#[test]
fn behavior_setup_registers_shutdown_task_through_context_system() {
  let events = Arc::new(Mutex::new(Vec::<&'static str>::new()));
  let setup_events = Arc::clone(&events);

  let guardian: Behavior<()> = Behaviors::setup(move |ctx| {
    let shutdown = ctx.system().coordinated_shutdown().expect("live typed system has coordinated shutdown");
    let task_events = Arc::clone(&setup_events);
    shutdown
      .add_task("before-service-unbind", "setup-task", move || {
        task_events.lock().expect("events lock").push("before-service-unbind");
        async { Ok(()) }
      })
      .expect("add task from Behaviors::setup");
    Behaviors::empty()
  });

  let mut system = ActorSystem::new(guardian, "CoordinatedShutdownSetup", Arc::new(ChannelBoundary::new()));
  system.run_until_idle();
  assert!(system.classic().has_extension(&CoordinatedShutdownId), "setup published coordinated shutdown");

  let shutdown = CoordinatedShutdown::get(&system);
  let later_events = Arc::clone(&events);
  shutdown
    .add_task("service-unbind", "after-setup-task", move || {
      later_events.lock().expect("events lock").push("service-unbind");
      async { Ok(()) }
    })
    .expect("add task in later phase");

  system.close().expect("system closes cleanly");

  assert_eq!(*events.lock().expect("events lock"), vec!["before-service-unbind", "service-unbind"]);
}

/// Ported from Apache Pekko v2.0.0
/// `docs/src/test/scala/docs/actor/typed/CoordinatedActorShutdownSpec.scala:29-62`.
#[test]
fn pekko_doc_example_stops_child_actor_in_before_service_unbind_phase() {
  let events = Arc::new(Mutex::new(Vec::<&'static str>::new()));
  let child_events = Arc::clone(&events);
  let task_events = Arc::clone(&events);
  let timeout = TestKitSettings::new().dilated(Duration::from_secs(5));

  let root: Behavior<()> = Behaviors::setup(move |context| {
    let system = context.system().as_typed_system().expect("live typed system");
    let my_actor = context.spawn(my_actor_behavior(Arc::clone(&child_events)), "my-actor");
    let scheduler = system.scheduler();
    let done_events = Arc::clone(&task_events);
    CoordinatedShutdown::get(system.as_ref())
      .add_task("before-service-unbind", "someTaskName", move || {
        let ask = AskPattern::ask(&my_actor, timeout, scheduler.as_ref(), |reply_to| MyActorMessage::Stop { reply_to });
        async move {
          ask.await.map_err(|err| Box::new(err) as Box<dyn Error + Send + Sync>)?;
          done_events.lock().expect("events lock").push("task-done");
          Ok(())
        }
      })
      .expect("register someTaskName");
    Behaviors::empty()
  });

  let mut system = ActorSystem::new(root, "CoordinatedActorShutdownSpec", Arc::new(ChannelBoundary::new()));
  system.run_until_idle();

  let phase_events = Arc::clone(&events);
  CoordinatedShutdown::get(&system)
    .add_task("service-unbind", "after-child-stop", move || {
      phase_events.lock().expect("events lock").push("service-unbind");
      async { Ok(()) }
    })
    .expect("register service-unbind marker");

  system.close().expect("system terminates cleanly");

  let recorded = events.lock().expect("events lock");
  assert!(recorded.contains(&"my-actor-stop"), "my-actor received Stop: {recorded:?}");
  assert!(recorded.contains(&"my-actor-post-stop"), "my-actor stopped: {recorded:?}");
  let stop_idx = recorded.iter().position(|entry| *entry == "my-actor-stop").expect("my-actor-stop index");
  let done_idx = recorded.iter().position(|entry| *entry == "task-done").expect("task-done index");
  let next_phase_idx = recorded.iter().position(|entry| *entry == "service-unbind").expect("service-unbind index");
  assert!(stop_idx < done_idx, "Stop handled before task completed: {recorded:?}");
  assert!(done_idx < next_phase_idx, "before-service-unbind completed before service-unbind: {recorded:?}");
}

#[test]
fn concurrent_callers_receive_the_same_coordinated_shutdown_instance() {
  let mut system =
    ActorSystem::new(Behaviors::empty::<()>(), "CoordinatedShutdownConcurrent", Arc::new(ChannelBoundary::new()));
  assert!(!system.classic().has_extension(&CoordinatedShutdownId), "not created before first request");

  let thread_count = 4;
  let barrier = Arc::new(Barrier::new(thread_count));
  let results = thread::scope(|scope| {
    let mut handles = Vec::with_capacity(thread_count);
    for idx in 0..thread_count {
      let sys = &system;
      let barrier = Arc::clone(&barrier);
      handles.push(scope.spawn(move || {
        barrier.wait();
        if idx % 2 == 0 {
          CoordinatedShutdown::get(sys)
        } else {
          CoordinatedShutdown::try_get(sys).expect("try_get succeeds")
        }
      }));
    }
    handles.into_iter().map(|handle| handle.join().expect("caller thread succeeded")).collect::<Vec<_>>()
  });

  let first = &results[0];
  for other in &results[1..] {
    assert!(Arc::ptr_eq(first, other), "all concurrent callers receive the same CoordinatedShutdown instance");
  }
  let looked_up = system.classic().extension(&CoordinatedShutdownId).expect("registered in classic extension registry");
  assert!(Arc::ptr_eq(first, &looked_up), "matches classic extension lookup");

  let ran = Arc::new(Mutex::new(Vec::<usize>::new()));
  for (idx, shutdown) in results.iter().enumerate() {
    let ran = Arc::clone(&ran);
    shutdown
      .add_task("before-service-unbind", &format!("task-{idx}"), move || {
        ran.lock().expect("ran lock").push(idx);
        async { Ok(()) }
      })
      .expect("add task through shared instance");
  }

  system.close().expect("system closes cleanly");

  let mut completed = ran.lock().expect("ran lock").clone();
  completed.sort_unstable();
  assert_eq!(completed, (0..thread_count).collect::<Vec<_>>());
}

#[test]
fn system_that_never_requests_coordinated_shutdown_is_unchanged() {
  let mut default_system =
    ActorSystem::new(Behaviors::empty::<()>(), "CoordinatedShutdownUnusedDefault", Arc::new(ChannelBoundary::new()));
  default_system.run_until_idle();
  assert!(
    !default_system.classic().has_extension(&CoordinatedShutdownId),
    "running typed system does not eagerly create CoordinatedShutdown"
  );
  default_system.close().expect("default system closes");

  let config =
    CoordinatedShutdownConfig { run_by_actor_system_terminate: false, ..CoordinatedShutdownConfig::default() };
  let setup = ActorSystemSetup::empty()
    .with_setup(CoordinatedShutdownSettings::try_from(config).expect("valid coordinated shutdown config"));
  let mut direct_system = ActorSystem::with_setup(
    Behaviors::empty::<()>(),
    "CoordinatedShutdownUnusedDirect",
    Arc::new(ChannelBoundary::new()),
    setup,
  );
  direct_system.run_until_idle();
  assert!(!direct_system.classic().has_extension(&CoordinatedShutdownId), "not created before close");
  direct_system.close().expect("direct system closes");
  assert!(
    !direct_system.classic().has_extension(&CoordinatedShutdownId),
    "not created after close when run_by_actor_system_terminate is false"
  );
}

#[test]
fn stub_system_view_returns_none_for_coordinated_shutdown() {
  let stub = ActorSystemStub::default();
  assert!(stub.coordinated_shutdown().is_none());
}
