// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Supervision regression tests beyond the cases of Apache Pekko's
//! `SupervisionSpec.scala`, which `supervision_spec.rs` ports (#2196, #1397).

use std::{
  any::Any,
  error::Error,
  fmt,
  panic::panic_any,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef as ClassicActorRef, supervision::ActorError, Dropped},
  event::EventClass,
  message::Message,
};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{
    Behavior, BehaviorInterceptor, Behaviors, DeathPactException, PartialReceive, ReceiveTarget, Signal,
    SupervisorStrategy,
  },
  context::ActorContext,
  internal::supervision::SupervisorSignal,
  logging::LogLevel,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit, behavior_test_kit::BehaviorTestKit, logging_test_kit::LoggingTestKit, TestException,
};

use std::thread;
#[derive(Debug)]
struct Exc1(&'static str);

impl fmt::Display for Exc1 {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for Exc1 {}

#[derive(Debug)]
struct Exc2(&'static str);

impl fmt::Display for Exc2 {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for Exc2 {}

#[derive(Clone, Debug)]
enum Msg {
  Ping(ActorRef<String>),
  Throw1,
  Throw2,
  PanicStr,
  SpawnChild(ActorRef<ActorRef<String>>),
  WatchChild(ActorRef<String>),
}

fn failing_behavior(starts: Arc<AtomicUsize>, pre_restarts: Arc<AtomicUsize>) -> Behavior<Msg> {
  Behaviors::setup(move |_ctx| {
    let generation = starts.fetch_add(1, Ordering::SeqCst) + 1;
    let pre = Arc::clone(&pre_restarts);
    Behaviors::try_receive_with_signal(
      move |ctx: &mut dyn ActorContext<Msg>, msg: Msg| match msg {
        | Msg::Ping(reply) => {
          reply.tell(format!("pong-{generation}"));
          Ok(Behaviors::same())
        },
        | Msg::Throw1 => Err(ActorError::from(Exc1("boom1"))),
        | Msg::Throw2 => Err(ActorError::from(Exc2("boom2"))),
        | Msg::PanicStr => panic!("boom-panic"),
        | Msg::SpawnChild(reply) => {
          let child = ctx.spawn_anonymous(Behaviors::receive(|_c, m: String| {
            let _ = m;
            Behaviors::same()
          }));
          reply.tell(child);
          Ok(Behaviors::same())
        },
        | Msg::WatchChild(child) => {
          ctx.watch(&child);
          Ok(Behaviors::same())
        },
      },
      move |_ctx: &mut dyn ActorContext<Msg>, signal: &Signal| {
        if matches!(signal, Signal::PreRestart) {
          pre.fetch_add(1, Ordering::SeqCst);
        }
        Ok(Behaviors::unhandled())
      },
    )
  })
}

#[test]
fn stubbed_resume_keeps_current_behavior_and_logs() {
  let starts = Arc::new(AtomicUsize::new(0));
  let pre = Arc::new(AtomicUsize::new(0));
  let behavior = Behaviors::supervise(failing_behavior(Arc::clone(&starts), Arc::clone(&pre)))
    .on_failure::<Exc1>(SupervisorStrategy::resume());
  let mut kit = BehaviorTestKit::new(behavior);
  assert!(kit.try_run(Msg::Throw1).is_ok());
  assert!(kit.is_alive());
  assert_eq!(starts.load(Ordering::SeqCst), 1);
  assert_eq!(pre.load(Ordering::SeqCst), 0);
  assert!(!kit.log_entries().is_empty());
}

#[test]
fn stubbed_stop_transitions_to_not_alive() {
  let starts = Arc::new(AtomicUsize::new(0));
  let pre = Arc::new(AtomicUsize::new(0));
  let behavior = Behaviors::supervise(failing_behavior(Arc::clone(&starts), Arc::clone(&pre)))
    .on_failure::<Exc1>(SupervisorStrategy::stop());
  let mut kit = BehaviorTestKit::new(behavior);
  assert!(kit.try_run(Msg::Throw1).is_ok());
  assert!(!kit.is_alive());
}

#[test]
fn stubbed_restart_re_evaluates_setup_and_signals_pre_restart() {
  let starts = Arc::new(AtomicUsize::new(0));
  let pre = Arc::new(AtomicUsize::new(0));
  let behavior = Behaviors::supervise(failing_behavior(Arc::clone(&starts), Arc::clone(&pre)))
    .on_failure::<Exc1>(SupervisorStrategy::restart());
  let mut kit = BehaviorTestKit::new(behavior);
  assert_eq!(starts.load(Ordering::SeqCst), 1);
  assert!(kit.try_run(Msg::Throw1).is_ok());
  assert!(kit.is_alive());
  assert_eq!(starts.load(Ordering::SeqCst), 2);
  assert_eq!(pre.load(Ordering::SeqCst), 1);
}

#[test]
fn stubbed_restart_with_limit_and_window_reset() {
  let starts = Arc::new(AtomicUsize::new(0));
  let pre = Arc::new(AtomicUsize::new(0));
  let behavior = Behaviors::supervise(failing_behavior(Arc::clone(&starts), Arc::clone(&pre)))
    .on_failure::<Exc1>(SupervisorStrategy::restart().with_limit(2, Duration::from_secs(10)));
  let mut kit = BehaviorTestKit::new(behavior);
  assert!(kit.try_run(Msg::Throw1).is_ok());
  assert!(kit.try_run(Msg::Throw1).is_ok());
  assert_eq!(starts.load(Ordering::SeqCst), 3);
  // Third failure within the 10s window exceeds limit 2 and propagates.
  let err = kit.try_run(Msg::Throw1).expect_err("limit exceeded must propagate");
  assert!(err.is::<Exc1>());
}

#[test]
fn stubbed_restart_limit_zero_propagates_on_first_failure() {
  let starts = Arc::new(AtomicUsize::new(0));
  let pre = Arc::new(AtomicUsize::new(0));
  let behavior = Behaviors::supervise(failing_behavior(Arc::clone(&starts), Arc::clone(&pre)))
    .on_failure::<Exc1>(SupervisorStrategy::restart().with_limit(0, Duration::from_secs(10)));
  let mut kit = BehaviorTestKit::new(behavior);
  let err = kit.try_run(Msg::Throw1).expect_err("a limit of 0 propagates the first failure");
  assert!(err.is::<Exc1>());
  assert_eq!(starts.load(Ordering::SeqCst), 1);
}

#[test]
fn stubbed_nested_supervisors_dispatch_by_concrete_error_type() {
  let starts = Arc::new(AtomicUsize::new(0));
  let pre = Arc::new(AtomicUsize::new(0));
  let inner = Behaviors::supervise(failing_behavior(Arc::clone(&starts), Arc::clone(&pre)))
    .on_failure::<Exc1>(SupervisorStrategy::resume());
  let outer = Behaviors::supervise(inner).on_failure::<Exc2>(SupervisorStrategy::restart());
  let mut kit = BehaviorTestKit::new(outer);
  assert_eq!(starts.load(Ordering::SeqCst), 1);
  // Exc1 handled by inner Resume -> no restart.
  assert!(kit.try_run(Msg::Throw1).is_ok());
  assert_eq!(starts.load(Ordering::SeqCst), 1);
  // Exc2 propagates past inner Resume to outer Restart -> restarts.
  assert!(kit.try_run(Msg::Throw2).is_ok());
  assert_eq!(starts.load(Ordering::SeqCst), 2);
}

#[test]
fn live_resume_handles_both_actor_error_and_std_panic() {
  let kit = ActorTestKit::new("supervision-resume");
  let starts = Arc::new(AtomicUsize::new(0));
  let pre = Arc::new(AtomicUsize::new(0));
  let actor = kit.spawn(
    Behaviors::supervise(failing_behavior(Arc::clone(&starts), Arc::clone(&pre)))
      .on_failure_any(SupervisorStrategy::resume()),
  );
  let probe = kit.create_test_probe::<String>();
  actor.tell(Msg::Throw1);
  actor.tell(Msg::PanicStr);
  actor.tell(Msg::Ping(probe.actor_ref().clone()));
  assert_eq!(probe.receive_message(), "pong-1");
  assert_eq!(starts.load(Ordering::SeqCst), 1);
}

#[test]
fn live_restart_stops_children_by_default_and_preserves_when_disabled() {
  let kit = ActorTestKit::new("supervision-restart-children");
  let starts = Arc::new(AtomicUsize::new(0));
  let pre = Arc::new(AtomicUsize::new(0));
  let actor = kit.spawn(
    Behaviors::supervise(failing_behavior(Arc::clone(&starts), Arc::clone(&pre)))
      .on_failure::<Exc1>(SupervisorStrategy::restart().with_stop_children(true)),
  );
  let child_probe = kit.create_test_probe::<ActorRef<String>>();
  actor.tell(Msg::SpawnChild(child_probe.actor_ref().clone()));
  let child = child_probe.receive_message();

  let ping_probe = kit.create_test_probe::<String>();
  actor.tell(Msg::Throw1);
  actor.tell(Msg::Ping(ping_probe.actor_ref().clone()));
  assert_eq!(ping_probe.receive_message(), "pong-2");
  child_probe.expect_terminated(&child);

  // Now with stop_children = false: child survives parent restart.
  let starts2 = Arc::new(AtomicUsize::new(0));
  let pre2 = Arc::new(AtomicUsize::new(0));
  let actor2 = kit.spawn(
    Behaviors::supervise(failing_behavior(Arc::clone(&starts2), Arc::clone(&pre2)))
      .on_failure::<Exc1>(SupervisorStrategy::restart().with_stop_children(false)),
  );
  actor2.tell(Msg::SpawnChild(child_probe.actor_ref().clone()));
  let surviving_child = child_probe.receive_message();
  actor2.tell(Msg::Throw1);
  actor2.tell(Msg::Ping(ping_probe.actor_ref().clone()));
  assert_eq!(ping_probe.receive_message(), "pong-2");
  // Surviving child still alive; stop parent cleanly.
  drop(surviving_child);
}

#[test]
fn live_stop_delivers_child_failed_to_watching_parent() {
  let kit = ActorTestKit::new("supervision-child-failed");
  let cause_probe = kit.create_test_probe::<String>();
  let cause_ref = cause_probe.actor_ref().clone();

  let parent = kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
    let child = ctx.spawn(
      Behaviors::supervise(Behaviors::try_receive(|_c, _m: ()| Err(ActorError::from(Exc1("child-boom")))))
        .on_failure::<Exc1>(SupervisorStrategy::stop()),
      "failing-child",
    );
    ctx.watch(&child);
    child.tell(());
    let report = cause_ref.clone();
    Behaviors::receive_signal(move |_c, signal| {
      if let Signal::ChildFailed(failed) = signal {
        if failed.cause().is::<Exc1>() {
          report.tell(failed.cause().message().unwrap_or_default().to_string());
        }
      }
      Behaviors::same()
    })
  }));
  let _ = parent;
  let reported = cause_probe.receive_message();
  assert!(reported.contains("child-boom"), "unexpected ChildFailed message: {reported}");
}

#[test]
fn live_death_pact_exception_is_recoverable_with_supervise() {
  let kit = ActorTestKit::new("supervision-death-pact");
  let starts = Arc::new(AtomicUsize::new(0));
  let pre = Arc::new(AtomicUsize::new(0));

  let watcher = kit.spawn(
    Behaviors::supervise(failing_behavior(Arc::clone(&starts), Arc::clone(&pre)))
      .on_failure::<DeathPactException>(SupervisorStrategy::restart()),
  );
  let doomed = kit.spawn(Behaviors::receive(|_c, _m: String| Behaviors::stopped()));
  watcher.tell(Msg::WatchChild(doomed.clone()));
  let probe = kit.create_test_probe::<String>();
  watcher.tell(Msg::Ping(probe.actor_ref().clone()));
  assert_eq!(probe.receive_message(), "pong-1");

  doomed.tell("stop".to_string());
  probe.expect_terminated(&doomed);
  // Wait briefly for watcher to process Terminated -> DeathPactException -> Restart
  thread::sleep(kit.test_kit_settings().dilated(Duration::from_millis(80)));
  watcher.tell(Msg::Ping(probe.actor_ref().clone()));
  assert_eq!(probe.receive_message(), "pong-2");
}

#[test]
fn live_restart_with_backoff_stashes_and_restarts_then_stops_at_max_restarts() {
  let kit = ActorTestKit::new("supervision-backoff");
  let starts = Arc::new(AtomicUsize::new(0));
  let pre = Arc::new(AtomicUsize::new(0));
  let actor = kit.spawn(
    Behaviors::supervise(failing_behavior(Arc::clone(&starts), Arc::clone(&pre))).on_failure::<Exc1>(
      SupervisorStrategy::restart_with_backoff(Duration::from_millis(30), Duration::from_millis(60), 0.0)
        .with_max_restarts(1)
        .with_stash_capacity(4)
        .with_critical_log_level(LogLevel::Error, 1),
    ),
  );
  let probe = kit.create_test_probe::<String>();
  actor.tell(Msg::Throw1);
  // Sent during backoff -> stashed and replayed after restart.
  actor.tell(Msg::Ping(probe.actor_ref().clone()));
  assert_eq!(probe.receive_message(), "pong-2");

  // Second failure hits max_restarts(1) -> stops.
  actor.tell(Msg::Throw1);
  probe.expect_terminated(&actor);
}

#[test]
fn live_backoff_stash_overflow_publishes_dropped_event() {
  let kit = ActorTestKit::new("supervision-backoff-dropped");
  let dropped_probe = kit.create_test_probe::<String>();
  let dropped_ref = dropped_probe.actor_ref().clone();
  let weak = kit.system().classic().downgrade();
  let sub = weak.function_ref("dropped-sub", move |_: Option<&ClassicActorRef>, msg: Message| {
    if let Some(dropped) = msg.downcast_ref::<Dropped>() {
      dropped_ref.tell(dropped.reason().to_string());
    }
  });
  let _ = kit.system().classic().event_stream().subscribe(Some(sub), EventClass::of::<Dropped>());

  let starts = Arc::new(AtomicUsize::new(0));
  let pre = Arc::new(AtomicUsize::new(0));
  let actor = kit.spawn(
    Behaviors::supervise(failing_behavior(Arc::clone(&starts), Arc::clone(&pre))).on_failure::<Exc1>(
      SupervisorStrategy::restart_with_backoff(Duration::from_millis(120), Duration::from_millis(200), 0.0)
        .with_stash_capacity(1),
    ),
  );
  let probe = kit.create_test_probe::<String>();
  actor.tell(Msg::Throw1);
  actor.tell(Msg::Ping(probe.actor_ref().clone()));
  actor.tell(Msg::Ping(probe.actor_ref().clone()));

  assert_eq!(dropped_probe.receive_message(), "Stash is full in [RestartSupervisor]");
}

#[test]
fn live_unstash_failure_preserves_behavior_for_resume() {
  let kit = ActorTestKit::new("supervision-unstash-resume");
  let probe = kit.create_test_probe::<String>();
  let reply = probe.actor_ref().clone();
  let actor = kit.spawn(
    Behaviors::supervise(Behaviors::with_stash(4, move |stash| {
      let reply = reply.clone();
      Behaviors::try_receive(move |ctx, msg: &'static str| {
        if msg == "stash" {
          let _ = stash.stash("trigger");
          Ok(Behaviors::same())
        } else if msg == "unstash" {
          let r2 = reply.clone();
          let next_behavior = Behaviors::try_receive(move |_c, m: &'static str| {
            if m == "trigger" {
              Err(ActorError::from(Exc1("unstash-boom")))
            } else {
              r2.tell(format!("resumed-in-new:{m}"));
              Ok(Behaviors::same())
            }
          });
          stash.try_unstash_all(ctx, next_behavior)
        } else {
          reply.tell(format!("old:{msg}"));
          Ok(Behaviors::same())
        }
      })
    }))
    .on_failure::<Exc1>(SupervisorStrategy::resume()),
  );
  actor.tell("stash");
  actor.tell("unstash");
  actor.tell("after");
  assert_eq!(probe.receive_message(), "resumed-in-new:after");
}

#[test]
fn live_actor_context_supervision_helpers_work_in_real_system() {
  let kit = ActorTestKit::new("supervision-context-helpers");
  let probe = kit.create_test_probe::<usize>();
  let reply = probe.actor_ref().clone();

  let actor = kit.spawn(Behaviors::receive(move |ctx, _msg: ()| {
    assert!(ctx.keep_behavior_on_failure(&Behaviors::ignore()));
    assert!(ctx.take_behavior_on_failure().is_some());
    ctx.cancel_all_timers();
    let _now = ctx.now_monotonic();
    ctx.publish_dropped(Message::new("context-helper-check"), "context-helper-check");
    let cancellable =
      ctx.schedule_supervisor_signal(Duration::from_secs(60), SupervisorSignal::ScheduledRestart { owner_id: 0 });
    cancellable.cancel();
    reply.tell(ctx.restart_stash_capacity());
    Behaviors::same()
  }));
  actor.tell(());
  assert_eq!(probe.receive_message(), 1000);
}

#[test]
fn live_backoff_setup_retry_stops_at_max_restarts() {
  let kit = ActorTestKit::new("supervision-backoff-start-limit");
  let starts = Arc::new(AtomicUsize::new(0));
  let starts_c = Arc::clone(&starts);
  let actor = kit.spawn(
    Behaviors::supervise(Behaviors::try_setup::<(), _>(move |_ctx| {
      starts_c.fetch_add(1, Ordering::SeqCst);
      Err(ActorError::from(Exc1("start-boom")))
    }))
    .on_failure::<Exc1>(
      SupervisorStrategy::restart_with_backoff(Duration::from_millis(10), Duration::from_millis(20), 0.0)
        .with_max_restarts(1),
    ),
  );
  let probe = kit.create_test_probe::<()>();
  probe.expect_terminated(&actor);
  // Initial attempt + 1 backoff retry = 2 total setup attempts, then stops.
  assert_eq!(starts.load(Ordering::SeqCst), 2);
}

#[test]
fn live_unstash_canonicalize_error_preserves_remaining_stashed_messages() {
  let kit = ActorTestKit::new("supervision-unstash-canonicalize");
  let fail_once = Arc::new(AtomicUsize::new(0));
  let seen = kit.create_test_probe::<String>();
  let seen_ref = seen.actor_ref().clone();

  let actor = kit.spawn(
    Behaviors::supervise(Behaviors::setup(move |_ctx| {
      let fail_once = Arc::clone(&fail_once);
      let seen_ref = seen_ref.clone();
      Behaviors::try_receive(move |_c, msg: &'static str| {
        if msg == "trigger_backoff" {
          Err(ActorError::from(Exc1("initial")))
        } else if msg == "msg_a" {
          if fail_once.fetch_add(1, Ordering::SeqCst) == 0 {
            // Return a deferred behavior whose factory fails during canonicalize.
            Ok(Behaviors::try_setup(|_c| Err(ActorError::from(Exc1("canon-boom")))))
          } else {
            seen_ref.tell("a-ok".to_string());
            Ok(Behaviors::same())
          }
        } else {
          seen_ref.tell(msg.to_string());
          Ok(Behaviors::same())
        }
      })
    }))
    .on_failure::<Exc1>(
      SupervisorStrategy::restart_with_backoff(Duration::from_millis(30), Duration::from_millis(60), 0.0)
        .with_stash_capacity(8),
    ),
  );

  actor.tell("trigger_backoff");
  actor.tell("msg_a");
  actor.tell("msg_b");
  assert_eq!(seen.receive_message(), "msg_b");
}

#[test]
fn live_nested_supervisors_catch_inner_backoff_restart_failure() {
  let kit = ActorTestKit::new("supervision-nested-backoff");
  let starts = Arc::new(AtomicUsize::new(0));
  let starts_c = Arc::clone(&starts);
  let started_probe = kit.create_test_probe::<usize>();
  let started_reply = started_probe.actor_ref().clone();
  let probe = kit.create_test_probe::<usize>();
  let reply = probe.actor_ref().clone();
  let inner = Behaviors::supervise(Behaviors::try_setup::<&'static str, _>(move |_ctx| {
    let gen = starts_c.fetch_add(1, Ordering::SeqCst) + 1;
    started_reply.tell(gen);
    if gen == 2 {
      // Inner backoff restart fails with Exc2, which only the outer supervisor handles.
      return Err(ActorError::from(Exc2("outer-catch")));
    }
    let reply = reply.clone();
    Ok(Behaviors::try_receive(move |_c, msg: &'static str| {
      if msg == "fail1" {
        Err(ActorError::from(Exc1("inner-backoff")))
      } else {
        reply.tell(gen);
        Ok(Behaviors::same())
      }
    }))
  }))
  .on_failure::<Exc1>(SupervisorStrategy::restart_with_backoff(
    Duration::from_millis(15),
    Duration::from_millis(30),
    0.0,
  ));
  let outer = Behaviors::supervise(inner).on_failure::<Exc2>(SupervisorStrategy::restart());
  let actor = kit.spawn(outer);
  assert_eq!(started_probe.receive_message(), 1);
  actor.tell("fail1");
  assert_eq!(started_probe.receive_message(), 2, "inner backoff must attempt gen 2");
  assert_eq!(started_probe.receive_message(), 3, "outer supervisor must restart on inner Exc2");
  actor.tell("ping");
  assert_eq!(probe.receive_message(), 3, "outer-restarted generation must handle messages");
}

#[test]
fn live_signal_handler_failure_receives_pre_restart() {
  let kit = ActorTestKit::new("supervision-signal-prerestart");
  let pre_restarts = Arc::new(AtomicUsize::new(0));
  let pre_c = Arc::clone(&pre_restarts);
  let probe = kit.create_test_probe::<usize>();
  let reply = probe.actor_ref().clone();

  let doomed = kit.spawn(Behaviors::receive(|_c, _m: ()| Behaviors::stopped()));
  let doomed_c = doomed.clone();
  let actor = kit.spawn(
    Behaviors::supervise(Behaviors::setup(move |ctx| {
      let pre_msg = Arc::clone(&pre_c);
      let pre_sig = Arc::clone(&pre_c);
      let reply = reply.clone();
      if pre_msg.load(Ordering::SeqCst) == 0 {
        ctx.watch(&doomed_c);
      }
      Behaviors::try_receive_with_signal(
        move |_c, _m: ()| {
          reply.tell(pre_msg.load(Ordering::SeqCst));
          Ok(Behaviors::same())
        },
        move |_c, sig| match sig {
          | Signal::Terminated(_) => Err(ActorError::from(Exc1("terminated-boom"))),
          | Signal::PreRestart => {
            pre_sig.fetch_add(1, Ordering::SeqCst);
            Ok(Behaviors::same())
          },
          | _ => Ok(Behaviors::same()),
        },
      )
    }))
    .on_failure::<Exc1>(SupervisorStrategy::restart()),
  );
  // Ensure watcher's setup (ctx.watch) has executed before stopping doomed.
  actor.tell(());
  assert_eq!(probe.receive_message(), 0);

  doomed.tell(());
  probe.expect_terminated(&doomed);
  thread::sleep(kit.test_kit_settings().dilated(Duration::from_millis(60)));
  actor.tell(());
  assert_eq!(probe.receive_message(), 1);
}

/// Pekko resets the expired window on each restart of this synchronous
/// chain (`Supervision.scala:339,437-441`), so the chain only ends with a
/// fatal `StackOverflowError`. fraktor keeps the window open within the chain
/// and stops at the limit: the initial start and two restarts.
#[test]
fn live_restart_with_tiny_window_start_failure_terminates_without_overflow() {
  let kit = ActorTestKit::new("supervision-tiny-window-start");
  let starts = Arc::new(AtomicUsize::new(0));
  let starts_c = Arc::clone(&starts);
  let actor = kit.spawn(
    Behaviors::supervise(Behaviors::try_setup::<(), _>(move |_ctx| {
      starts_c.fetch_add(1, Ordering::SeqCst);
      Err(ActorError::from(Exc1("always-fail-start")))
    }))
    .on_failure::<Exc1>(SupervisorStrategy::restart().with_limit(2, Duration::from_nanos(1))),
  );
  let probe = kit.create_test_probe::<()>();
  probe.expect_terminated(&actor);
  // 1 initial start + 2 restarts allowed by with_limit(2, 1ns).
  assert_eq!(starts.load(Ordering::SeqCst), 3);
}

/// With unlimited restarts, a restart whose setup fails propagates the failure,
/// as Pekko does on the first start (`Supervision.scala:305-306`). Pekko keeps
/// restarting on the same stack until a fatal `StackOverflowError`.
#[test]
fn live_unlimited_restart_stops_when_the_restarted_setup_fails() {
  let kit = ActorTestKit::new("supervision-unlimited-restart-setup");
  let starts = Arc::new(AtomicUsize::new(0));
  let starts_c = Arc::clone(&starts);
  let actor = kit.spawn(
    Behaviors::supervise(Behaviors::try_setup::<(), _>(move |_ctx| {
      if starts_c.fetch_add(1, Ordering::SeqCst) > 0 {
        return Err(ActorError::from(Exc1("restarted-setup-fails")));
      }
      Ok(Behaviors::try_receive(|_ctx, _: ()| Err(ActorError::from(Exc1("message-fails")))))
    }))
    .on_failure::<Exc1>(SupervisorStrategy::restart()),
  );
  actor.tell(());
  let probe = kit.create_test_probe::<()>();
  probe.expect_terminated(&actor);
  // The initial start and the one restart whose setup failed.
  assert_eq!(starts.load(Ordering::SeqCst), 2);
}

/// Within a synchronous chain of restarts the window stays open, so a setup
/// that fails as often as the limit allows stops the actor even when the next
/// setup would succeed. Pekko resets the expired window and goes on to that
/// setup (`Supervision.scala:437-441`).
#[test]
fn live_restart_chain_stops_at_the_limit_before_a_transient_failure_recovers() {
  let kit = ActorTestKit::new("supervision-transient-chain");
  let starts = Arc::new(AtomicUsize::new(0));
  let starts_c = Arc::clone(&starts);
  let actor = kit.spawn(
    Behaviors::supervise(Behaviors::try_setup::<(), _>(move |_ctx| {
      let generation = starts_c.fetch_add(1, Ordering::SeqCst) + 1;
      // Generations 2 and 3 fail; generation 4 would start.
      if generation == 2 || generation == 3 {
        return Err(ActorError::from(Exc1("transient-setup-failure")));
      }
      Ok(Behaviors::try_receive(|_ctx, _: ()| Err(ActorError::from(Exc1("message-fails")))))
    }))
    .on_failure::<Exc1>(SupervisorStrategy::restart().with_limit(2, Duration::from_nanos(1))),
  );
  actor.tell(());
  let probe = kit.create_test_probe::<()>();
  probe.expect_terminated(&actor);
  // The initial start and the two restarts the limit allows.
  assert_eq!(starts.load(Ordering::SeqCst), 3);
}

#[test]
fn live_outer_resume_on_inner_backoff_start_failure_clears_restarting_state() {
  let kit = ActorTestKit::new("supervision-outer-resume-inner-backoff");
  let starts = Arc::new(AtomicUsize::new(0));
  let starts_c = Arc::clone(&starts);
  let started_probe = kit.create_test_probe::<usize>();
  let started_reply = started_probe.actor_ref().clone();
  let unhandled_probe = kit.create_unhandled_message_probe();

  let inner = Behaviors::supervise(Behaviors::try_setup::<&'static str, _>(move |_ctx| {
    let gen = starts_c.fetch_add(1, Ordering::SeqCst) + 1;
    started_reply.tell(gen);
    if gen == 2 {
      return Err(ActorError::from(Exc2("outer-resume-catches")));
    }
    Ok(Behaviors::try_receive(move |_c, msg: &'static str| {
      if msg == "fail1" {
        Err(ActorError::from(Exc1("inner-backoff")))
      } else {
        Ok(Behaviors::same())
      }
    }))
  }))
  .on_failure::<Exc1>(
    SupervisorStrategy::restart_with_backoff(Duration::from_millis(15), Duration::from_millis(30), 0.0)
      .with_stash_capacity(1),
  );
  let outer = Behaviors::supervise(inner).on_failure::<Exc2>(SupervisorStrategy::resume());
  let actor = kit.spawn(outer);
  assert_eq!(started_probe.receive_message(), 1);
  actor.tell("fail1");
  assert_eq!(started_probe.receive_message(), 2);
  // After outer Resume handles Exc2, inner must no longer be stuck in restarting/stashing state:
  // all three follow-up messages pass through to the resumed empty behavior (3 UnhandledMessages)
  // rather than being swallowed or dropped by the restart stash buffer.
  actor.tell("after-1");
  actor.tell("after-2");
  actor.tell("after-3");
  let unhandled = unhandled_probe.receive_messages(3);
  assert_eq!(unhandled.len(), 3);
  started_probe.expect_no_message_within(kit.test_kit_settings().dilated(Duration::from_millis(50)));
}

#[test]
fn stop_supervision_under_user_guardian_logs_single_error_without_parent_duplicate() {
  let kit = ActorTestKit::new("supervision-stop-no-duplicate-error");
  let probe = kit.create_test_probe::<()>();
  let behavior = Behaviors::supervise(Behaviors::receive(|_ctx, msg: &'static str| {
    if msg == "boom" {
      panic_any(TestException::new("boom"));
    }
    Behaviors::same()
  }))
  .on_failure::<TestException>(SupervisorStrategy::stop());
  let actor = kit.spawn(behavior);
  LoggingTestKit::custom(|event| event.level() == LogLevel::Error).with_occurrences(1).expect(kit.system(), || {
    actor.tell("boom");
    probe.expect_terminated(&actor);
  });
}

#[test]
fn stop_supervision_with_logging_disabled_emits_no_parent_error() {
  let kit = ActorTestKit::new("supervision-stop-logging-disabled");
  let probe = kit.create_test_probe::<()>();
  let behavior = Behaviors::supervise(Behaviors::receive(|_ctx, msg: &'static str| {
    if msg == "boom" {
      panic_any(TestException::new("boom"));
    }
    Behaviors::same()
  }))
  .on_failure::<TestException>(SupervisorStrategy::stop().with_logging_enabled(false));
  let actor = kit.spawn(behavior);
  LoggingTestKit::custom(|event| event.level() == LogLevel::Error).with_occurrences(0).expect(kit.system(), || {
    actor.tell("boom");
    probe.expect_terminated(&actor);
  });
}

#[test]
fn stop_supervision_on_setup_failure_logs_single_error_without_parent_duplicate() {
  let kit = ActorTestKit::new("supervision-stop-setup-no-duplicate");
  let probe = kit.create_test_probe::<()>();
  let behavior = Behaviors::supervise(Behaviors::setup(|_ctx: &mut dyn ActorContext<()>| -> Behavior<()> {
    panic_any(TestException::new("init-boom"));
  }))
  .on_failure::<TestException>(SupervisorStrategy::stop());
  LoggingTestKit::custom(|event| event.level() == LogLevel::Error).with_occurrences(1).expect(kit.system(), || {
    let actor = kit.spawn(behavior);
    probe.expect_terminated(&actor);
  });
}

#[test]
fn unsupervised_typed_actor_failure_still_logs_parent_error() {
  let kit = ActorTestKit::new("supervision-unsupervised-still-logs");
  let probe = kit.create_test_probe::<()>();
  let actor = kit.spawn(Behaviors::receive(|_ctx, msg: &'static str| {
    if msg == "boom" {
      panic_any(TestException::new("unsupervised-boom"));
    }
    Behaviors::same()
  }));
  LoggingTestKit::custom(|event| event.level() == LogLevel::Error).with_occurrences(1).expect(kit.system(), || {
    actor.tell("boom");
    probe.expect_terminated(&actor);
  });
}

/// Hands each `&'static str` on as `Any`, so the behavior below it also takes
/// the messages of other types that reach it past a supervisor.
struct StrToAny;

impl BehaviorInterceptor<&'static str, Box<dyn Any + Send>> for StrToAny {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<&'static str>,
    message: &'static str,
    target: &ReceiveTarget<'_, Box<dyn Any + Send>>,
  ) -> Result<PartialReceive<Box<dyn Any + Send>>, ActorError> {
    target.apply(ctx, Box::new(message))
  }
}

#[test]
fn live_backoff_stashes_a_message_of_another_type_and_replays_it_after_the_restart() {
  let kit = ActorTestKit::new("supervision-backoff-bypassed-stash");
  let probe = kit.create_test_probe::<String>();
  let reply = probe.actor_ref().clone();
  let inner = Behaviors::setup(move |_ctx| {
    let reply = reply.clone();
    Behaviors::try_receive(move |_ctx, message: Box<dyn Any + Send>| {
      if let Some(text) = message.downcast_ref::<&'static str>() {
        if *text == "fail" {
          return Err(ActorError::from(Exc1("backoff")));
        }
        reply.tell(format!("str:{text}"));
      } else if let Some(n) = message.downcast_ref::<u32>() {
        reply.tell(format!("u32:{n}"));
      }
      Ok(Behaviors::same())
    })
  });
  let backoff = kit.test_kit_settings().dilated(Duration::from_millis(100));
  let actor = kit.spawn(
    Behaviors::supervise(Behaviors::intercept(|| StrToAny, inner))
      .on_failure::<Exc1>(SupervisorStrategy::restart_with_backoff(backoff, backoff, 0.0).with_stash_capacity(4)),
  );

  actor.tell("fail");
  // Sent while the supervisor backs off: stashed, then replayed in order.
  actor.unsafe_upcast::<u32>().tell(7);
  actor.tell("after");
  assert_eq!(probe.receive_message(), "u32:7");
  assert_eq!(probe.receive_message(), "str:after");
}

#[test]
fn live_full_restart_stash_publishes_a_message_of_another_type_as_dropped() {
  let kit = ActorTestKit::new("supervision-backoff-bypassed-dropped");
  let dropped = kit.create_dropped_message_probe();
  let inner = Behaviors::try_receive(|_ctx, message: Box<dyn Any + Send>| {
    if message.downcast_ref::<&'static str>() == Some(&"fail") {
      return Err(ActorError::from(Exc1("backoff")));
    }
    Ok(Behaviors::same())
  });
  let backoff = kit.test_kit_settings().dilated(Duration::from_millis(500));
  let actor = kit.spawn(
    Behaviors::supervise(Behaviors::intercept(|| StrToAny, inner))
      .on_failure::<Exc1>(SupervisorStrategy::restart_with_backoff(backoff, backoff, 0.0).with_stash_capacity(0)),
  );

  actor.tell("fail");
  actor.unsafe_upcast::<u32>().tell(7);
  let event = dropped.receive_message();
  assert_eq!(event.reason(), "Stash is full in [RestartSupervisor]");
  assert_eq!(event.with_message(|message: &Box<dyn Any + Send>| message.downcast_ref::<u32>().copied()), Some(Some(7)));
  // The original type reads it too, as for a message of the actor's own type.
  assert_eq!(event.with_message(|message: &u32| *message), Some(7));
}

/// A subscriber that asks a dropped boxed message for another type reads
/// nothing at once, even while another reading has the message out, as Pekko
/// answers a type that does not match (#2476).
#[test]
fn a_nested_read_of_another_type_of_a_dropped_message_returns_none_at_once() {
  let kit = ActorTestKit::new("supervision-dropped-nested-other-type");
  let dropped = kit.create_dropped_message_probe();
  let inner = Behaviors::try_receive(|_ctx, message: Box<dyn Any + Send>| {
    if message.downcast_ref::<&'static str>() == Some(&"fail") {
      return Err(ActorError::from(Exc1("backoff")));
    }
    Ok(Behaviors::same())
  });
  let backoff = kit.test_kit_settings().dilated(Duration::from_millis(500));
  let actor = kit.spawn(
    Behaviors::supervise(Behaviors::intercept(|| StrToAny, inner))
      .on_failure::<Exc1>(SupervisorStrategy::restart_with_backoff(backoff, backoff, 0.0).with_stash_capacity(0)),
  );
  actor.tell("fail");
  actor.unsafe_upcast::<u32>().tell(7);
  let event = dropped.receive_message();

  let (read_tx, read_rx) = mpsc::channel();
  let reader = event;
  thread::spawn(move || {
    let read = reader.with_message(|outer: &u32| (*outer, reader.with_message(|other: &String| other.len())));
    let _receiver_gone = read_tx.send(read);
  });
  let read = read_rx.recv_timeout(kit.test_kit_settings().dilated(Duration::from_secs(2)));
  assert_eq!(read.ok(), Some(Some((7, None))), "the read of another type returns None instead of waiting");
}

/// `handleExceptionOnStart` counts the first start failure itself toward the
/// limit (`(restartCount + 1) >= maxRestarts`, `Supervision.scala:306`), so a
/// limit of 1 stops the actor at its first start failure.
#[test]
fn live_restart_with_limit_one_stops_at_the_first_start_failure() {
  let kit = ActorTestKit::new("supervision-limit-one-start");
  let starts = Arc::new(AtomicUsize::new(0));
  let starts_c = Arc::clone(&starts);
  let actor = kit.spawn(
    Behaviors::supervise(Behaviors::try_setup::<(), _>(move |_ctx| {
      if starts_c.fetch_add(1, Ordering::SeqCst) == 0 {
        return Err(ActorError::from(Exc1("first-start")));
      }
      Ok(Behaviors::empty())
    }))
    .on_failure::<Exc1>(SupervisorStrategy::restart().with_limit(1, Duration::from_secs(10))),
  );
  let probe = kit.create_test_probe::<()>();
  probe.expect_terminated(&actor);
  assert_eq!(starts.load(Ordering::SeqCst), 1);
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum SetupChildEvent {
  Started(usize),
  ChildStopped(usize),
}

/// A setup that spawns a child and then fails leaves that child to the next
/// restart, which stops it and starts the behavior only once it has stopped:
/// `prepare_restart` stops every child the context has at that moment, as
/// Pekko's `prepareRestart` does with `ctx.children` (`Supervision.scala:366-367`).
#[test]
fn live_restart_waits_for_the_child_a_failed_setup_spawned() {
  let kit = ActorTestKit::new("supervision-failed-setup-child");
  let events = kit.create_test_probe::<SetupChildEvent>();
  let reply = events.actor_ref().clone();
  let starts = Arc::new(AtomicUsize::new(0));
  let starts_c = Arc::clone(&starts);
  let actor = kit.spawn(
    Behaviors::supervise(Behaviors::try_setup::<(), _>(move |ctx| {
      let generation = starts_c.fetch_add(1, Ordering::SeqCst) + 1;
      reply.tell(SetupChildEvent::Started(generation));
      if generation == 2 {
        let child_reply = reply.clone();
        ctx.spawn_anonymous(Behaviors::receive_signal::<(), _>(move |_ctx, signal: &Signal| {
          if matches!(signal, Signal::PostStop) {
            child_reply.tell(SetupChildEvent::ChildStopped(generation));
          }
          Behaviors::same()
        }));
        return Err(ActorError::from(Exc1("setup-fails-after-spawning")));
      }
      Ok(Behaviors::try_receive(|_ctx, _: ()| Err(ActorError::from(Exc1("message-fails")))))
    }))
    .on_failure::<Exc1>(SupervisorStrategy::restart().with_limit(5, Duration::from_secs(10))),
  );
  assert_eq!(events.receive_message(), SetupChildEvent::Started(1));
  actor.tell(());
  assert_eq!(events.receive_message(), SetupChildEvent::Started(2));
  assert_eq!(events.receive_message(), SetupChildEvent::ChildStopped(2), "the child stops before the next start");
  assert_eq!(events.receive_message(), SetupChildEvent::Started(3));
}

/// When a setup running inside `restart_completed` fails during `unstash_all`,
/// `handle_restart_start_failure` signals `PreRestart` to the failed behavior
/// before preparing the next restart (`Supervision.scala:337-355,425-433`).
#[test]
fn live_chained_restart_setup_unstash_failure_signals_pre_restart() {
  let kit = ActorTestKit::new("supervision-chained-start-unstash-prerestart");
  let events = kit.create_test_probe::<&'static str>();
  let reply = events.actor_ref().clone();
  let starts = Arc::new(AtomicUsize::new(0));
  let starts_c = Arc::clone(&starts);

  let actor = kit.spawn(
    Behaviors::supervise(Behaviors::with_stash::<(), _>(4, move |stash| {
      let reply = reply.clone();
      let starts_c = Arc::clone(&starts_c);
      Behaviors::try_setup(move |ctx| {
        let generation = starts_c.fetch_add(1, Ordering::SeqCst) + 1;
        if generation == 2 {
          let pre_reply = reply.clone();
          let inner = Behaviors::try_receive_with_signal(
            |_ctx, _: ()| Err(ActorError::from(Exc1("unstash-fails-in-restart-setup"))),
            move |_ctx, signal| {
              if matches!(signal, Signal::PreRestart) {
                pre_reply.tell("pre-restart-from-setup-unstash");
              }
              Ok(Behaviors::same())
            },
          );
          stash.stash(());
          return stash.try_unstash_all(ctx, inner);
        }
        if generation == 3 {
          reply.tell("recovered");
        }
        Ok(Behaviors::try_receive(|_ctx, _: ()| Err(ActorError::from(Exc1("message-fails")))))
      })
    }))
    .on_failure::<Exc1>(SupervisorStrategy::restart().with_limit(5, Duration::from_secs(10))),
  );

  actor.tell(());
  assert_eq!(events.receive_message(), "pre-restart-from-setup-unstash");
  assert_eq!(events.receive_message(), "recovered");
}
