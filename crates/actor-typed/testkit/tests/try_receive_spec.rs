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

//! Contract and regression tests for Typed `Behaviors::try_*`, `StashBuffer::try_unstash*`,
//! `BehaviorTestKit::try_run` / `try_signal`, `ActorAdapter` `Stopped` transition on signal
//! error, and unified `FailureCause` (#2195).

use core::{any::TypeId, fmt, time::Duration};
use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    logging::{Error as LogError, LogEvent, Warning as LogWarning},
    supervision::{ActorError, FailureCause},
  },
  executor::ShardBoundary,
  message::Envelope,
};
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{
    error::BehaviorProtocolError, Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget, Signal,
    SignalTarget, SupervisorStrategy,
  },
  context::ActorContext,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit,
  behavior_test_kit::{BehaviorTestKit, TestInbox},
};

use core::error;
struct NoCatcherBoundary {
  inner: ChannelBoundary,
}

impl NoCatcherBoundary {
  fn new() -> Self {
    Self { inner: ChannelBoundary::new() }
  }
}

impl ShardBoundary for NoCatcherBoundary {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    None
  }

  fn post(&self, envelope: Envelope) {
    self.inner.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.inner.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.inner.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.inner.has_pending()
  }

  fn close(&self) {
    self.inner.close();
  }

  fn monotonic_time(&self) -> Option<Duration> {
    self.inner.monotonic_time()
  }
}

#[derive(Debug, PartialEq, Eq)]
struct DomainErr {
  code: u32,
  detail: &'static str,
}

impl fmt::Display for DomainErr {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "domain error {}: {}", self.code, self.detail)
  }
}

impl error::Error for DomainErr {}

fn fail_domain(code: u32, detail: &'static str) -> Result<(), DomainErr> {
  Err(DomainErr { code, detail })
}

#[test]
fn try_receive_family_propagates_actor_error_via_question_mark() {
  let mut kit = BehaviorTestKit::new(Behaviors::try_receive(|_ctx, msg: u32| {
    if msg == 0 {
      fail_domain(1, "zero")?;
    }
    Ok(Behaviors::same())
  }));
  assert!(kit.try_run(42).is_ok());
  let err = kit.try_run(0).expect_err("zero fails");
  assert!(err.is::<DomainErr>());
  assert_eq!(err.downcast_ref::<DomainErr>(), Some(&DomainErr { code: 1, detail: "zero" }));

  let mut msg_kit = BehaviorTestKit::new(Behaviors::try_receive_message(|msg: u32| {
    fail_domain(msg, "msg")?;
    Ok(Behaviors::same())
  }));
  let err = msg_kit.try_run(2).expect_err("fails");
  assert_eq!(err.downcast_ref::<DomainErr>(), Some(&DomainErr { code: 2, detail: "msg" }));

  let mut same_kit = BehaviorTestKit::new(Behaviors::try_receive_message_with_same(|msg: u32| {
    if msg == 3 {
      fail_domain(3, "same")?;
    }
    Ok(())
  }));
  assert!(same_kit.try_run(1).is_ok());
  let err = same_kit.try_run(3).expect_err("fails");
  assert_eq!(err.downcast_ref::<DomainErr>(), Some(&DomainErr { code: 3, detail: "same" }));

  let mut partial_kit = BehaviorTestKit::new(Behaviors::try_receive_partial(|_ctx, msg: u32| match msg {
    | 1 => Ok(PartialReceive::Handled(Behaviors::same())),
    | 2 => {
      fail_domain(4, "partial")?;
      Ok(PartialReceive::Handled(Behaviors::same()))
    },
    | other => Ok(PartialReceive::Unhandled(other)),
  }));
  assert!(partial_kit.try_run(1).is_ok());
  assert!(partial_kit.try_run(99).is_ok());
  assert!(partial_kit.returned_behavior().is_unhandled());
  let err = partial_kit.try_run(2).expect_err("fails");
  assert_eq!(err.downcast_ref::<DomainErr>(), Some(&DomainErr { code: 4, detail: "partial" }));

  let mut msg_partial_kit = BehaviorTestKit::new(Behaviors::try_receive_message_partial(|msg: u32| match msg {
    | 1 => Ok(PartialReceive::Unhandled(msg)),
    | _ => {
      fail_domain(5, "msg_partial")?;
      Ok(PartialReceive::Handled(Behaviors::same()))
    },
  }));
  assert!(msg_partial_kit.try_run(1).is_ok());
  assert!(msg_partial_kit.returned_behavior().is_unhandled());
  let err = msg_partial_kit.try_run(2).expect_err("fails");
  assert_eq!(err.downcast_ref::<DomainErr>(), Some(&DomainErr { code: 5, detail: "msg_partial" }));
}

#[test]
fn try_receive_signal_and_behavior_test_kit_deliver_post_stop_on_error() {
  let events = Arc::new(Mutex::new(Vec::<&'static str>::new()));
  let e1 = Arc::clone(&events);
  let e2 = Arc::clone(&events);
  let mut kit = BehaviorTestKit::new(Behaviors::try_receive_with_signal(
    move |_ctx, msg: &str| {
      e1.lock().expect("lock").push("msg");
      if msg == "boom" {
        fail_domain(10, "boom")?;
      }
      Ok(Behaviors::same())
    },
    move |_ctx, signal| {
      if matches!(signal, Signal::PostStop) {
        e2.lock().expect("lock").push("post_stop");
      }
      Ok(Behaviors::same())
    },
  ));

  let err = kit.try_run("boom").expect_err("boom returns ActorError");
  assert!(err.is::<DomainErr>());
  assert_eq!(*events.lock().expect("lock"), vec!["msg", "post_stop"]);

  let mut sig_kit = BehaviorTestKit::new(Behaviors::try_receive_signal::<(), _>(|_ctx, signal| {
    if matches!(signal, Signal::PreRestart) {
      fail_domain(11, "sig")?;
    }
    Ok(Behaviors::same())
  }));
  let err = sig_kit.try_signal(&Signal::PreRestart).expect_err("signal error");
  assert_eq!(err.downcast_ref::<DomainErr>(), Some(&DomainErr { code: 11, detail: "sig" }));
}

#[test]
fn try_setup_try_with_stash_and_try_with_timers_propagate_errors() {
  let inbox = TestInbox::<u32>::new();
  let mut stub_kit = BehaviorTestKit::new(Behaviors::ignore::<u32>());
  let deferred_err = Behaviors::try_setup::<u32, _>(|_ctx| {
    fail_domain(20, "setup")?;
    Ok(Behaviors::ignore())
  });
  let err = deferred_err.start(stub_kit.context_mut()).expect_err("try_setup fails");
  assert_eq!(err.downcast_ref::<DomainErr>(), Some(&DomainErr { code: 20, detail: "setup" }));

  let stash_err = Behaviors::try_with_stash::<u32, _>(4, |_stash| {
    fail_domain(21, "stash_setup")?;
    Ok(Behaviors::ignore())
  });
  let err = stash_err.start(stub_kit.context_mut()).expect_err("try_with_stash fails");
  assert_eq!(err.downcast_ref::<DomainErr>(), Some(&DomainErr { code: 21, detail: "stash_setup" }));

  let timer_err = Behaviors::try_with_timers::<u32, _>(|timers| {
    timers.start_single_timer("k", 1, Duration::from_secs(1)).expect("the scheduler takes the timer");
    fail_domain(22, "timer_setup")?;
    Ok(Behaviors::ignore())
  });
  let err = timer_err.start(stub_kit.context_mut()).expect_err("try_with_timers fails");
  assert_eq!(err.downcast_ref::<DomainErr>(), Some(&DomainErr { code: 22, detail: "timer_setup" }));
  assert!(inbox.receive_all().is_empty());
}

struct PassThroughInterceptor {
  seen_messages: Arc<AtomicUsize>,
  seen_signals: Arc<AtomicUsize>,
}

impl<T: Send + 'static> BehaviorInterceptor<T> for PassThroughInterceptor {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: T,
    target: &ReceiveTarget<'_, T>,
  ) -> Result<PartialReceive<T>, ActorError> {
    self.seen_messages.fetch_add(1, Ordering::SeqCst);
    target.apply(ctx, message)
  }

  fn around_signal(
    &self,
    ctx: &mut dyn ActorContext<T>,
    signal: &Signal,
    target: &SignalTarget<'_, T>,
  ) -> Result<Behavior<T>, ActorError> {
    self.seen_signals.fetch_add(1, Ordering::SeqCst);
    target.apply(ctx, signal)
  }
}

#[test]
fn interceptor_propagates_actor_error_and_signal_error_still_stops_adapter() {
  let seen_messages = Arc::new(AtomicUsize::new(0));
  let seen_signals = Arc::new(AtomicUsize::new(0));
  let post_stop_count = Arc::new(AtomicUsize::new(0));

  let m = Arc::clone(&seen_messages);
  let s = Arc::clone(&seen_signals);
  let p = Arc::clone(&post_stop_count);

  let inner = Behaviors::try_receive_with_signal(
    move |_ctx, msg: &'static str| {
      if msg == "fail" {
        fail_domain(30, "intercepted")?;
      }
      Ok(Behaviors::same())
    },
    move |_ctx, signal| {
      if matches!(signal, Signal::PostStop) {
        p.fetch_add(1, Ordering::SeqCst);
        fail_domain(31, "post_stop_err")?;
      }
      Ok(Behaviors::same())
    },
  );
  let intercepted = Behaviors::intercept(
    move || PassThroughInterceptor { seen_messages: Arc::clone(&m), seen_signals: Arc::clone(&s) },
    inner,
  );

  let mut kit = ActorTestKit::new("InterceptorTryReceiveSpec");
  let actor = kit.spawn(intercepted);
  let probe = kit.create_test_probe::<()>();
  actor.tell("fail");
  probe.expect_terminated(&actor);
  assert_eq!(seen_messages.load(Ordering::SeqCst), 1);
  assert!(seen_signals.load(Ordering::SeqCst) >= 1);
  assert_eq!(post_stop_count.load(Ordering::SeqCst), 1);
  kit.shutdown_test_kit();
}

#[test]
fn no_catcher_typed_actor_converges_actor_error_to_supervision_without_std_unwind() {
  let post_stops = Arc::new(AtomicUsize::new(0));
  let post_stops_in_actor = Arc::clone(&post_stops);
  let root = Behaviors::try_receive_with_signal(
    move |_ctx, msg: &'static str| {
      if msg == "fail" {
        fail_domain(40, "no_std_err")?;
      }
      Ok(Behaviors::same())
    },
    move |_ctx, signal| {
      if matches!(signal, Signal::PostStop) {
        post_stops_in_actor.fetch_add(1, Ordering::SeqCst);
      }
      Ok(Behaviors::same())
    },
  );
  let typed = ActorSystem::new(root, "typed-no-catcher", Arc::new(NoCatcherBoundary::new()));
  typed.tell("fail");
  typed.classic().downgrade().run_until_idle();
  assert_eq!(post_stops.load(Ordering::SeqCst), 1);
  drop(typed.terminate());
}

#[test]
fn no_catcher_resumes_a_mutable_handler_after_a_returned_error() {
  let observed = Arc::new(AtomicUsize::new(0));
  let reply = observed.clone();
  let factory = Behaviors::setup(move |_| {
    let reply = reply.clone();
    Behaviors::try_receive_mut(0, move |count, _, fail: bool| {
      *count += 1;
      if fail {
        fail_domain(41, "failed after mutation")?;
      }
      reply.store(*count, Ordering::SeqCst);
      Ok(Behaviors::same())
    })
  });
  let root = Behaviors::supervise(factory).on_failure::<DomainErr>(SupervisorStrategy::resume());
  let typed = ActorSystem::new(root, "mutable-no-catcher", Arc::new(NoCatcherBoundary::new()));
  typed.tell(true);
  typed.tell(false);
  typed.classic().downgrade().run_until_idle();
  assert_eq!(observed.load(Ordering::SeqCst), 2);
  drop(typed.terminate());
}

#[test]
fn stash_try_unstash_keeps_active_behavior_for_post_stop_on_actor_error() {
  let mut kit = ActorTestKit::new("StashTryUnstashErrorSpec");
  let probe = kit.create_test_probe::<&'static str>();
  let signal_ref: ActorRef<&'static str> = probe.actor_ref().clone();

  let behavior = Behaviors::with_stash::<&'static str, _>(4, move |stash| {
    let signal_outer = signal_ref.clone();
    let signal_stop = signal_ref.clone();
    let stash_outer = stash.clone();
    Behaviors::try_receive_with_signal(
      move |ctx, msg| {
        if msg == "go" {
          let signal_inner = signal_outer.clone();
          let active = Behaviors::try_receive_with_signal(
            move |_ctx, inner_msg| {
              if inner_msg == "boom" {
                fail_domain(50, "unstash_boom")?;
              }
              Ok(Behaviors::same())
            },
            move |_ctx, signal| {
              if matches!(signal, Signal::PostStop) {
                signal_inner.tell("active_post_stop");
              }
              Ok(Behaviors::same())
            },
          );
          stash_outer.try_unstash_all(ctx, active)
        } else {
          stash_outer.stash(msg);
          Ok(Behaviors::same())
        }
      },
      move |_ctx, signal| {
        if matches!(signal, Signal::PostStop) {
          signal_stop.tell("outer_post_stop");
        }
        Ok(Behaviors::same())
      },
    )
  });

  let actor = kit.spawn(behavior);
  actor.tell("boom");
  actor.tell("go");
  assert_eq!(probe.receive_message(), "active_post_stop");
  kit.shutdown_test_kit();
}

#[test]
fn unified_failure_cause_preserves_type_identity_and_logging_metadata() {
  let err = ActorError::from(DomainErr { code: 60, detail: "log" });
  let cause = FailureCause::from(err);
  let cloned = cause.clone();
  let other = FailureCause::from(ActorError::from(DomainErr { code: 60, detail: "log" }));

  assert_eq!(cause, cloned);
  assert_ne!(cause, other);
  assert!(cause.is::<DomainErr>());
  assert_eq!(cause.type_id(), Some(TypeId::of::<DomainErr>()));
  assert!(cause.cause_type().is_some_and(|name| name.contains("DomainErr")));
  assert_eq!(cause.message(), Some("domain error 60: log"));

  let log_err = LogError::with_failure_cause(&cause, String::from("src"), 3, "failed");
  assert!(log_err.cause_name().is_some_and(|name| name.contains("DomainErr")));
  assert_eq!(log_err.cause_message(), Some("domain error 60: log"));
  assert!(log_err.is_cause::<DomainErr>());

  let log_warn = LogWarning::with_failure_cause(&cause, String::from("src"), 3, "warned");
  assert!(log_warn.cause_name().is_some_and(|name| name.contains("DomainErr")));
  assert_eq!(log_warn.cause_message(), Some("domain error 60: log"));
  assert_eq!(log_warn.cause_type_id(), Some(TypeId::of::<DomainErr>()));
}

/// On a host that cannot catch a panic, supervision matches the type of a
/// behavior misuse and the actor goes on with the next message.
#[test]
fn no_catcher_supervises_a_misused_behavior_by_the_type_of_its_failure() {
  let handled = Arc::new(AtomicUsize::new(0));
  let seen = handled.clone();
  let child = Behaviors::setup(move |_| {
    let seen = seen.clone();
    Behaviors::try_receive(move |ctx, message: &'static str| {
      match message {
        | "delegate" => return ctx.try_delegate(Behaviors::same(), message),
        | "transform" => {
          let inner =
            Behaviors::receive_message(|_: &'static str| Behaviors::same()).transform_messages(Some::<&'static str>);
          return Ok(inner.transform_messages(Some::<&'static str>));
        },
        | _ => seen.fetch_add(1, Ordering::SeqCst),
      };
      Ok(Behaviors::same())
    })
  });
  let root = Behaviors::supervise(child).on_failure::<BehaviorProtocolError>(SupervisorStrategy::resume());
  let typed = ActorSystem::new(root, "misuse-no-catcher", Arc::new(NoCatcherBoundary::new()));
  for message in ["delegate", "count", "transform", "count"] {
    typed.tell(message);
  }
  typed.classic().downgrade().run_until_idle();
  assert_eq!(handled.load(Ordering::SeqCst), 2);
  drop(typed.terminate());
}
