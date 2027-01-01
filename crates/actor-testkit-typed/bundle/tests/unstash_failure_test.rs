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

//! What a failure inside an unstash shows to the code that sees it: its text,
//! its cause, and one layer for each unstash it left.
//!
//! Pekko wraps the failure of each unstashed message in an
//! `UnstashException`, whose `getCause` is the failure
//! (`StashBufferImpl.scala:204-212, 279-295`). `ActorAdapter.scala:156-166`
//! throws the cause of one layer again, so the text a parent sees does not
//! depend on whether the message was stashed.

use std::{error::Error, fmt, num::NonZeroU32, panic::panic_any, sync::mpsc, time::Duration};

use fraktor_actor_kernel::kernel::actor::{
  setup::ActorSystemSetup,
  supervision::{ActorError, FailureDescriptions},
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{
    Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget, Signal, SignalTarget, SupervisorStrategy,
  },
  context::ActorContext,
  receptionist::{Listing, Receptionist, Registered, ServiceKey},
  routing::Routers,
  stash::StashBuffer,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, test_probe::TestProbe, TestError,
};

const LAYER: &str = "] when unstashing in [";

#[derive(Debug)]
struct MyError(&'static str);

impl fmt::Display for MyError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.0)
  }
}

impl Error for MyError {}

/// A panic payload whose text only the setup of the system knows.
struct Overheated(u32);

impl fmt::Display for Overheated {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "overheated at {}", self.0)
  }
}

fn describing_kit(name: &str) -> ActorTestKit {
  let descriptions = FailureDescriptions::empty().with::<Overheated>();
  ActorTestKit::with_setup(name, ActorSystemSetup::empty().with_setup(descriptions))
}

fn overheating() -> Behavior<&'static str> {
  Behaviors::receive(|_ctx: &mut dyn ActorContext<&'static str>, _message| panic_any(Overheated(90)))
}

/// How a behavior hands its stash out.
type Unstash = fn(
  &StashBuffer<&'static str>,
  &mut dyn ActorContext<&'static str>,
  Behavior<&'static str>,
) -> Result<Behavior<&'static str>, ActorError>;

const UNSTASHES: [(&str, Unstash); 2] = [
  ("raised", |stash, ctx, behavior| Ok(stash.unstash_all(ctx, behavior))),
  ("returned", |stash, ctx, behavior| stash.try_unstash_all(ctx, behavior)),
];

/// Stashes each message and hands it to `inner`.
fn unstash_into(unstash: Unstash, inner: Behavior<&'static str>) -> Behavior<&'static str> {
  Behaviors::with_stash(4, move |stash| {
    let inner = inner.clone();
    Behaviors::try_receive(move |ctx: &mut dyn ActorContext<&'static str>, message| {
      stash.stash(message);
      unstash(&stash, ctx, inner.clone())
    })
  })
}

/// Spawns `child` under a parent that reports whether the cause it sees is an
/// `Overheated`, and its text, and sends `child` one message.
fn report_of(kit: &ActorTestKit, child: Behavior<&'static str>) -> String {
  let seen = kit.create_test_probe::<String>();
  let report = seen.actor_ref().clone();
  kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
    let actor = ctx.spawn_anonymous(child.clone());
    ctx.watch(&actor);
    actor.tell("go");
    let report = report.clone();
    Behaviors::receive_signal(move |_ctx, signal| {
      if let Signal::ChildFailed(failed) = signal {
        report.tell(format!("{}:{}", failed.cause().is::<Overheated>(), failed.cause().message().unwrap_or("no text")));
      }
      Behaviors::same()
    })
  }));
  seen.receive_message()
}

#[test]
fn a_described_panic_keeps_its_text_through_an_unstash() {
  let kit = describing_kit("unstash-description");
  let direct = report_of(&kit, overheating());
  assert_eq!(direct, "true:overheated at 90");
  for (name, unstash) in UNSTASHES {
    assert_eq!(report_of(&kit, unstash_into(unstash, overheating())), direct, "{name}");
  }
}

#[test]
fn the_inner_layer_of_a_described_panic_shows_its_text() {
  let kit = describing_kit("nested-unstash-description");
  for (name, unstash) in UNSTASHES {
    let report = report_of(&kit, unstash_into(unstash, unstash_into(unstash, overheating())));
    assert!(report.starts_with("false:[") && report.contains("Overheated: overheated at 90] when"), "{name}: {report}");
    assert_eq!(report.matches(LAYER).count(), 1, "{name}: {report}");
  }
}

#[test]
fn a_supervisor_that_stops_the_actor_logs_and_leaves_one_layer_of_two() {
  // `Supervision.scala:105-107` logs the cause of the outer layer, and the
  // `BehaviorImpl.failed` of `StopSupervisor` (162-171) and of a backoff at
  // its limit (343-346) loses that layer in `ActorAdapter.scala:168-184`.
  let backoff = SupervisorStrategy::restart_with_backoff(Duration::from_millis(100), Duration::from_millis(100), 0.0);
  for (supervisor, strategy) in
    [("StopSupervisor", SupervisorStrategy::stop()), ("RestartSupervisor", backoff.with_max_restarts(0).into())]
  {
    let kit = describing_kit(&format!("nested-unstash-{supervisor}"));
    let child = unstash_into(UNSTASHES[0].1, unstash_into(UNSTASHES[0].1, overheating())).on_failure_any(strategy);
    let logged = LoggingTestKit::custom(move |event| {
      event.message().is_some_and(|text| {
        text.starts_with(&format!("Supervisor {supervisor} saw failure"))
          && text.contains("Overheated: overheated at 90] when")
          && text.matches(LAYER).count() == 1
      })
    });
    let report = logged.expect(kit.system(), || report_of(&kit, child));
    assert!(report.starts_with("false:["), "{supervisor}: {report}");
    assert_eq!(report.matches(LAYER).count(), 1, "{supervisor}: {report}");
  }
}

#[test]
fn the_error_of_an_unstash_leads_to_its_cause() {
  // `getCause` of an `UnstashException` is the failure (`StashBufferImpl.scala:294-295`).
  let kit = ActorTestKit::new("unstash-source");
  let seen = kit.create_test_probe::<String>();
  let report = seen.actor_ref().clone();
  let actor = kit.spawn(Behaviors::with_stash(4, move |stash| {
    let report = report.clone();
    Behaviors::receive(move |ctx: &mut dyn ActorContext<&'static str>, message| {
      stash.stash(message);
      let fails = Behaviors::try_receive(|_ctx, message| Err(ActorError::from(MyError(message))));
      if let Err(error) = stash.try_unstash_all(ctx, fails) {
        let source = error.as_error().and_then(Error::source).and_then(|source| source.downcast_ref::<MyError>());
        let cause = error.cause().and_then(ActorError::downcast_ref::<MyError>);
        let text = |failure: Option<&MyError>| failure.map_or_else(|| "none".to_string(), MyError::to_string);
        report.tell(format!("{}:{}", text(source), text(cause)));
      }
      Behaviors::same()
    })
  }));
  actor.tell("boom");
  assert_eq!(seen.receive_message(), "boom:boom");
}

#[test]
fn a_parent_reaches_the_failure_below_the_layer_it_sees() {
  // The payload of a panic is not an `Error`, so only `cause` leads to it.
  let kit = describing_kit("unstash-cause");
  let seen = kit.create_test_probe::<String>();
  let report = seen.actor_ref().clone();
  kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
    let (_, unstash) = UNSTASHES[0];
    let actor = ctx.spawn_anonymous(unstash_into(unstash, unstash_into(unstash, overheating())));
    ctx.watch(&actor);
    actor.tell("go");
    let report = report.clone();
    Behaviors::receive_signal(move |_ctx, signal| {
      if let Signal::ChildFailed(failed) = signal {
        let below = failed.cause().cause().map(|below| {
          let text = below.message().unwrap_or("no text");
          format!("{}:{text}:{}", below.is::<Overheated>(), below.cause().is_some())
        });
        report.tell(below.unwrap_or_else(|| "no layer".to_string()));
      }
      Behaviors::same()
    })
  }));
  assert_eq!(seen.receive_message(), "true:overheated at 90:false");
}

/// What the parent of an actor sees when the actor gets an adapted message, and
/// whether each failure to adapt a message that the actor was told of is an
/// `Overheated`.
fn adapted_report_of(
  kit: &ActorTestKit,
  adapt: fn(u8) -> &'static str,
  inner: Behavior<&'static str>,
) -> (String, Vec<bool>) {
  let (tell, told) = mpsc::channel();
  let child = Behaviors::setup(move |ctx: &mut dyn ActorContext<&'static str>| {
    ctx.message_adapter(adapt).tell(1);
    let (stash, inner, tell) = (StashBuffer::new(4), inner.clone(), tell.clone());
    Behaviors::try_receive_with_signal(
      move |ctx: &mut dyn ActorContext<&'static str>, message| {
        // What `report_of` sends is not the adapted message.
        if message == "go" {
          return Ok(Behaviors::same());
        }
        stash.stash(message);
        Ok(stash.unstash_all(ctx, inner.clone()))
      },
      move |_ctx, signal| {
        if let Signal::MessageAdaptionFailure(failure) = signal {
          tell.send(failure.exception().is::<Overheated>()).expect("the test listens");
          return Err(failure.exception().clone());
        }
        Ok(Behaviors::unhandled())
      },
    )
  });
  let report = report_of(kit, child);
  (report, told.try_iter().collect())
}

#[test]
fn an_adapted_message_fails_as_the_handler_or_the_adapter_that_failed() {
  // `ActorAdapter.scala:202-222` catches only what the adapter throws, and
  // `:147-159` takes the layer of the unstash off what the handler throws.
  let kit = describing_kit("adapted-unstash");
  let handler = adapted_report_of(&kit, |_| "adapted", overheating());
  assert_eq!(handler, ("true:overheated at 90".to_string(), vec![]), "the handler fails");
  let adapter = adapted_report_of(&kit, |_| panic_any(Overheated(90)), Behaviors::ignore());
  assert_eq!(adapter, ("true:overheated at 90".to_string(), vec![true]), "the adapter fails");
  let nested = adapted_report_of(&kit, |_| "adapted", unstash_into(UNSTASHES[0].1, overheating()));
  assert_eq!(nested.0.matches(LAYER).count(), 1, "one layer of two: {}", nested.0);
  assert!(nested.1.is_empty(), "the adapter has not failed");
}

/// Reports the failure of the behavior it intercepts and passes it on.
struct FailureReporter(ActorRef<String>);

impl BehaviorInterceptor<Listing, Listing> for FailureReporter {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Listing>,
    message: Listing,
    target: &ReceiveTarget<'_, Listing>,
  ) -> Result<PartialReceive<Listing>, ActorError> {
    target.apply(ctx, message).inspect_err(|error| self.0.tell(error.to_string()))
  }
}

/// Registers a routee for `key`, so that the first listing has one.
fn register_routee(kit: &ActorTestKit, key: &ServiceKey<Listing>) {
  let registered: TestProbe<Registered> = kit.create_test_probe();
  let routee = kit.spawn(Behaviors::ignore());
  kit.system().receptionist().tell(Receptionist::register_with_reply(key, routee, registered.actor_ref().clone()));
  let _registered = registered.receive_message();
}

#[test]
fn a_group_router_wraps_the_failure_of_a_message_it_stashed() {
  // `GroupRouterImpl.scala:94` hands the stash out with `unstashAll`. The
  // router is of the `Listing` protocol, so an interceptor sees the listing.
  let kit = ActorTestKit::new("group-router-unstash-failure");
  let key = ServiceKey::<Listing>::new("unstash-failure");
  register_routee(&kit, &key);
  let seen = kit.create_test_probe::<String>();
  let (inside, outside) = (seen.actor_ref().clone(), seen.actor_ref().clone());
  kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
    let (key, inside, outside) = (key.clone(), inside.clone(), outside.clone());
    let router = ctx.spawn_anonymous(Behaviors::setup(move |ctx: &mut dyn ActorContext<Listing>| {
      // In the mailbox before the router asks for its first listing.
      let other = ServiceKey::<String>::new("other");
      ctx.self_ref().tell(Listing::new(&other, Vec::<ActorRef<String>>::new()));
      let router = Routers::group(key.clone())
        .with_consistent_hashing_routing(NonZeroU32::new(2).unwrap(), |_message: &Listing| {
          panic_any(TestError::new("no key"))
        });
      let inside = inside.clone();
      Behaviors::intercept(move || FailureReporter(inside.clone()), router.into())
    }));
    ctx.watch(&router);
    Behaviors::receive_signal(move |_ctx, signal| {
      if let Signal::ChildFailed(failed) = signal {
        let cause = failed.cause();
        outside.tell(format!("{}:{}", cause.is::<TestError>(), cause.message().unwrap_or("no text")));
      }
      Behaviors::same()
    })
  }));
  let inside = seen.receive_message();
  assert!(inside.contains("TestError: no key] when") && inside.matches(LAYER).count() == 1, "{inside}");
  assert_eq!(seen.receive_message(), "true:no key");
}

/// Homogeneous interceptor that records signals it observes.
struct SignalRecorder(ActorRef<String>);

impl BehaviorInterceptor<&'static str, &'static str> for SignalRecorder {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<&'static str>,
    message: &'static str,
    target: &ReceiveTarget<'_, &'static str>,
  ) -> Result<PartialReceive<&'static str>, ActorError> {
    target.apply(ctx, message)
  }

  fn around_signal(
    &self,
    ctx: &mut dyn ActorContext<&'static str>,
    signal: &Signal,
    target: &SignalTarget<'_, &'static str>,
  ) -> Result<Behavior<&'static str>, ActorError> {
    match signal {
      | Signal::PostStop => self.0.tell(String::from("outer-post-stop")),
      | Signal::PreRestart => self.0.tell(String::from("outer-pre-restart")),
      | _ => {},
    }
    target.apply(ctx, signal)
  }
}

/// The behavior of an `UnstashException` has no interceptor around it, and `ActorAdapter` installs it
/// before it sends `PostStop` (`StashBufferImpl.scala:204-212`, `ActorAdapter.scala:156-166, 329-339`).
#[test]
fn homogeneous_interceptor_sees_no_post_stop_after_unstash_panic_and_stop_supervisor() {
  let kit = ActorTestKit::new("unstash-interceptor-rewrap");
  for supervised in [false, true] {
    let events = kit.create_test_probe::<String>();
    let inner_probe = events.actor_ref().clone();
    let outer_probe = events.actor_ref().clone();
    let failing_inner = Behaviors::receive_with_signal(
      |_ctx, _msg: &'static str| panic_any(TestError::new("unstash boom")),
      move |_ctx, signal| {
        if *signal == Signal::PostStop {
          inner_probe.tell(String::from("inner-post-stop"));
        }
        Behaviors::same()
      },
    );
    let stashing = Behaviors::with_stash(4, move |stash| {
      let failing_inner = failing_inner.clone();
      Behaviors::receive(move |ctx: &mut dyn ActorContext<&'static str>, msg: &'static str| {
        stash.stash(msg);
        stash.unstash_all(ctx, failing_inner.clone())
      })
    });
    let core = if supervised {
      Behaviors::supervise(stashing).on_failure::<TestError>(SupervisorStrategy::stop())
    } else {
      stashing
    };
    let actor = kit.spawn(Behaviors::intercept(move || SignalRecorder(outer_probe.clone()), core));
    actor.tell("boom");
    events.expect_message(String::from("inner-post-stop"));
    events.expect_terminated(&actor);
  }
}

#[test]
fn homogeneous_interceptor_preserves_pre_restart_with_restart_supervisor_on_unstash_failure() {
  let kit = ActorTestKit::new("unstash-interceptor-restart");
  let events = kit.create_test_probe::<String>();
  let inner_probe = events.actor_ref().clone();
  let outer_probe = events.actor_ref().clone();
  let failing_inner = Behaviors::receive_with_signal(
    |_ctx, _msg: &'static str| panic_any(TestError::new("unstash restart boom")),
    move |_ctx, signal| {
      if *signal == Signal::PreRestart {
        inner_probe.tell(String::from("inner-pre-restart"));
      }
      Behaviors::same()
    },
  );
  let stashing = Behaviors::with_stash(4, move |stash| {
    let failing_inner = failing_inner.clone();
    Behaviors::receive(move |ctx: &mut dyn ActorContext<&'static str>, msg: &'static str| {
      if msg == "ping" {
        return Behaviors::same();
      }
      stash.stash(msg);
      stash.unstash_all(ctx, failing_inner.clone())
    })
  });
  let supervised = Behaviors::supervise(stashing).on_failure::<TestError>(SupervisorStrategy::restart());
  let actor = kit.spawn(Behaviors::intercept(move || SignalRecorder(outer_probe.clone()), supervised));
  actor.tell("boom");
  events.expect_message(String::from("inner-pre-restart"));
  actor.tell("ping");
  kit.stop(&actor);
  events.expect_message(String::from("outer-post-stop"));
}
