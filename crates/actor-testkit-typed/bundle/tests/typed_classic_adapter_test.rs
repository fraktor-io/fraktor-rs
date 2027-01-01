// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Regression tests of the public adapter (#1882) beyond `AdapterSpec`.
//!
//! - A typed parent started through the adapter keeps stopping its typed
//!   children after the kernel has restarted it, on the failure of a sibling
//!   under an all-for-one strategy, as Pekko tells a typed
//!   child by the class of its actor, which a restart does not change
//!   (`ActorAdapter.scala:244-265`).
//! - A typed actor started through the adapter stops itself when its
//!   behavior fails, without failing to its classic parent, as
//!   `rethrowTypedFailure = false` makes it (`ActorAdapter.scala:172-176`).
//!   Nothing is thrown then, so `handleUnstashException`
//!   (`ActorAdapter.scala:156-166`) installs no behavior after a failed
//!   unstash, and `PostStop` goes to the behavior of the actor.
//! - A typed child a classic parent starts through the adapter, anonymous
//!   or named, is stopped without consulting the parent when its message
//!   adapter's function fails (`MessageAdaptionFailure`,
//!   `ActorAdapter.scala:202-215`) or when it is sent a message of another
//!   type (type mismatch error under supervision, `ActorAdapter.scala:119-121`).
//! - A classic child a typed parent watches through its classic context is
//!   signalled with `ChildFailed` after a failure, as one watched through the
//!   typed context is (`ActorAdapter.scala:272-277`).

use std::panic::{catch_unwind, panic_any, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, Directive, RestartWindow, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::{
  Actor, ActorContext as ClassicActorContext, Props as ClassicProps, UnhandledMessage,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_actor_typed_kernel::adapter::{
  classic::{ClassicActorContextOps, ClassicActorRefOps, ClassicActorSystemOps},
  typed::{TypedActorContextOps, TypedActorRefOps},
};
use fraktor_actor_typed_kernel::behavior::{
  Behavior, Behaviors, Signal, SupervisorStrategy as TypedSupervisorStrategy,
};
use fraktor_actor_typed_kernel::props::Props;
use fraktor_actor_typed_kernel::receptionist::ServiceKey;
use fraktor_actor_typed_kernel::routing::Routers;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;
use fraktor_testkit_typed::TestError;

#[derive(Clone, Copy, Debug)]
enum ChildMsg {
  Fail,
}

fn failing_child() -> Behavior<ChildMsg> {
  Behaviors::try_receive_message(|ChildMsg::Fail| Err(ActorError::from(TestError::new("child fails"))))
}

#[derive(Clone, Copy, Debug)]
enum ParentMsg {
  SpawnChild,
}

fn parent(child: Arc<Mutex<Option<ActorRef<ChildMsg>>>>) -> Behavior<ParentMsg> {
  Behaviors::receive(move |context, ParentMsg::SpawnChild| {
    *child.lock().unwrap() = Some(context.spawn_anonymous(failing_child()));
    Behaviors::same()
  })
}

fn is_terminated<T>(reference: &ActorRef<T>) -> bool {
  reference.to_classic().is_some_and(|classic| classic.is_terminated())
}

/// A classic actor that fails when it is told `fail`.
struct Sibling;

impl Actor for Sibling {
  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"fail") {
      return Err(ActorError::from(TestError::new("sibling fails")));
    }
    Ok(())
  }
}

/// A classic actor that starts a typed parent through the adapter next to a
/// classic sibling, and restarts both when either fails.
///
/// A typed actor started through the adapter stops on any failure of its own
/// (`package.scala:111-130`), so the kernel restarts it only on the failure
/// of a sibling under an all-for-one strategy.
struct AllForOneParent {
  parent: Arc<Mutex<Option<ActorRef<ParentMsg>>>>,
  sibling: Arc<Mutex<Option<ClassicActorRef>>>,
  child: Arc<Mutex<Option<ActorRef<ChildMsg>>>>,
}

impl Actor for AllForOneParent {
  fn pre_start(&mut self, context: &mut ClassicActorContext<'_>) -> Result<(), ActorError> {
    let parent_ref = context.spawn_anonymous(parent(Arc::clone(&self.child)), &Props::empty());
    *self.parent.lock().unwrap() = Some(parent_ref);
    *self.sibling.lock().unwrap() = Some(context.actor_of_anonymous(ClassicProps::new(|| Sibling)));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::all_for_one(10, RestartWindow::Unbounded)
  }
}

#[test]
fn an_adapted_parent_stops_its_typed_child_after_the_parent_was_restarted() {
  let mut spec = FraktorSpec::new("AdapterRestartedParent");
  let parent_slot = Arc::new(Mutex::new(None));
  let sibling_slot = Arc::new(Mutex::new(None));
  let child = Arc::new(Mutex::new(None));
  let props = {
    let parent = Arc::clone(&parent_slot);
    let sibling = Arc::clone(&sibling_slot);
    let child = Arc::clone(&child);
    ClassicProps::new(move || AllForOneParent {
      parent: Arc::clone(&parent),
      sibling: Arc::clone(&sibling),
      child: Arc::clone(&child),
    })
  };
  spec.system_mut().actor_of(props);
  spec.system_mut().run_until_idle();
  let parent_ref: ActorRef<ParentMsg> = parent_slot.lock().unwrap().clone().expect("the typed parent was started");
  parent_ref.tell(ParentMsg::SpawnChild);
  spec.system_mut().run_until_idle();
  let sibling: ClassicActorRef = sibling_slot.lock().unwrap().clone().expect("the sibling was started");
  sibling.tell("fail", sibling.no_sender());
  spec.system_mut().run_until_idle();
  assert!(!is_terminated(&parent_ref), "the all-for-one strategy restarts the parent");
  let child = child.lock().unwrap().clone().expect("the parent started its child");
  assert!(!is_terminated(&child), "the restart leaves the child alive");
  child.tell(ChildMsg::Fail);
  spec.system_mut().run_until_idle();
  assert!(is_terminated(&child), "the restarted typed parent stops its failing typed child");
  spec.terminate();
}

/// A classic parent that starts a typed child through the adapter and
/// records whether its own decider was consulted.
struct ClassicParent {
  consulted: Arc<AtomicBool>,
  child: Arc<Mutex<Option<ActorRef<ChildMsg>>>>,
  named: bool,
}

impl Actor for ClassicParent {
  fn receive(&mut self, context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"spawn") {
      let child = if self.named {
        context.spawn(failing_child(), "typed", &Props::empty()).expect("the name is free")
      } else {
        context.spawn_anonymous(failing_child(), &Props::empty())
      };
      *self.child.lock().unwrap() = Some(child);
    }
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let consulted = Arc::clone(&self.consulted);
    SupervisorStrategy::default_strategy().with_decider(move |_child: &ClassicActorRef, _cause| {
      consulted.store(true, Ordering::SeqCst);
      Directive::Restart
    })
  }
}

fn typed_child_of_classic_parent_stops_itself(named: bool) {
  let mut spec = FraktorSpec::new("AdapterNoRethrow");
  let consulted = Arc::new(AtomicBool::new(false));
  let child = Arc::new(Mutex::new(None));
  let props = {
    let consulted = Arc::clone(&consulted);
    let child = Arc::clone(&child);
    ClassicProps::new(move || ClassicParent { consulted: Arc::clone(&consulted), child: Arc::clone(&child), named })
  };
  let parent = spec.system_mut().actor_of(props);
  parent.tell("spawn", parent.no_sender());
  spec.system_mut().run_until_idle();
  let child = child.lock().unwrap().clone().expect("the parent started its child");
  child.tell(ChildMsg::Fail);
  spec.system_mut().run_until_idle();
  assert!(is_terminated(&child), "the failing typed child stops itself");
  assert!(!consulted.load(Ordering::SeqCst), "the typed child does not fail to its classic parent");
  spec.terminate();
}

#[test]
fn an_anonymous_adapted_typed_child_stops_itself_without_failing_to_its_classic_parent() {
  typed_child_of_classic_parent_stops_itself(false);
}

#[test]
fn a_named_adapted_typed_child_stops_itself_without_failing_to_its_classic_parent() {
  typed_child_of_classic_parent_stops_itself(true);
}

#[test]
fn an_adapted_typed_actor_that_stops_itself_sends_post_stop_to_its_own_behavior_after_a_failed_unstash() {
  let mut spec = FraktorSpec::new("AdapterUnstashFailure");
  let mut probe = TestProbe::new(spec.system_mut());
  let signal_ref = probe.ref_handle().to_typed::<&'static str>();
  let behavior = Behaviors::with_stash::<&'static str, _>(4, move |stash| {
    let signal_outer = signal_ref.clone();
    let signal_stop = signal_ref.clone();
    let stash_outer = stash.clone();
    Behaviors::try_receive_with_signal(
      move |context, message| {
        if message == "go" {
          let signal_inner = signal_outer.clone();
          let active = Behaviors::try_receive_with_signal(
            move |_context, inner: &'static str| {
              if inner == "boom" {
                return Err(ActorError::from(TestError::new("unstash boom")));
              }
              Ok(Behaviors::same())
            },
            move |_context, signal| {
              if matches!(signal, Signal::PostStop) {
                signal_inner.tell("active_post_stop");
              }
              Ok(Behaviors::same())
            },
          );
          stash_outer.try_unstash_all(context, active)
        } else {
          stash_outer.stash(message);
          Ok(Behaviors::same())
        }
      },
      move |_context, signal| {
        if matches!(signal, Signal::PostStop) {
          signal_stop.tell("outer_post_stop");
        }
        Ok(Behaviors::same())
      },
    )
  });
  let actor = spec.system_mut().spawn_anonymous(behavior, &Props::empty());
  actor.tell("boom");
  actor.tell("go");
  probe.expect_msg("outer_post_stop");
  spec.terminate();
}

/// A classic actor that fails to start.
struct FailsToStart;

impl Actor for FailsToStart {
  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[test]
fn a_classic_child_watched_through_the_classic_context_is_signalled_with_child_failed() {
  let mut spec = FraktorSpec::new("AdapterClassicWatch");
  let mut probe = TestProbe::new(spec.system_mut());
  let reports = probe.ref_handle().to_typed::<&'static str>();
  let parent = Behaviors::receive_with_signal(
    |context, _: ()| {
      let props = ClassicProps::new(|| -> FailsToStart { panic_any(TestError::new("no start")) });
      let child = context.actor_of(props).expect("a kernel actor runs the behavior");
      context
        .to_classic(|classic| classic.watch(&child))
        .expect("a kernel actor runs the behavior")
        .expect("a first watch is accepted");
      Behaviors::same()
    },
    move |_context, signal| {
      match signal {
        | Signal::ChildFailed(_) => reports.tell("child_failed"),
        | Signal::Terminated(_) => reports.tell("terminated"),
        | _ => return Behaviors::unhandled(),
      }
      Behaviors::same()
    },
  );
  let parent_ref = spec.system_mut().spawn_anonymous(parent, &Props::empty());
  parent_ref.tell(());
  probe.expect_msg("child_failed");
  spec.terminate();
}

/// How the typed child a classic parent starts through the adapter fails to
/// take a message.
#[derive(Clone, Copy, Debug)]
enum AdaptionFailure {
  /// Its message adapter's function panics.
  AdapterPanics,
  /// A classic actor sends it a message of another type.
  WrongType,
}

/// A classic parent that starts a typed child through the adapter, records
/// whether its own decider was consulted, and answers with `Restart`, the
/// classic default.
struct AdapterParent {
  consulted: Arc<AtomicBool>,
  adapter: Arc<Mutex<Option<ActorRef<u32>>>>,
  child: Arc<Mutex<Option<ActorRef<ChildMsg>>>>,
  named: bool,
}

impl Actor for AdapterParent {
  fn receive(&mut self, context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"spawn") {
      let adapter = Arc::clone(&self.adapter);
      let behavior = Behaviors::setup(move |context| {
        let reference = context.message_adapter(|_: u32| -> ChildMsg { panic_any(TestError::new("adapt fails")) });
        *adapter.lock().unwrap() = Some(reference);
        failing_child()
      });
      let child = if self.named {
        context.spawn(behavior, "typed", &Props::empty()).expect("the name is free")
      } else {
        context.spawn_anonymous(behavior, &Props::empty())
      };
      *self.child.lock().unwrap() = Some(child);
    }
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let consulted = Arc::clone(&self.consulted);
    SupervisorStrategy::default_strategy().with_decider(move |_child: &ClassicActorRef, _cause| {
      consulted.store(true, Ordering::SeqCst);
      Directive::Restart
    })
  }
}

fn adapted_child_that_cannot_adapt_stops(named: bool, failure: AdaptionFailure) {
  let mut spec = FraktorSpec::new("AdapterAdaptionFailure");
  let consulted = Arc::new(AtomicBool::new(false));
  let adapter = Arc::new(Mutex::new(None));
  let child = Arc::new(Mutex::new(None));
  let props = {
    let consulted = Arc::clone(&consulted);
    let adapter = Arc::clone(&adapter);
    let child = Arc::clone(&child);
    ClassicProps::new(move || AdapterParent {
      consulted: Arc::clone(&consulted),
      adapter: Arc::clone(&adapter),
      child: Arc::clone(&child),
      named,
    })
  };
  let parent = spec.system_mut().actor_of(props);
  parent.tell("spawn", parent.no_sender());
  spec.system_mut().run_until_idle();
  let adapter = adapter.lock().unwrap().clone().expect("the child registered its adapter");
  let child = child.lock().unwrap().clone().expect("the parent started its child");
  match failure {
    | AdaptionFailure::AdapterPanics => adapter.tell(1),
    | AdaptionFailure::WrongType => {
      child.to_classic().expect("the child runs in a kernel system").to_typed::<u32>().tell(7);
    },
  }
  spec.system_mut().run_until_idle();
  assert!(is_terminated(&child), "a child that cannot adapt a message stops ({failure:?}, named: {named})");
  assert!(
    !consulted.load(Ordering::SeqCst),
    "the failure to adapt is not handed to the classic parent ({failure:?}, named: {named})"
  );
  spec.terminate();
}

#[test]
fn an_anonymous_adapted_typed_child_whose_message_adapter_fails_is_stopped() {
  adapted_child_that_cannot_adapt_stops(false, AdaptionFailure::AdapterPanics);
}

#[test]
fn a_named_adapted_typed_child_whose_message_adapter_fails_is_stopped() {
  adapted_child_that_cannot_adapt_stops(true, AdaptionFailure::AdapterPanics);
}

#[test]
fn an_anonymous_adapted_typed_child_sent_a_message_of_another_type_is_stopped() {
  adapted_child_that_cannot_adapt_stops(false, AdaptionFailure::WrongType);
}

#[test]
fn a_named_adapted_typed_child_sent_a_message_of_another_type_is_stopped() {
  adapted_child_that_cannot_adapt_stops(true, AdaptionFailure::WrongType);
}

#[test]
fn a_watch_made_before_a_panicking_classic_callback_is_still_recorded() {
  let mut spec = FraktorSpec::new("AdapterClassicWatchUnwind");
  let mut probe = TestProbe::new(spec.system_mut());
  let reports = probe.ref_handle().to_typed::<&'static str>();
  let parent = Behaviors::receive_with_signal(
    |context, _: ()| {
      let props = ClassicProps::new(|| -> FailsToStart { panic_any(TestError::new("no start")) });
      let child = context.actor_of(props).expect("a kernel actor runs the behavior");
      let unwound = catch_unwind(AssertUnwindSafe(|| {
        context.to_classic(|classic| {
          classic.watch(&child).expect("a first watch is accepted");
          panic_any(TestError::new("callback fails after watching"));
        })
      }));
      assert!(unwound.is_err(), "the callback panicked");
      Behaviors::same()
    },
    move |_context, signal| {
      match signal {
        | Signal::ChildFailed(_) => reports.tell("child_failed"),
        | Signal::Terminated(_) => reports.tell("terminated"),
        | _ => return Behaviors::unhandled(),
      }
      Behaviors::same()
    },
  );
  let parent_ref = spec.system_mut().spawn_anonymous(parent, &Props::empty());
  parent_ref.tell(());
  probe.expect_msg("child_failed");
  spec.terminate();
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WatchWithMsg {
  Start,
  ChildGone,
}

#[test]
fn lending_the_classic_context_keeps_a_watch_with_custom_message() {
  let mut spec = FraktorSpec::new("AdapterLendKeepsWatchWith");
  let mut probe = TestProbe::new(spec.system_mut());
  let reports = probe.ref_handle().to_typed::<&'static str>();
  let parent = Behaviors::receive_with_signal(
    move |context, message: WatchWithMsg| {
      match message {
        | WatchWithMsg::Start => {
          let child = context.actor_of(classic_idle()).expect("a kernel actor runs the behavior");
          context.watch_with(&child.to_typed::<()>(), WatchWithMsg::ChildGone);
          let self_ref = context.to_classic(|classic| classic.self_ref()).expect("a kernel actor runs the behavior");
          assert!(!self_ref.is_terminated());
          context.stop(&child.to_typed::<()>());
        },
        | WatchWithMsg::ChildGone => reports.tell("child_gone"),
      }
      Behaviors::same()
    },
    |_context, signal| match signal {
      | Signal::Terminated(_) | Signal::ChildFailed(_) => panic!("a child watched with a message is not signalled"),
      | _ => Behaviors::unhandled(),
    },
  );
  let parent_ref = spec.system_mut().spawn_anonymous(parent, &Props::empty());
  parent_ref.tell(WatchWithMsg::Start);
  probe.expect_msg("child_gone");
  spec.terminate();
}

/// A classic actor that handles nothing.
struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn classic_idle() -> ClassicProps {
  ClassicProps::new(|| Idle)
}

/// A non-`Clone` message sent through `to_classic().to_typed::<T>()` to a
/// typed actor started with `context.spawn_anonymous`.
#[derive(Debug)]
struct NonClonePing {
  value: u32,
}

#[derive(Clone, Debug)]
enum SpawnNonCloneParent {
  Spawn,
}

#[test]
fn a_spawned_typed_actor_receives_raw_non_clone_messages_through_to_classic_to_typed() {
  let mut spec = FraktorSpec::new("AdapterRoundTripNonClone");
  let mut probe = TestProbe::new(spec.system_mut());
  let reply_ref = probe.ref_handle().to_typed::<&'static str>();
  let child_slot: Arc<Mutex<Option<ActorRef<NonClonePing>>>> = Arc::new(Mutex::new(None));
  let child_slot_parent = Arc::clone(&child_slot);
  let parent = Behaviors::receive(move |context, SpawnNonCloneParent::Spawn| {
    let reply = reply_ref.clone();
    let child = context.spawn_anonymous(Behaviors::receive_message(move |message: NonClonePing| {
      if message.value == 42 {
        reply.tell("received_42");
      }
      Behaviors::same()
    }));
    *child_slot_parent.lock().unwrap() = Some(child);
    Behaviors::same()
  });
  let parent_ref = spec.system_mut().spawn_anonymous(parent, &Props::empty());
  parent_ref.tell(SpawnNonCloneParent::Spawn);
  spec.system_mut().run_until_idle();
  let child = child_slot.lock().unwrap().clone().expect("the parent spawned its typed child");
  let round_tripped = child.to_classic().expect("the child runs in a kernel system").to_typed::<NonClonePing>();
  round_tripped.tell(NonClonePing { value: 42 });
  probe.expect_msg("received_42");
  assert!(!is_terminated(&child), "the spawned typed child stays alive after handling its own raw type");
  spec.terminate();
}

#[test]
fn a_spawned_typed_actor_still_fails_on_a_raw_message_of_another_type() {
  let mut spec = FraktorSpec::new("AdapterRoundTripWrongType");
  let child_slot: Arc<Mutex<Option<ActorRef<NonClonePing>>>> = Arc::new(Mutex::new(None));
  let child_slot_parent = Arc::clone(&child_slot);
  let parent = Behaviors::receive(move |context, SpawnNonCloneParent::Spawn| {
    let child = context.spawn_anonymous(Behaviors::receive_message(|_message: NonClonePing| Behaviors::same()));
    *child_slot_parent.lock().unwrap() = Some(child);
    Behaviors::same()
  });
  let parent_ref = spec.system_mut().spawn_anonymous(parent, &Props::empty());
  parent_ref.tell(SpawnNonCloneParent::Spawn);
  spec.system_mut().run_until_idle();
  let child = child_slot.lock().unwrap().clone().expect("the parent spawned its typed child");
  child.to_classic().expect("the child runs in a kernel system").to_typed::<u32>().tell(99);
  spec.system_mut().run_until_idle();
  assert!(is_terminated(&child), "a raw message of another type fails the spawned typed child");
  spec.terminate();
}

// `ActorAdapter.scala:119-121`: a message of another type fails directly with a
// type mismatch error rather than being converted into `MessageAdaptionFailure`,
// so a behavior handling `MessageAdaptionFailure` must not intercept it.
#[test]
fn a_wrong_type_message_is_not_delivered_as_message_adaption_failure() {
  let mut spec = FraktorSpec::new("AdapterWrongTypeNotAdaptionFailure");
  let adaption_failure_seen = Arc::new(AtomicBool::new(false));
  let seen = Arc::clone(&adaption_failure_seen);
  let child = spec.system_mut().spawn_anonymous(
    Behaviors::receive_with_signal(
      |_ctx, _msg: ChildMsg| Behaviors::same(),
      move |_ctx, signal| {
        if matches!(signal, Signal::MessageAdaptionFailure(_)) {
          seen.store(true, Ordering::SeqCst);
          return Behaviors::same();
        }
        Behaviors::unhandled()
      },
    ),
    &Props::empty(),
  );
  child.to_classic().expect("the child runs in a kernel system").to_typed::<u32>().tell(7);
  spec.system_mut().run_until_idle();
  assert!(is_terminated(&child), "wrong-type message must fail the child even when MessageAdaptionFailure is handled");
  assert!(
    !adaption_failure_seen.load(Ordering::SeqCst),
    "wrong-type message must not be converted into Signal::MessageAdaptionFailure"
  );
  spec.terminate();
}

#[test]
fn a_wrong_type_message_is_caught_by_resume_supervision_without_message_adaption_failure() {
  let mut spec = FraktorSpec::new("AdapterWrongTypeResumeSupervision");
  let adaption_failure_seen = Arc::new(AtomicBool::new(false));
  let seen = Arc::clone(&adaption_failure_seen);
  let behavior = Behaviors::supervise(Behaviors::receive_with_signal(
    |_ctx, _msg: ChildMsg| Behaviors::same(),
    move |_ctx, signal| {
      if matches!(signal, Signal::MessageAdaptionFailure(_)) {
        seen.store(true, Ordering::SeqCst);
      }
      Behaviors::unhandled()
    },
  ))
  .on_failure_any(TypedSupervisorStrategy::resume());
  let child = spec.system_mut().spawn_anonymous(behavior, &Props::empty());
  child.to_classic().expect("the child runs in a kernel system").to_typed::<u32>().tell(7);
  spec.system_mut().run_until_idle();
  assert!(!is_terminated(&child), "resume supervision must catch the type mismatch error");
  assert!(
    !adaption_failure_seen.load(Ordering::SeqCst),
    "wrong-type message must not be delivered as Signal::MessageAdaptionFailure"
  );
  spec.terminate();
}

// `Behavior.scala:307-308`: `Behaviors::ignore` returns `same` without casting
// the message, so a wrong-type message is silently ignored.
#[test]
fn a_wrong_type_message_is_ignored_by_behaviors_ignore() {
  let mut spec = FraktorSpec::new("AdapterWrongTypeIgnore");
  let unhandled_seen = Arc::new(AtomicBool::new(false));
  let seen = Arc::clone(&unhandled_seen);
  let listener = spec.system_mut().downgrade().function_ref("unhandled-listener", move |_, message: Message| {
    if message.downcast_ref::<UnhandledMessage>().is_some() {
      seen.store(true, Ordering::SeqCst);
    }
  });
  let event_stream = spec.system_mut().event_stream();
  assert!(event_stream.subscribe(Some(listener.clone()), EventClass::of::<UnhandledMessage>()));

  let child = spec.system_mut().spawn_anonymous(Behaviors::ignore::<ChildMsg>(), &Props::empty());
  child.to_classic().expect("the child runs in a kernel system").to_typed::<u32>().tell(7);
  spec.system_mut().run_until_idle();

  assert!(!is_terminated(&child), "Behaviors::ignore must stay alive on a wrong-type message");
  assert!(!unhandled_seen.load(Ordering::SeqCst), "Behaviors::ignore must not publish UnhandledMessage");
  event_stream.unsubscribe_all(Some(listener));
  spec.terminate();
}

// `Behavior.scala:315-316`: `Behaviors::empty` returns `unhandled` without
// casting the message, publishing the original payload as `UnhandledMessage`.
#[test]
fn a_wrong_type_message_is_published_as_unhandled_by_behaviors_empty() {
  let mut spec = FraktorSpec::new("AdapterWrongTypeEmpty");
  let unhandled_payload = Arc::new(Mutex::new(None));
  let recorded = Arc::clone(&unhandled_payload);
  let listener = spec.system_mut().downgrade().function_ref("unhandled-listener", move |_, message: Message| {
    if let Some(unhandled) = message.downcast_ref::<UnhandledMessage>() {
      *recorded.lock().unwrap() = unhandled.message().downcast_ref::<u32>().copied();
    }
  });
  let event_stream = spec.system_mut().event_stream();
  assert!(event_stream.subscribe(Some(listener.clone()), EventClass::of::<UnhandledMessage>()));

  let child = spec.system_mut().spawn_anonymous(Behaviors::empty::<ChildMsg>(), &Props::empty());
  child.to_classic().expect("the child runs in a kernel system").to_typed::<u32>().tell(7);
  spec.system_mut().run_until_idle();

  assert!(!is_terminated(&child), "Behaviors::empty must stay alive on a wrong-type message");
  assert_eq!(
    *unhandled_payload.lock().unwrap(),
    Some(7),
    "Behaviors::empty must publish the original wrong-type payload as UnhandledMessage"
  );
  event_stream.unsubscribe_all(Some(listener));
  spec.terminate();
}

#[test]
fn a_wrong_type_message_is_published_as_unhandled_by_unsupervised_behaviors_empty() {
  let mut spec = FraktorSpec::new("AdapterWrongTypeEmptyUnsupervised");
  let unhandled_payload = Arc::new(Mutex::new(None));
  let recorded = Arc::clone(&unhandled_payload);
  let listener = spec.system_mut().downgrade().function_ref("unhandled-listener", move |_, message: Message| {
    if let Some(unhandled) = message.downcast_ref::<UnhandledMessage>() {
      *recorded.lock().unwrap() = unhandled.message().downcast_ref::<u32>().copied();
    }
  });
  let event_stream = spec.system_mut().event_stream();
  assert!(event_stream.subscribe(Some(listener.clone()), EventClass::of::<UnhandledMessage>()));

  let child_slot: Arc<Mutex<Option<ActorRef<ChildMsg>>>> = Arc::new(Mutex::new(None));
  let slot = Arc::clone(&child_slot);
  let parent = spec.system_mut().spawn_anonymous(
    Behaviors::receive(move |ctx, ()| {
      *slot.lock().unwrap() = Some(ctx.spawn_anonymous(Behaviors::empty::<ChildMsg>()));
      Behaviors::same()
    }),
    &Props::empty(),
  );
  parent.tell(());
  spec.system_mut().run_until_idle();

  let child = child_slot.lock().unwrap().clone().expect("parent spawned unsupervised empty child");
  child.to_classic().expect("the child runs in a kernel system").to_typed::<u32>().tell(7);
  spec.system_mut().run_until_idle();

  assert!(!is_terminated(&child), "unsupervised Behaviors::empty must stay alive on a wrong-type message");
  assert_eq!(
    *unhandled_payload.lock().unwrap(),
    Some(7),
    "unsupervised Behaviors::empty must publish the original wrong-type payload as UnhandledMessage"
  );
  event_stream.unsubscribe_all(Some(listener));
  spec.terminate();
}

#[test]
fn a_wrong_type_message_fails_group_router() {
  let mut spec = FraktorSpec::new("AdapterWrongTypeGroupRouter");
  let key = ServiceKey::<ChildMsg>::new("wrong-type-group-router");
  let router = spec.system_mut().spawn_anonymous(Routers::group(key).into(), &Props::empty());
  spec.system_mut().run_until_idle();

  router.to_classic().expect("router runs in a kernel system").to_typed::<u32>().tell(7);
  spec.system_mut().run_until_idle();

  assert!(is_terminated(&router), "group router must fail on a wrong-type message instead of routing/stashing it");
  spec.terminate();
}
