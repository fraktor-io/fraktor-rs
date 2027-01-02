// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! The drop of a behavior that never runs, because its factory panics or its spawn is refused (#4214).
//!
//! The value that the behavior owns goes while that first panic unwinds, and its drop panics as well.
//! Before the fix this ends the process, so each case runs in a child process. The parent of the actor
//! has to hear of the first panic.

use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  result,
  sync::Arc,
};

use fraktor_actor_kernel::kernel::actor::{error::ActorCreationError, supervision::ActorError};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::{classic::ClassicActorContextOps, typed::TypedActorContextOps},
  behavior::{Behavior, BehaviorInterceptor, Behaviors, ExtensibleBehavior, PartialReceive, ReceiveTarget, Signal},
  context::ActorContext,
  props::Props,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

use crate::frail::{in_child_process, Frail, Journal};

const FACTORY_PANIC: &str = "the factory panics (expected)";

type Made = Behavior<()>;

/// A behavior that handles its messages itself, and owns a value.
struct Extensible(#[expect(dead_code, reason = "only its drop matters")] Frail);

impl ExtensibleBehavior<()> for Extensible {
  fn receive(&self, _ctx: &mut dyn ActorContext<()>, _message: ()) -> result::Result<Made, ActorError> {
    Ok(Behaviors::same())
  }

  fn receive_signal(&self, _ctx: &mut dyn ActorContext<()>, _signal: &Signal) -> result::Result<Made, ActorError> {
    Ok(Behaviors::unhandled())
  }
}

/// Lets every message through, and owns a value.
struct Passing(#[expect(dead_code, reason = "only its drop matters")] Frail);

impl BehaviorInterceptor<()> for Passing {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<()>,
    message: (),
    target: &ReceiveTarget<'_, ()>,
  ) -> result::Result<PartialReceive<()>, ActorError> {
    target.apply(ctx, message)
  }
}

/// A behavior whose factory owns a value and panics.
fn panicking(journal: &Arc<Journal>) -> Made {
  let value = Frail::new(journal);
  Behaviors::setup(move |_ctx| {
    value.touch();
    panic!("{FACTORY_PANIC}")
  })
}

/// A behavior whose factory owns a value and works.
fn deferred(journal: &Arc<Journal>) -> Made {
  let value = Frail::new(journal);
  Behaviors::setup(move |_ctx| {
    value.touch();
    Behaviors::empty()
  })
}

fn intercepted(journal: &Arc<Journal>, nested: Made) -> Made {
  let value = Frail::new(journal);
  Behaviors::intercept(move || Passing(value.clone()), nested)
}

/// Makes a behavior that owns values.
type Make = fn(&Arc<Journal>) -> Made;

/// Every kind of behavior that owns values, and how many it owns.
const KINDS: [(&str, Make, usize); 5] = [
  ("deferred", deferred, 1),
  ("extensible", |journal| Behavior::from_extensible(Arc::new(Extensible(Frail::new(journal)))), 1),
  ("stopped", |journal| Behaviors::stopped_with_post_stop(touching(journal)), 1),
  ("receive", |journal| Behaviors::receive_message_with_same(handling(journal)), 1),
  ("intercepted", |journal| intercepted(journal, deferred(journal)), 2),
];

fn touching(journal: &Arc<Journal>) -> impl Fn() + Send + Sync + 'static {
  let value = Frail::new(journal);
  move || value.touch()
}

fn handling(journal: &Arc<Journal>) -> impl Fn(()) + Send + Sync + 'static {
  let value = Frail::new(journal);
  move |()| value.touch()
}

/// Spawns, watches and wakes `child`, and reports the failure that ends it.
fn parent(child: Made, heard: ActorRef<String>) -> Made {
  Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
    let child = ctx.spawn(child.clone(), "child");
    ctx.watch(&child);
    child.tell(());
    let heard = heard.clone();
    Behaviors::receive_signal(move |_ctx, signal: &Signal| {
      match signal {
        | Signal::ChildFailed(failed) => heard.tell(failed.cause().message().unwrap_or_default().to_owned()),
        | Signal::Terminated(_) => heard.tell("no failure".to_owned()),
        | _ => return Behaviors::unhandled(),
      }
      Behaviors::same()
    })
  })
}

/// Runs the test `name` in a process of its own, and returns what it has to hear there: the actor of
/// `behavior` fails with a panic that says `text`, `values` values are gone, and the system goes on.
fn fails_with(name: &str, text: &str, values: usize, behavior: impl FnOnce(Arc<Journal>) -> Made) {
  in_child_process(&format!("typed_failed_start_drop_test::{name}"), || {
    let journal = Arc::new(Journal::default());
    let kit = ActorTestKit::create();
    let heard = kit.create_test_probe::<String>();
    kit.spawn(parent(behavior(Arc::clone(&journal)), heard.actor_ref().clone()));
    let failure = heard.receive_message();
    let dropped = journal.dropped();
    // A value that stays behind must not hide an assertion that fails.
    journal.disarm();
    assert!(failure.contains(text), "the parent hears [{failure}]");
    assert_eq!(dropped, values, "the values that go");
    let next = Behaviors::receive_message_with_same(move |heard: ActorRef<String>| heard.tell("alive".to_owned()));
    kit.spawn(next).tell(heard.actor_ref().clone());
    heard.expect_message("alive".to_owned());
  });
}

/// An actor that runs `turn` for its only message. The values of `turn` are armed when it starts.
fn in_turn(
  journal: Arc<Journal>,
  turn: impl Fn(&Arc<Journal>, &mut dyn ActorContext<()>) -> Made + Send + Sync + 'static,
) -> Made {
  Behaviors::receive(move |ctx: &mut dyn ActorContext<()>, ()| {
    journal.arm();
    turn(&journal, ctx)
  })
}

/// The text of the panic of `spawn`.
fn refusal_of(spawn: impl FnOnce()) -> String {
  let payload = catch_unwind(AssertUnwindSafe(spawn)).expect_err("the spawn is refused");
  payload.downcast_ref::<String>().cloned().expect("the refusal has a text")
}

#[test]
fn a_returned_behavior_whose_factory_panics_fails_its_actor() {
  fails_with("a_returned_behavior_whose_factory_panics_fails_its_actor", FACTORY_PANIC, 1, |journal| {
    in_turn(journal, |journal, _ctx| panicking(journal))
  });
}

#[test]
fn a_behavior_that_a_first_factory_returns_fails_its_actor() {
  fails_with("a_behavior_that_a_first_factory_returns_fails_its_actor", FACTORY_PANIC, 1, |journal| {
    Behaviors::setup(move |_ctx| {
      journal.arm();
      panicking(&journal)
    })
  });
}

#[test]
fn a_returned_interception_whose_inner_factory_panics_fails_its_actor() {
  let name = "a_returned_interception_whose_inner_factory_panics_fails_its_actor";
  // The function that makes the interceptor, the interceptor, and the factory own a value each.
  fails_with(name, FACTORY_PANIC, 3, |journal| {
    in_turn(journal, |journal, _ctx| intercepted(journal, panicking(journal)))
  });
}

#[test]
fn an_interceptor_around_a_factory_that_panics_later_fails_its_actor() {
  let name = "an_interceptor_around_a_factory_that_panics_later_fails_its_actor";
  // The start of the interception drops the function that made it, so its value is not armed.
  fails_with(name, FACTORY_PANIC, 2, |journal| {
    Behaviors::receive(move |ctx: &mut dyn ActorContext<()>, ()| {
      let started = intercepted(&journal, Behaviors::empty()).start(ctx).expect("the interception starts");
      let later = started.map_innermost(&mut |_| panicking(&journal));
      drop(started);
      journal.arm();
      later
    })
  });
}

#[test]
fn a_chain_of_factories_that_panics_in_canonicalize_fails_its_actor() {
  let name = "a_chain_of_factories_that_panics_in_canonicalize_fails_its_actor";
  // The first factory is the current behavior while the second one runs. Each of them owns a value.
  fails_with(name, FACTORY_PANIC, 2, |journal| {
    in_turn(journal, |journal, ctx| {
      let (value, of_second) = (Frail::new(journal), Arc::clone(journal));
      let first = Behaviors::setup(move |_ctx| {
        value.touch();
        panicking(&of_second)
      });
      first.canonicalize(&Behaviors::empty(), ctx).unwrap_or_else(|error| panic!("the factory returns {error}"))
    })
  });
}

#[test]
fn a_child_with_a_taken_name_fails_its_parent() {
  let name = "a_child_with_a_taken_name_fails_its_parent";
  fails_with(name, "actor name [taken] is not unique!", 1, |journal| {
    in_turn(journal, |journal, ctx| {
      ctx.spawn(Behaviors::ignore::<()>(), "taken");
      ctx.spawn(deferred(journal), "taken");
      Behaviors::same()
    })
  });
}

#[test]
fn a_child_with_an_illegal_name_fails_its_parent() {
  let name = "a_child_with_an_illegal_name_fails_its_parent";
  fails_with(name, "Invalid actor path element [no name], illegal character [ ]", 1, |journal| {
    in_turn(journal, |journal, ctx| {
      ctx.spawn(deferred(journal), "no name");
      Behaviors::same()
    })
  });
}

#[test]
fn every_kind_of_behavior_is_dropped_by_itself_when_its_name_is_refused() {
  let name = "every_kind_of_behavior_is_dropped_by_itself_when_its_name_is_refused";
  // The five children own six values. A catcher around each spawn does not help without the fix.
  fails_with(name, "every refusal was heard", 6, |journal| {
    in_turn(journal, |journal, ctx| {
      for (kind, make, values) in KINDS {
        let gone = journal.dropped();
        let child = make(journal);
        let refusal = refusal_of(|| drop(ctx.spawn(child, "")));
        assert!(refusal.contains("must not be empty"), "{kind}: {refusal}");
        assert_eq!(journal.dropped() - gone, values, "{kind}");
      }
      panic!("every refusal was heard")
    })
  });
}

#[test]
fn an_anonymous_child_without_a_mailbox_fails_its_parent() {
  let name = "an_anonymous_child_without_a_mailbox_fails_its_parent";
  fails_with(name, "no-such-mailbox", 1, |journal| {
    in_turn(journal, |journal, ctx| {
      ctx.spawn_anonymous_with_props(deferred(journal), Props::empty().with_mailbox_from_config("no-such-mailbox"));
      Behaviors::same()
    })
  });
}

/// Checks that `refuse` answers each kind of behavior with an error that says `text`.
fn is_refused(journal: &Arc<Journal>, text: &str, mut refuse: impl FnMut(Made) -> Option<ActorCreationError>) {
  for (kind, make, values) in KINDS {
    let gone = journal.dropped();
    let refusal = refuse(make(journal)).expect("the spawn is refused").to_string();
    assert!(refusal.contains(text), "{kind}: {refusal}");
    assert_eq!(journal.dropped() - gone, values, "{kind}");
  }
}

#[test]
fn a_refused_system_actor_is_an_error() {
  in_child_process("typed_failed_start_drop_test::a_refused_system_actor_is_an_error", || {
    let journal = Arc::new(Journal::default());
    let kit = ActorTestKit::create();
    journal.arm();
    is_refused(&journal, "illegal character [ ]", |behavior| kit.system().system_actor_of(behavior, "no name").err());
    journal.disarm();
  });
}

#[test]
fn a_refused_child_of_a_classic_context_is_an_error() {
  let name = "a_refused_child_of_a_classic_context_is_an_error";
  fails_with(name, "every refusal was an error", 6, |journal| {
    in_turn(journal, |journal, ctx| {
      ctx.spawn(Behaviors::ignore::<()>(), "taken");
      is_refused(journal, "actor name [taken] is not unique!", |behavior| {
        let spawned = ctx.to_classic(|classic| classic.spawn(behavior, "taken", &Props::empty()));
        spawned.expect("the actor runs in a system").err()
      });
      panic!("every refusal was an error")
    })
  });
}
