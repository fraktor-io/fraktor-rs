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

//! The drops of the values of a user that no running behavior owns (#3915): what a recipe, a router
//! that is still being built, a list of extensions, and the state of a durable queue hold.
//!
//! Before the fix two values that panic end the process, so each case runs in a child process.

use std::{
  any::Any,
  convert::Infallible,
  future::ready,
  num::NonZeroU32,
  panic::{catch_unwind, AssertUnwindSafe},
  result,
  sync::Arc,
  task::{Context, Poll, Waker},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{extension::ExtensionError, supervision::ActorError};
use fraktor_actor_typed_kernel::{
  actor_system::ActorSystem,
  behavior::{Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget, Signal},
  context::{ActorContext, AskRequest, PipeToSelfRequest},
  delivery::durable_producer_queue::NO_QUALIFIER,
  extension::{Extension, ExtensionId, TypedExtensionsSetup},
  routing::Routers,
};
use fraktor_testkit_typed::behavior_test_kit::TestInbox;

use crate::{
  frail::{in_child_process, Frail, Journal},
  kept_deliveries::two_messages,
};

const MAPPER_PANIC: &str = "the mapper of a piped result panics (expected)";

struct Passing;

impl BehaviorInterceptor<u32> for Passing {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<u32>,
    message: u32,
    target: &ReceiveTarget<'_, u32>,
  ) -> result::Result<PartialReceive<u32>, ActorError> {
    target.apply(ctx, message)
  }
}

/// An extension that no system loads.
struct Unloaded(#[expect(dead_code, reason = "only its drop matters")] Frail);

impl Extension for Unloaded {}

impl ExtensionId for Unloaded {
  type Ext = Self;

  fn create_extension(&self, _system: &ActorSystem<Infallible>) -> result::Result<Self, ExtensionError> {
    Err(ExtensionError::new("Unloaded", "nobody loads it"))
  }
}

/// An ask whose request and mapper own a value each.
fn ask(target: &TestInbox<Arc<Frail>>, journal: &Arc<Journal>) -> AskRequest<()> {
  let (request, of_mapper) = (Arc::new(Frail::new(journal)), Frail::new(journal));
  let mapper = move |_reply: result::Result<u32, _>| of_mapper.touch();
  AskRequest::new(target.actor_ref(), Duration::from_secs(1), move |_reply_to| request, mapper)
}

/// A behavior whose two functions own a value each.
fn handlers(journal: &Arc<Journal>) -> Behavior<u32> {
  let (on_message, on_signal) = (Frail::new(journal), Frail::new(journal));
  Behaviors::receive_with_signal(
    move |_ctx, _message| {
      on_message.touch();
      Behaviors::same()
    },
    move |_ctx, _signal: &Signal| {
      on_signal.touch();
      Behaviors::same()
    },
  )
}

#[test]
fn the_last_handle_of_a_behavior_drops_both_handlers_by_themselves() {
  let name = "typed_unused_values_drop_test::the_last_handle_of_a_behavior_drops_both_handlers_by_themselves";
  in_child_process(name, || {
    let journal = Arc::new(Journal::default());
    let recipe = handlers(&journal);
    let of_actor = recipe.clone();
    journal.arm();
    drop(of_actor);
    assert_eq!(journal.dropped(), 0, "the recipe still needs the handlers");
    drop(recipe);
    assert_eq!(journal.dropped(), 2);
  });
}

#[test]
fn an_unused_interception_drops_its_function_apart_from_the_behavior_inside_it() {
  let name =
    "typed_unused_values_drop_test::an_unused_interception_drops_its_function_apart_from_the_behavior_inside_it";
  in_child_process(name, || {
    let journal = Arc::new(Journal::default());
    let value = Frail::new(&journal);
    let make = move || {
      value.touch();
      Passing
    };
    let intercepted = Behaviors::intercept(make, handlers(&journal));
    journal.arm();
    drop(intercepted);
    assert_eq!(journal.dropped(), 3);
  });
}

#[test]
fn an_unused_pool_drops_its_functions_apart_from_its_behavior() {
  in_child_process("typed_unused_values_drop_test::an_unused_pool_drops_its_functions_apart_from_its_behavior", || {
    let journal = Arc::new(Journal::default());
    let (mapping, predicate) = (Frail::new(&journal), Frail::new(&journal));
    let router = Routers::pool(1, handlers(&journal))
      .with_consistent_hashing_routing(NonZeroU32::MIN, move |_| mapping.text())
      .with_broadcast_predicate(move |_| predicate.text().is_empty());
    journal.arm();
    drop(router);
    assert_eq!(journal.dropped(), 4);
  });
}

#[test]
fn an_unsent_ask_drops_its_request_apart_from_its_mapper() {
  in_child_process("typed_unused_values_drop_test::an_unsent_ask_drops_its_request_apart_from_its_mapper", || {
    let journal = Arc::new(Journal::default());
    let ask = ask(&TestInbox::<Arc<Frail>>::new(), &journal);
    journal.arm();
    drop(ask);
    assert_eq!(journal.dropped(), 2);
  });
}

#[test]
fn an_unsent_ask_drops_each_mapper_of_its_target_by_itself() {
  in_child_process("typed_unused_values_drop_test::an_unsent_ask_drops_each_mapper_of_its_target_by_itself", || {
    let journal = Arc::new(Journal::default());
    let (first, second) = (Frail::new(&journal), Frail::new(&journal));
    let ask = ask(&TestInbox::<Arc<Frail>>::new(), &journal).map_target(move |()| first.text());
    let ask = ask.map_target(move |text| text + &second.text());
    journal.arm();
    drop(ask);
    assert_eq!(journal.dropped(), 4, "the request, its mapper, and both functions around it");
  });
}

#[test]
fn a_sent_ask_drops_its_message_apart_from_its_mapper() {
  in_child_process("typed_unused_values_drop_test::a_sent_ask_drops_its_message_apart_from_its_mapper", || {
    let journal = Arc::new(Journal::default());
    let (target, reply_to) = (TestInbox::<Arc<Frail>>::new(), TestInbox::<Box<dyn Any + Send>>::new());
    let sent = ask(&target, &journal).send(reply_to.actor_ref().clone());
    drop(target.receive_message());
    journal.arm();
    drop(sent);
    assert_eq!(journal.dropped(), 2);
  });
}

#[test]
fn an_unused_pipe_drops_its_future_apart_from_its_mapper() {
  in_child_process("typed_unused_values_drop_test::an_unused_pipe_drops_its_future_apart_from_its_mapper", || {
    let journal = Arc::new(Journal::default());
    let (of_future, of_mapper) = (Frail::new(&journal), Frail::new(&journal));
    let future = async move {
      of_future.touch();
      Ok::<u32, ()>(1)
    };
    let pipe = PipeToSelfRequest::new(future, move |_| of_mapper.touch());
    journal.arm();
    drop(pipe);
    assert_eq!(journal.dropped(), 2);
  });
}

#[test]
fn an_unused_pipe_drops_each_mapper_of_its_target_by_itself() {
  in_child_process("typed_unused_values_drop_test::an_unused_pipe_drops_each_mapper_of_its_target_by_itself", || {
    let journal = Arc::new(Journal::default());
    let (of_mapper, first, second) = (Frail::new(&journal), Frail::new(&journal), Frail::new(&journal));
    let pipe = PipeToSelfRequest::new(ready(Ok::<u32, ()>(1)), move |_| of_mapper.touch());
    let pipe = pipe.map_target(move |()| first.text()).map_target(move |text| text + &second.text());
    journal.arm();
    drop(pipe);
    assert_eq!(journal.dropped(), 3, "the mapper, and both functions around it");
  });
}

#[test]
fn a_piped_mapper_that_panics_drops_the_function_around_it_by_itself() {
  let name = "typed_unused_values_drop_test::a_piped_mapper_that_panics_drops_the_function_around_it_by_itself";
  in_child_process(name, || {
    let journal = Arc::new(Journal::default());
    let around = Frail::new(&journal);
    let pipe = PipeToSelfRequest::new(ready(Ok::<u32, ()>(1)), |_| -> u32 { panic!("{MAPPER_PANIC}") });
    let mut adapted = pipe.map_target(move |_| around.touch()).into_future();
    let Poll::Ready(adapt) = adapted.as_mut().poll(&mut Context::from_waker(Waker::noop())) else {
      panic!("the future is ready");
    };
    journal.arm();
    let panic = catch_unwind(AssertUnwindSafe(adapt)).expect_err("the mapper panics");
    assert_eq!(panic.downcast_ref::<String>().map(String::as_str), Some(MAPPER_PANIC));
    assert_eq!(journal.dropped(), 1);
  });
}

#[test]
fn a_list_of_extensions_drops_each_of_them_by_itself() {
  in_child_process("typed_unused_values_drop_test::a_list_of_extensions_drops_each_of_them_by_itself", || {
    let journal = Arc::new(Journal::default());
    let extension = || Unloaded(Frail::new(&journal));
    let setup = TypedExtensionsSetup::new()
      .with_library_extension(extension())
      .with_library_extension(extension())
      .with_extension(extension())
      .with_extension(extension());
    journal.arm();
    drop(setup);
    assert_eq!(journal.dropped(), 4);
  });
}

#[test]
fn a_durable_queue_drops_each_message_of_its_state_by_itself() {
  in_child_process("typed_unused_values_drop_test::a_durable_queue_drops_each_message_of_its_state_by_itself", || {
    let journal = Arc::new(Journal::default());
    let (kept, confirmed) = (two_messages(&journal), two_messages(&journal));
    journal.arm();
    drop(kept);
    assert_eq!(journal.dropped(), 2, "the state drops both messages");
    let confirmed = confirmed.confirmed(2, NO_QUALIFIER, 0);
    assert_eq!(journal.dropped(), 4, "a confirmation drops both messages");
    assert_eq!((confirmed.highest_confirmed_seq_nr, confirmed.unconfirmed.len()), (2, 0));
  });
}
