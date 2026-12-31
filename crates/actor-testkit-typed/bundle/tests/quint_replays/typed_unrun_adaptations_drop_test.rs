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

//! The drops of the functions that adapt a message for a typed actor on worker threads, together
//! with the value that each of them is to adapt (#3915).
//!
//! Before the fix two values that panic end the process, so each case runs in a child process.

use std::{result, sync::Arc, time::Duration};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};

use crate::{
  frail::{in_child_process, Frail, Journal},
  worker_system::WorkerSystem,
};

/// Asks for an `A`.
#[derive(Clone)]
struct Question<A>(ActorRef<A>);

/// What the asker is told, and what its functions adapt to.
#[derive(Clone, Copy)]
enum Command {
  Go,
  Stop,
}

/// Lets an actor run `go`, and handle all that follows from it.
fn run_asker(go: impl Fn(&mut dyn ActorContext<Command>) -> Behavior<Command> + Send + Sync + 'static) {
  let behavior = Behaviors::receive(move |ctx, command| match command {
    | Command::Go => go(ctx),
    | Command::Stop => Behaviors::stopped(),
  });
  drop(WorkerSystem::<()>::start("TypedUnrunAdaptations", |_| {
    Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
      ctx.spawn_anonymous(behavior.clone()).tell(Command::Go);
      Behaviors::empty()
    })
  }));
}

fn limit() -> Duration {
  WorkerSystem::<()>::limit()
}

#[test]
fn an_answer_that_comes_after_a_stop_drops_apart_from_its_mapper() {
  let name = "typed_unrun_adaptations_drop_test::an_answer_that_comes_after_a_stop_drops_apart_from_its_mapper";
  in_child_process(name, || {
    let journal = Arc::new(Journal::default());
    let of_asker = Arc::clone(&journal);
    run_asker(move |ctx| {
      let (value, of_answer, asker) = (Frail::new(&of_asker), Arc::clone(&of_asker), ctx.self_ref());
      let target = ctx.spawn_anonymous(Behaviors::receive_message(move |question: Question<Frail>| {
        let answer = Frail::new(&of_answer);
        of_answer.arm();
        // The answer is behind the stop, so nobody adapts it.
        asker.tell(Command::Stop);
        question.0.tell(answer);
        Behaviors::same()
      }));
      ctx.ask(&target, limit(), Question, move |_: result::Result<Frail, _>| {
        value.touch();
        Command::Stop
      });
      Behaviors::same()
    });
    assert_eq!(journal.dropped(), 2, "the answer, and the function that would adapt it");
  });
}

#[test]
fn a_mapper_that_panics_keeps_the_panic_of_its_own_drop_inside() {
  let name = "typed_unrun_adaptations_drop_test::a_mapper_that_panics_keeps_the_panic_of_its_own_drop_inside";
  in_child_process(name, || {
    let journal = Arc::new(Journal::default());
    let of_asker = Arc::clone(&journal);
    run_asker(move |ctx| {
      let target = ctx.spawn_anonymous(Behaviors::receive_message(|question: Question<u32>| {
        question.0.tell(1);
        Behaviors::same()
      }));
      let (value, of_mapper) = (Frail::new(&of_asker), Arc::clone(&of_asker));
      ctx.ask(&target, limit(), Question, move |_: result::Result<u32, _>| {
        value.touch();
        of_mapper.note("mapper ran");
        of_mapper.arm();
        panic!("the mapper of an answer panics (expected)")
      });
      Behaviors::same()
    });
    assert_eq!((journal.count("mapper ran"), journal.dropped()), (1, 1));
  });
}

#[test]
fn a_request_that_cannot_be_made_drops_the_mapper_of_its_answer_by_itself() {
  let name =
    "typed_unrun_adaptations_drop_test::a_request_that_cannot_be_made_drops_the_mapper_of_its_answer_by_itself";
  in_child_process(name, || {
    // The second ask has failed before its request is made.
    for timeout in [limit(), Duration::ZERO] {
      let journal = Arc::new(Journal::default());
      let of_asker = Arc::clone(&journal);
      run_asker(move |ctx| {
        let target = ctx.spawn_anonymous(Behaviors::ignore());
        let value = Frail::new(&of_asker);
        of_asker.arm();
        let make = |_| -> Question<u32> { panic!("the request cannot be made (expected)") };
        ctx.ask(&target, timeout, make, move |_: result::Result<u32, _>| {
          value.touch();
          Command::Stop
        });
        Behaviors::same()
      });
      assert_eq!(journal.dropped(), 1, "a timeout of {timeout:?}");
    }
  });
}

#[test]
fn a_message_that_waits_for_its_adapter_drops_apart_from_the_function() {
  let name = "typed_unrun_adaptations_drop_test::a_message_that_waits_for_its_adapter_drops_apart_from_the_function";
  in_child_process(name, || {
    let journal = Arc::new(Journal::default());
    let of_actor = Arc::clone(&journal);
    run_asker(move |ctx| {
      let value = Frail::new(&of_actor);
      let adapter = ctx.spawn_message_adapter(move |_: Frail| {
        value.touch();
        Command::Stop
      });
      adapter.tell(Frail::new(&of_actor));
      of_actor.arm();
      Behaviors::stopped()
    });
    assert_eq!(journal.dropped(), 2, "the message, and the function of the adapter");
  });
}

#[test]
fn a_stop_drops_the_function_of_each_spawned_adapter_by_itself() {
  let name = "typed_unrun_adaptations_drop_test::a_stop_drops_the_function_of_each_spawned_adapter_by_itself";
  in_child_process(name, || {
    let journal = Arc::new(Journal::default());
    let of_actor = Arc::clone(&journal);
    run_asker(move |ctx| {
      for value in [Frail::new(&of_actor), Frail::new(&of_actor)] {
        let _adapter = ctx.spawn_message_adapter(move |_: u32| {
          value.touch();
          Command::Stop
        });
      }
      of_actor.arm();
      Behaviors::stopped()
    });
    assert_eq!(journal.dropped(), 2);
  });
}

#[test]
fn a_message_adapter_replaces_the_one_of_the_same_type_whose_drop_panics() {
  let name = "typed_unrun_adaptations_drop_test::a_message_adapter_replaces_the_one_of_the_same_type_whose_drop_panics";
  in_child_process(name, || {
    let journal = Arc::new(Journal::default());
    let of_actor = Arc::clone(&journal);
    run_asker(move |ctx| {
      let mut adapt = || {
        let value = Frail::new(&of_actor);
        ctx.message_adapter(move |_: u32| {
          value.touch();
          Command::Stop
        })
      };
      let _first = adapt();
      of_actor.arm();
      let _second = adapt();
      of_actor.note("goes on");
      Behaviors::stopped()
    });
    assert_eq!((journal.dropped(), journal.count("goes on")), (2, 1));
  });
}
