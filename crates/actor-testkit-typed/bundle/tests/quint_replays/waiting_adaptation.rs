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

//! Actors with functions that are to adapt a message for them, and that go without doing so (#3915).
//!
//! What is to be adapted reaches the mailbox while the actor handles the command that ends it, so it
//! is always behind the end.

use std::{
  future::ready,
  sync::{Arc, Mutex, PoisonError},
  time::Duration,
};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::{ActorContext, AskRequest, PipeToSelfRequest},
};

use crate::{
  ending_typed_behavior::{Command, Ending, Surface},
  frail::{Frail, Journal},
};

const NEVER: Duration = Duration::from_secs(3600);

/// Asks for a value.
#[derive(Clone)]
struct Question(ActorRef<Frail>);

/// A function of the user that owns a value.
fn function<M: 'static>(journal: &Arc<Journal>) -> impl Fn(M) -> Command + Send + Sync + 'static {
  let value = Frail::new(journal);
  move |_| {
    value.touch();
    Command::Ping
  }
}

/// Runs `last` in the turn that ends the behavior.
fn ending(
  next: Behavior<Command>,
  last: impl Fn(&mut dyn ActorContext<Command>) + Send + Sync + 'static,
) -> Behavior<Command> {
  Behaviors::receive(move |ctx: &mut dyn ActorContext<Command>, command| {
    if !matches!(command, Command::Quit | Command::Fail | Command::Replace) {
      return Behaviors::same();
    }
    last(ctx);
    match command {
      | Command::Quit => Behaviors::stopped(),
      | Command::Replace => next.clone(),
      | _ => Behaviors::same(),
    }
  })
}

/// Asks an actor that keeps the question, and answers in its place behind the stop. The function that
/// maps the answer and the one around it own a value each.
fn asking(ctx: &mut dyn ActorContext<Command>, journal: &Arc<Journal>, next: Behavior<Command>) -> Behavior<Command> {
  let asker = Arc::new(Mutex::new(None));
  let of_answerer = Arc::clone(&asker);
  let answerer = ctx.spawn_anonymous(Behaviors::receive_message(move |question: Question| {
    of_answerer.lock().unwrap_or_else(PoisonError::into_inner).replace(question.0);
    Behaviors::same()
  }));
  let mapper = Frail::new(journal);
  let request = AskRequest::new(&answerer, NEVER, Question, move |_| mapper.touch());
  ctx.ask_erased(request.map_target(function(journal)));
  let journal = Arc::clone(journal);
  ending(next, move |_| {
    let asker = asker.lock().unwrap_or_else(PoisonError::into_inner).take();
    asker.expect("the question has come").tell(Frail::new(&journal));
  })
}

/// Makes an ask whose request panics. Both of its functions own a value.
fn ask_in_vain(ctx: &mut dyn ActorContext<Command>, target: &ActorRef<Question>, journal: &Arc<Journal>) {
  let mapper = Frail::new(journal);
  let make = |_| -> Question { panic!("the request cannot be made (expected)") };
  let request = AskRequest::new(target, NEVER, make, move |_: Result<Frail, _>| mapper.touch());
  ctx.ask_erased(request.map_target(function(journal)));
}

/// Pipes a result that the actor finds behind its stop. The result, the function that maps it and the
/// one around it own a value each.
fn pipe(ctx: &mut dyn ActorContext<Command>, journal: &Arc<Journal>) {
  let mapper = Frail::new(journal);
  let request = PipeToSelfRequest::new(ready(Ok::<_, ()>(Frail::new(journal))), move |_| mapper.touch());
  ctx.pipe_to_self_erased(request.map_target(function(journal)));
}

/// Pipes a result whose function panics as it has its turn. Both functions around it own a value.
fn pipe_in_vain(ctx: &mut dyn ActorContext<Command>, journal: &Arc<Journal>) {
  let mapper = |_| panic!("the mapper of a piped result panics (expected)");
  let request = PipeToSelfRequest::<()>::new(ready(Ok::<u32, ()>(1)), mapper);
  ctx.pipe_to_self_erased(request.map_target(function(journal)).map_target(function(journal)));
}

/// Registers a function for each of two types, in the place of the one that is there.
fn register(ctx: &mut dyn ActorContext<Command>, journal: &Arc<Journal>) {
  let _for_u32 = ctx.message_adapter(function::<u32>(journal));
  let _for_u64 = ctx.message_adapter(function::<u64>(journal));
}

/// The behavior whose functions wait as `surface` says until it goes as `how` says. `next` is the one
/// behind it.
pub(crate) fn adapting(
  ctx: &mut dyn ActorContext<Command>,
  journal: &Arc<Journal>,
  (surface, how): (Surface, Ending),
  next: Behavior<Command>,
) -> Behavior<Command> {
  let of_actor = Arc::clone(journal);
  match surface {
    | Surface::LateAnswer => asking(ctx, journal, next),
    | Surface::RefusedRequest => {
      let target = ctx.spawn_anonymous(Behaviors::ignore());
      ending(next, move |ctx| ask_in_vain(ctx, &target, &of_actor))
    },
    | Surface::PipedResult if how == Ending::Fail => ending(next, move |ctx| pipe_in_vain(ctx, &of_actor)),
    | Surface::PipedResult => ending(next, move |ctx| pipe(ctx, &of_actor)),
    | Surface::AdaptedMessage => {
      let adapter = ctx.spawn_message_adapter(function::<Frail>(journal));
      ending(next, move |_| adapter.tell(Frail::new(&of_actor)))
    },
    | Surface::SpawnedAdapters => {
      let _for_u32 = ctx.spawn_message_adapter(function::<u32>(journal));
      let _for_u64 = ctx.spawn_message_adapter(function::<u64>(journal));
      ending(next, |_| {})
    },
    | Surface::RegisteredAdapters => {
      register(ctx, journal);
      ending(next, move |ctx| {
        if how == Ending::Replace {
          register(ctx, &of_actor);
        }
      })
    },
    | other => panic!("{other:?} holds no function that adapts a message"),
  }
}
