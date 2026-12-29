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

//! Ported from Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`),
//! `actor-typed-tests/src/test/java/jdocs/org/apache/pekko/typed/StashDocTest.java`,
//! with the `DataAccess` actor of `StashDocSample.java` next to it.
//!
//! The Java `DataAccess` keeps its `ActorContext` in a field. Here each
//! handler borrows the context for its message. A handler of the last
//! `onMessage(Command.class, ..)` is the last arm of a `match`, and a Java
//! behavior without one gives the message back as [`PartialReceive::Unhandled`].

use std::{
  future::{ready, Future},
  pin::Pin,
  sync::Arc,
};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, PartialReceive},
  context::ActorContext,
  stash::StashBuffer,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

/// `org.apache.pekko.Done`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Done;

/// `CompletionStage`, whose failure is the message of its exception.
type CompletionStage<T> = Pin<Box<dyn Future<Output = Result<T, String>> + Send>>;

/// `DB` (`StashDocSample.java:30-34`).
trait Db: Send + Sync {
  fn save(&self, id: &str, value: &str) -> CompletionStage<Done>;
  fn load(&self, id: &str) -> CompletionStage<String>;
}

/// `DataAccess.Command` (`StashDocSample.java:42-54`).
#[derive(Clone)]
enum Command {
  Save { payload: String, reply_to: ActorRef<Done> },
  Get { reply_to: ActorRef<String> },
  InitialState(String),
  SaveSuccess,
  DbError(String),
}

/// `DataAccess` (`StashDocSample.java:40-152`).
#[derive(Clone)]
struct DataAccess {
  buffer: StashBuffer<Command>,
  id: String,
  db: Arc<dyn Db>,
}

impl DataAccess {
  fn create(id: &str, db: Arc<dyn Db>) -> Behavior<Command> {
    let id = id.to_owned();
    Behaviors::with_stash(100, move |buffer| {
      let this = Self { buffer, id: id.clone(), db: Arc::clone(&db) };
      Behaviors::setup(move |context: &mut dyn ActorContext<Command>| {
        context.pipe_to_self(this.db.load(&this.id), |result| match result {
          | Ok(value) => Command::InitialState(value),
          | Err(cause) => Command::DbError(cause.to_string()),
        });
        this.start()
      })
    })
  }

  fn start(&self) -> Behavior<Command> {
    let this = self.clone();
    Behaviors::receive(move |context, command| match command {
      // now we are ready to handle stashed messages if any
      | Command::InitialState(value) => this.buffer.unstash_all(context, this.active(value)),
      | Command::DbError(cause) => panic!("{cause}"),
      | other => this.stash_other_command(other),
    })
  }

  fn active(&self, state: String) -> Behavior<Command> {
    let this = self.clone();
    Behaviors::receive_partial(move |context, command| match command {
      | Command::Get { reply_to } => {
        reply_to.tell(state.clone());
        PartialReceive::Handled(Behaviors::same())
      },
      | Command::Save { payload, reply_to } => {
        context.pipe_to_self(this.db.save(&this.id, &payload), |result| match result {
          | Ok(Done) => Command::SaveSuccess,
          | Err(cause) => Command::DbError(cause.to_string()),
        });
        PartialReceive::Handled(this.saving(payload, reply_to))
      },
      | other => PartialReceive::Unhandled(other),
    })
  }

  fn saving(&self, state: String, reply_to: ActorRef<Done>) -> Behavior<Command> {
    let this = self.clone();
    Behaviors::receive(move |context, command| match command {
      | Command::SaveSuccess => {
        reply_to.tell(Done);
        this.buffer.unstash_all(context, this.active(state.clone()))
      },
      | Command::DbError(cause) => panic!("{cause}"),
      | other => this.stash_other_command(other),
    })
  }

  /// Stashes a message for later processing.
  fn stash_other_command(&self, command: Command) -> Behavior<Command> {
    self.buffer.stash(command);
    Behaviors::same()
  }
}

/// The anonymous `DB` of the case (`StashDocTest.java:40-49`).
struct CompletedDb;

impl Db for CompletedDb {
  fn save(&self, _id: &str, _value: &str) -> CompletionStage<Done> {
    Box::pin(ready(Ok(Done)))
  }

  fn load(&self, _id: &str) -> CompletionStage<String> {
    Box::pin(ready(Ok("TheValue".to_owned())))
  }
}

// `stashingExample` (StashDocTest.java:38-64).
#[test]
fn stashing_example() {
  let kit = ActorTestKit::new("StashDocTest");
  let data_access = kit.spawn(DataAccess::create("17", Arc::new(CompletedDb)));
  let get_inbox = kit.create_test_probe::<String>();
  let get = || Command::Get { reply_to: get_inbox.actor_ref().clone() };
  data_access.tell(get());
  get_inbox.expect_message("TheValue".to_owned());

  let save_inbox = kit.create_test_probe::<Done>();
  data_access.tell(Command::Save { payload: "UpdatedValue".to_owned(), reply_to: save_inbox.actor_ref().clone() });
  data_access.tell(get());
  save_inbox.expect_message(Done);
  get_inbox.expect_message("UpdatedValue".to_owned());

  data_access.tell(get());
  get_inbox.expect_message("UpdatedValue".to_owned());
}
