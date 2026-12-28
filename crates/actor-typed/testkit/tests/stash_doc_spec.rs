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
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/StashDocSpec.scala`.
//!
//! Covers `illustrate stash and unstashAll` (`StashDocSpec.scala:122-141`).
//! Because `StashBuffer::unstash_all` takes `&mut dyn ActorContext<T>`, the
//! `start` and `saving` behaviors use `Behaviors::receive` and `active` uses
//! `Behaviors::receive_partial`.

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
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Done;

type SaveFuture = Pin<Box<dyn Future<Output = Result<Done, String>> + Send>>;
type LoadFuture = Pin<Box<dyn Future<Output = Result<String, String>> + Send>>;

trait Db: Send + Sync {
  fn save(&self, id: &str, value: &str) -> SaveFuture;
  fn load(&self, id: &str) -> LoadFuture;
}

#[derive(Clone)]
enum Command {
  Save { value: String, reply_to: ActorRef<Done> },
  Get { reply_to: ActorRef<String> },
  InitialState(String),
  SaveSuccess,
  DbError(String),
}

#[derive(Clone)]
struct DataAccess {
  buffer: StashBuffer<Command>,
  id: String,
  db: Arc<dyn Db>,
}

impl DataAccess {
  fn apply(id: String, db: Arc<dyn Db>) -> Behavior<Command> {
    Behaviors::with_stash(100, move |buffer| {
      let id = id.clone();
      let db = Arc::clone(&db);
      Behaviors::setup(move |context| {
        Self { buffer: buffer.clone(), id: id.clone(), db: Arc::clone(&db) }.start(context)
      })
    })
  }

  fn start(&self, context: &mut dyn ActorContext<Command>) -> Behavior<Command> {
    context.pipe_to_self(self.db.load(&self.id), |result| match result {
      | Ok(value) => Command::InitialState(value),
      | Err(cause) => Command::DbError(cause.to_string()),
    });

    let this = self.clone();
    Behaviors::receive(move |context, command| match command {
      | Command::InitialState(value) => this.buffer.unstash_all(context, this.active(value)),
      | Command::DbError(cause) => panic!("{cause}"),
      | other => {
        this.buffer.stash(other);
        Behaviors::same()
      },
    })
  }

  fn active(&self, state: String) -> Behavior<Command> {
    let this = self.clone();
    Behaviors::receive_partial(move |context, command| match command {
      | Command::Get { reply_to } => {
        reply_to.tell(state.clone());
        PartialReceive::Handled(Behaviors::same())
      },
      | Command::Save { value, reply_to } => {
        context.pipe_to_self(this.db.save(&this.id, &value), |result| match result {
          | Ok(_) => Command::SaveSuccess,
          | Err(cause) => Command::DbError(cause.to_string()),
        });
        PartialReceive::Handled(this.saving(value, reply_to))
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
      | other => {
        this.buffer.stash(other);
        Behaviors::same()
      },
    })
  }
}

struct StubDb;

impl Db for StubDb {
  fn save(&self, _id: &str, _value: &str) -> SaveFuture {
    Box::pin(ready(Ok(Done)))
  }

  fn load(&self, _id: &str) -> LoadFuture {
    Box::pin(ready(Ok("TheValue".to_owned())))
  }
}

// "Stashing docs" must "illustrate stash and unstashAll"
// (StashDocSpec.scala:122-141).
#[test]
fn stashing_docs_must_illustrate_stash_and_unstash_all() {
  let kit = ActorTestKit::new("StashDocSpec");
  let db: Arc<dyn Db> = Arc::new(StubDb);
  let data_access = kit.spawn(DataAccess::apply("17".to_owned(), db));
  let get_probe: TestProbe<String> = kit.create_test_probe();

  data_access.tell(Command::Get { reply_to: get_probe.actor_ref().clone() });
  get_probe.expect_message("TheValue".to_owned());

  let save_probe: TestProbe<Done> = kit.create_test_probe();
  data_access.tell(Command::Save { value: "UpdatedValue".to_owned(), reply_to: save_probe.actor_ref().clone() });
  data_access.tell(Command::Get { reply_to: get_probe.actor_ref().clone() });
  save_probe.expect_message(Done);
  get_probe.expect_message("UpdatedValue".to_owned());

  data_access.tell(Command::Get { reply_to: get_probe.actor_ref().clone() });
  get_probe.expect_message("UpdatedValue".to_owned());
}
