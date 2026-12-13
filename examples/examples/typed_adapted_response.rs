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

//! Adapt a backend's start, progress, and completion messages with one `message_adapter`.
//! Track each translation by job ID so its result reaches the original requester.
//!
//! Pekko v2.0.0 source is
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala`
//! (`#adapted-response`).
//!
//! Run with `cargo run -p fraktor-examples --example typed_adapted_response`.

use std::{
  collections::BTreeMap,
  io::{self, Write},
};

use fraktor_actor_kernel::kernel::actor::{logging::LogLevel, setup::ActorSystemSetup, LoggingSettings};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};
use fraktor_examples::run_example;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

struct StartTranslationJob {
  job_id: usize,
  site: String,
  reply_to: ActorRef<BackendResponse>,
}

enum BackendResponse {
  Started { job_id: usize },
  Progress { job_id: usize, percent: u8 },
  Completed { job_id: usize, site: String },
}

enum FrontendCommand {
  Translate { site: String, reply_to: ActorRef<String> },
  BackendResponse(BackendResponse),
}

fn backend() -> Behavior<StartTranslationJob> {
  Behaviors::receive_message(|StartTranslationJob { job_id, site, reply_to }| {
    reply_to.tell(BackendResponse::Started { job_id });
    for percent in [25, 50, 75] {
      reply_to.tell(BackendResponse::Progress { job_id, percent });
    }
    reply_to.tell(BackendResponse::Completed { job_id, site: format!("{site}sv/") });
    Behaviors::same()
  })
}

fn frontend(backend: ActorRef<StartTranslationJob>) -> Behavior<FrontendCommand> {
  Behaviors::setup(move |ctx| {
    let response_adapter = ctx.message_adapter(FrontendCommand::BackendResponse);
    translating(backend.clone(), response_adapter, 0, BTreeMap::new())
  })
}

fn translating(
  backend: ActorRef<StartTranslationJob>,
  response_adapter: ActorRef<BackendResponse>,
  last_job_id: usize,
  pending: BTreeMap<usize, ActorRef<String>>,
) -> Behavior<FrontendCommand> {
  Behaviors::receive(move |ctx, command| match command {
    | FrontendCommand::Translate { site, reply_to } => {
      let job_id = last_job_id + 1;
      let mut pending = pending.clone();
      pending.insert(job_id, reply_to);
      backend.tell(StartTranslationJob { job_id, site, reply_to: response_adapter.clone() });
      translating(backend.clone(), response_adapter.clone(), job_id, pending)
    },
    | FrontendCommand::BackendResponse(BackendResponse::Started { job_id }) => {
      ctx.log().info(&format!("Started translation {job_id}"));
      Behaviors::same()
    },
    | FrontendCommand::BackendResponse(BackendResponse::Progress { job_id, percent }) => {
      ctx.log().info(&format!("Translation {job_id} is {percent}% complete"));
      Behaviors::same()
    },
    | FrontendCommand::BackendResponse(BackendResponse::Completed { job_id, site }) => {
      let mut pending = pending.clone();
      let Some(reply_to) = pending.remove(&job_id) else {
        return Behaviors::unhandled();
      };
      ctx.log().info(&format!("Completed translation {job_id}: {site}"));
      reply_to.tell(site);
      translating(backend.clone(), response_adapter.clone(), last_job_id, pending)
    },
  })
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-adapted-response", setup);
  let backend = kit.spawn_named(backend(), "backend");
  let frontend = kit.spawn_named(frontend(backend), "frontend");
  let guide = kit.create_test_probe::<String>();
  let reference = kit.create_test_probe::<String>();

  frontend.tell(FrontendCommand::Translate {
    site: "https://example.org/guide/".to_owned(),
    reply_to: guide.actor_ref().clone(),
  });
  frontend.tell(FrontendCommand::Translate {
    site: "https://example.org/reference/".to_owned(),
    reply_to: reference.actor_ref().clone(),
  });
  writeln!(out, "Translated: {}", guide.receive_message())?;
  writeln!(out, "Translated: {}", reference.receive_message())?;

  kit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
