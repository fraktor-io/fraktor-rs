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

//! Actors and protocol of the typed `message_adapter` example.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala`
//! (`#adapted-response`).

mod backend_response;
mod frontend_command;
mod start_translation_job;

use std::collections::BTreeMap;

pub use backend_response::BackendResponse;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};
pub use frontend_command::FrontendCommand;
pub use start_translation_job::StartTranslationJob;

/// Reports a job as started, at 25, 50 and 75 percent, and completed with the site plus `sv/`.
#[must_use]
pub fn backend() -> Behavior<StartTranslationJob> {
  Behaviors::receive_message(|StartTranslationJob { job_id, site, reply_to }| {
    reply_to.tell(BackendResponse::Started { job_id });
    for percent in [25, 50, 75] {
      reply_to.tell(BackendResponse::Progress { job_id, percent });
    }
    reply_to.tell(BackendResponse::Completed { job_id, site: format!("{site}sv/") });
    Behaviors::same()
  })
}

/// Starts one backend job per [`FrontendCommand::Translate`] and sends each completed site to the
/// requester of that job.
///
/// One `message_adapter` turns every [`BackendResponse`] into [`FrontendCommand::BackendResponse`].
#[must_use]
pub fn frontend(backend: ActorRef<StartTranslationJob>) -> Behavior<FrontendCommand> {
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
