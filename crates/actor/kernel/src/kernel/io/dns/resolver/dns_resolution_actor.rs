// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright 2017 The Netty Project
//
// The Netty Project licenses this file to you under the Apache License,
// version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The actor that resolves one name.

use alloc::boxed::Box;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::mem;

use fraktor_actor_domain::dns::resolution::{
  QuestionKind, ResolutionCursor, ResolutionState, SearchCandidate, SearchPlan,
};

use super::pending_attempt::{AttemptQuestion, PendingAttempt};
use super::resolution_answer::ResolutionAnswer;
use super::{InjectedDnsQuestionAnswer, QuestionPreInjection, ResolveFailed};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::logging::{LogLevel, LogPublisher};
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props, Status};
use crate::kernel::execution_context::submit;
use crate::kernel::execution_host::ignore_unwind;
use crate::kernel::io::dns::client::Answer;
use crate::kernel::io::dns::dns_protocol::{RequestType, Resolve, Resolved};
use crate::kernel::io::dns::settings::DnsSettingsValues;
use crate::kernel::message::Message;
use crate::kernel::routing::AskTimeoutError;
use crate::kernel::sync::Arc;
use crate::kernel::timing::timeout::Timeout;

/// Asks for one name after the other, and one DNS client after the other, until there is an answer.
///
/// Mirrors `AsyncDnsResolver.DnsResolutionActor`. It tells its parent the result in a [`ResolutionAnswer`]
/// and stops.
pub(super) struct DnsResolutionActor {
  settings: Arc<DnsSettingsValues>,
  request_id_injector: ActorRef,
  request: Resolve,
  response_actor: ActorRef,
  resolvers: Arc<Vec<ActorRef>>,
  state: ResolutionState,
  search_name: String,
  attempt: Option<PendingAttempt>,
  next_request_id: u64,
  log: LogPublisher,
}

impl DnsResolutionActor {
  pub(super) fn props(
    settings: Arc<DnsSettingsValues>,
    request_id_injector: ActorRef,
    request: Resolve,
    response_actor: ActorRef,
    resolvers: Arc<Vec<ActorRef>>,
  ) -> Props {
    Props::with_context(move |context| {
      let dots = request.name().matches('.').count();
      let plan = SearchPlan::new(dots, settings.ndots(), settings.search_domains().len());
      let mut resolution = Self {
        settings: Arc::clone(&settings),
        request_id_injector: request_id_injector.clone(),
        request: request.clone(),
        response_actor: response_actor.clone(),
        resolvers: Arc::clone(&resolvers),
        state: ResolutionState::start(plan, resolvers.len()),
        search_name: String::new(),
        attempt: None,
        next_request_id: 0,
        log: LogPublisher::for_actor(context),
      };
      resolution.go_on(context);
      resolution
    })
  }

  /// Makes the attempt that the state names, or reports that there is none left.
  fn go_on(&mut self, context: &mut ActorContext<'_>) {
    let next = match self.state {
      | ResolutionState::Resolving(cursor) => self.name_and_resolver(cursor),
      | ResolutionState::Resolved | ResolutionState::Failed => None,
    };
    let Some((search_name, resolver)) = next else {
      let failure = ResolveFailed::with_name_servers(self.request.name(), self.settings.name_servers());
      return self.finish(context, Err(failure));
    };
    self.log.log(LogLevel::Debug, "Attempting to resolve {} with {}", &[&search_name, &resolver.path().to_string()]);
    self.search_name = search_name;
    let (first, second) = match self.request.request_type() {
      | RequestType::Ip { ipv4, ipv6 } => QuestionKind::addresses(ipv4, ipv6),
      | RequestType::Srv => (Some(QuestionKind::Srv), None),
    };
    let first = self.send_question(context, &resolver, first);
    let second = self.send_question(context, &resolver, second);
    self.attempt = Some(PendingAttempt::new(first, second));
    self.pipe_outcome(context);
  }

  fn name_and_resolver(&self, cursor: ResolutionCursor) -> Option<(String, ActorRef)> {
    let given = self.request.name();
    let name = match cursor.candidate()? {
      | SearchCandidate::Given => given.to_lowercase(),
      | SearchCandidate::WithSearchDomain(index) => {
        format!("{given}.{}", self.settings.search_domains().get(index)?).to_lowercase()
      },
    };
    Some((name, self.resolvers.get(cursor.server())?.clone()))
  }

  fn send_question(
    &mut self,
    context: &mut ActorContext<'_>,
    resolver: &ActorRef,
    kind: Option<QuestionKind>,
  ) -> AttemptQuestion {
    let Some(kind) = kind else {
      return AttemptQuestion::NotAsked;
    };
    self.next_request_id += 1;
    let request_id = self.next_request_id;
    context.tell(
      &self.request_id_injector,
      QuestionPreInjection {
        request_id,
        resolver: resolver.clone(),
        kind,
        name: self.search_name.clone(),
        timeout: Timeout::new(self.settings.resolve_timeout()),
      },
    );
    AttemptQuestion::Waiting(request_id)
  }

  /// Sends the outcome of the attempt to this actor once there is one, and forgets the attempt.
  ///
  /// Mirrors `resolvedFut(...).pipeTo(self)`: the dispatcher sends it. Pekko reports no
  /// refusal of that, which only fails the future that `pipeTo` returns
  /// (`PipeToSupport.scala:31-36`), so no frame stands above the report that is made here, and a
  /// panic of it ends here.
  fn pipe_outcome(&mut self, context: &ActorContext<'_>) {
    let Some(outcome) = self.attempt.as_ref().and_then(PendingAttempt::outcome) else {
      return;
    };
    let message = match outcome {
      | Ok(answers) => {
        let records = answers.iter().flat_map(|answer| answer.records()).cloned().collect();
        let additional = answers.iter().copied().flat_map(Answer::additional_records).cloned().collect();
        Message::new(Resolved::new(mem::take(&mut self.search_name), records).with_additional_records(additional))
      },
      | Err(cause) => Message::new(Status::from_cause_arc(cause)),
    };
    self.attempt = None;
    let resolution = context.self_ref();
    let executor = context.dispatcher();
    let pipe = move || resolution.send_message(message, resolution.no_sender());
    if let Err(refusal) = submit(&executor, Box::new(pipe)) {
      ignore_unwind(|| refusal.report_to(&executor));
    }
  }

  fn attempt_failed(&mut self, context: &mut ActorContext<'_>, failure: &Status) {
    if let Some(cause) = failure.cause() {
      if cause.is::<AskTimeoutError>() {
        let timeout = format!("{:?}", self.settings.resolve_timeout());
        let template = "Resolve of {} timed out after {}. Trying next name server";
        self.log.log(LogLevel::Info, template, &[&self.search_name, &timeout]);
      } else {
        let template = "Resolve of {} failed. Trying next name server. Exception: {}";
        self.log.log(LogLevel::Info, template, &[self.request.name(), &cause.to_string()]);
      }
    }
    self.state = self.state.after_failure();
    self.go_on(context);
  }

  fn finish(&self, context: &mut ActorContext<'_>, result: Result<Resolved, ResolveFailed>) {
    context.tell(&self.response_actor, ResolutionAnswer { request: self.request.clone(), result });
    let resolution = context.self_ref();
    context.stop(&resolution);
  }
}

impl Actor for DnsResolutionActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(answered) = message.downcast_ref::<InjectedDnsQuestionAnswer>() {
      if let Some(attempt) = &mut self.attempt {
        attempt.complete(answered.request_id, &answered.result);
        self.pipe_outcome(context);
      }
    } else if let Some(resolved) = message.downcast_ref::<Resolved>() {
      self.state = self.state.after_answer(resolved.records().is_empty());
      if matches!(self.state, ResolutionState::Resolving(_)) {
        self.go_on(context);
      } else {
        self.finish(context, Ok(resolved.clone()));
      }
    } else if let Some(failure) = message.downcast_ref::<Status>().filter(|status| status.is_failure()) {
      self.attempt_failed(context, failure);
    } else {
      context.unhandled(message);
    }
    Ok(())
  }
}
