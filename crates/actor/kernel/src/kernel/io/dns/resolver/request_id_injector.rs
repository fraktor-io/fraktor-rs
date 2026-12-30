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
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The actor that gives the questions their ids.

use alloc::boxed::Box;
use alloc::format;
use core::error::Error;

use fraktor_actor_domain::dns::request_ids::{IdDraws, QuestionOutcome, QuestionStep, ReservedIds};
use fraktor_actor_port::id::IdGenerator;

use super::no_free_request_id::NoFreeRequestId;
use super::unexpected_response::UnexpectedResponse;
use super::{DidntDrop, DnsQuestionAnswer, InjectedDnsQuestionAnswer, QuestionPreInjection};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::logging::{LogLevel, LogPublisher};
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::execution_context::submit;
use crate::kernel::io::dns::client::{Answer, DnsQuestion, DropRequest, Dropped, DuplicateId};
use crate::kernel::message::Message;
use crate::kernel::pattern::AskError;
use crate::kernel::sync::Arc;
use crate::kernel::timing::timeout::Timeout;

/// Puts the questions of all resolutions to the DNS clients, each with an id that no other question has.
///
/// Mirrors `AsyncDnsResolver.RequestIdInjector`. An id is free again when its question is answered or when
/// its DNS client confirms that it has forgotten the question. An id that is refused or whose drop is not
/// confirmed stays reserved.
pub(super) struct RequestIdInjector {
  id_generator: Arc<dyn IdGenerator>,
  active_request_ids: ReservedIds,
  log: LogPublisher,
}

impl RequestIdInjector {
  pub(super) fn props(id_generator: Arc<dyn IdGenerator>) -> Props {
    Props::with_context(move |context| Self {
      id_generator: Arc::clone(&id_generator),
      active_request_ids: ReservedIds::new(),
      log: LogPublisher::for_actor(context),
    })
  }

  fn question_answered(&mut self, context: &mut ActorContext<'_>, answered: &DnsQuestionAnswer) {
    let DnsQuestionAnswer { reply_to, request, question, result } = answered;
    let (outcome, result) = outcome_of(result);
    match QuestionStep::after(outcome) {
      | QuestionStep::ReleaseAndAnswer => {
        self.active_request_ids.release(question.id());
        context.tell(reply_to, InjectedDnsQuestionAnswer { request_id: request.request_id, result });
      },
      | QuestionStep::AskAgain => self.send_question_with_new_id(context, reply_to, request),
      | QuestionStep::FailAndDrop => {
        context.tell(reply_to, InjectedDnsQuestionAnswer { request_id: request.request_id, result });
        self.drop_question(context, &request.resolver, request.timeout, question);
      },
    }
  }

  fn send_question_with_new_id(
    &mut self,
    context: &mut ActorContext<'_>,
    reply_to: &ActorRef,
    request: &QuestionPreInjection,
  ) {
    match self.next_available_request_id() {
      | Ok(id) => send_question(context, reply_to, request, request.with_id(id)),
      | Err(cause) => {
        context.tell(reply_to, InjectedDnsQuestionAnswer { request_id: request.request_id, result: Err(cause) });
      },
    }
  }

  /// Draws until an id is free, and reserves it.
  fn next_available_request_id(&mut self) -> Result<i16, Arc<dyn Error + Send + Sync>> {
    let mut draws = IdDraws::for_one_question();
    while let Some(left) = draws.take() {
      let id = self.id_generator.next_id().map_err(shared)?;
      if self.active_request_ids.reserve(id) {
        return Ok(id);
      }
      draws = left;
    }
    Err(shared(NoFreeRequestId))
  }

  /// Asks the DNS client to forget `question`, so that its id can be used again.
  fn drop_question(&self, context: &ActorContext<'_>, resolver: &ActorRef, timeout: Timeout, question: &DnsQuestion) {
    let id = question.id();
    let (injector, log) = (context.self_ref(), self.log.clone());
    let executor = context.dispatcher();
    let dropping = resolver.ask_with_sender(DropRequest::new(question.clone()), timeout, &injector);
    dropping.into_on_complete(move |result| {
      let report = move || {
        let unconfirmed = match result {
          | Ok(reply) => match reply.downcast_ref::<Dropped>() {
            | Some(dropped) => return injector.tell(*dropped, injector.no_sender()),
            | None => {
              format!("Unexpected response [{}] when dropping DNS request id [{id}]", reply.display_text())
            },
          },
          | Err(cause) => format!("Drop request for DNS request id [{id}] failed: {cause}"),
        };
        log.log::<&str>(LogLevel::Warning, "{}", &[&unconfirmed]);
        injector.tell(DidntDrop { id }, injector.no_sender());
      };
      if let Err(refusal) = submit(&executor, Box::new(report)) {
        refusal.report_to(&executor);
      }
    });
  }
}

impl Actor for RequestIdInjector {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(question) = message.downcast_ref::<QuestionPreInjection>() {
      self.send_question_with_new_id(context, &context.sender(), question);
    } else if let Some(answered) = message.downcast_ref::<DnsQuestionAnswer>() {
      self.question_answered(context, answered);
    } else if let Some(dropped) = message.downcast_ref::<Dropped>() {
      self.active_request_ids.release(dropped.id());
    } else if let Some(DidntDrop { id }) = message.downcast_ref() {
      let template = "DNS request id [{}] could not be confirmed dropped, keeping it reserved";
      self.log.log(LogLevel::Warning, template, &[id]);
    } else {
      context.unhandled(message);
    }
    Ok(())
  }
}

/// Asks the DNS client, and brings what comes of it back to the injector.
fn send_question(
  context: &ActorContext<'_>,
  reply_to: &ActorRef,
  request: &QuestionPreInjection,
  question: DnsQuestion,
) {
  let injector = context.self_ref();
  let executor = context.dispatcher();
  let (reply_to, request) = (reply_to.clone(), request.clone());
  let asked = request.resolver.ask_with_sender(question.clone(), request.timeout, &injector);
  asked.into_on_complete(move |result| {
    let result = result.map_err(cause_of);
    let answered = DnsQuestionAnswer { reply_to, request, question, result };
    let bring_back = move || injector.tell(answered, injector.no_sender());
    if let Err(refusal) = submit(&executor, Box::new(bring_back)) {
      refusal.report_to(&executor);
    }
  });
}

/// Reads the reply of a DNS client, and what a resolution is told about it.
fn outcome_of(
  result: &Result<Message, Arc<dyn Error + Send + Sync>>,
) -> (QuestionOutcome, Result<Answer, Arc<dyn Error + Send + Sync>>) {
  let reply = match result {
    | Ok(reply) => reply,
    | Err(cause) => return (QuestionOutcome::Failed, Err(Arc::clone(cause))),
  };
  if let Some(answer) = reply.downcast_ref::<Answer>() {
    return (QuestionOutcome::Answered, Ok(answer.clone()));
  }
  let outcome = if reply.is::<DuplicateId>() { QuestionOutcome::DuplicateId } else { QuestionOutcome::Unexpected };
  (outcome, Err(shared(UnexpectedResponse { type_name: reply.payload_type_name() })))
}

/// Returns the failure that ended an ask.
fn cause_of(error: AskError) -> Arc<dyn Error + Send + Sync> {
  match error {
    | AskError::AskTimedOut(cause) => shared(cause),
    | AskError::Failed(cause) => cause,
    | error @ AskError::WaitTimedOut => shared(error),
  }
}

fn shared<E: Error + Send + Sync + 'static>(error: E) -> Arc<dyn Error + Send + Sync> {
  Arc::from(Box::new(error) as Box<dyn Error + Send + Sync>)
}
