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

//! The state of `Source.actorRefWithBackpressure` (`ActorRefBackpressureSource.scala:56-97`).

use core::any::Any;

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, message::Message};
use fraktor_stream_kernel_domain::actor_interop::{AckGate, AckGateAdmission, ActorRefMessageClass};

use super::{CompletionMatcher, CompletionStrategy, FailureMatcher, SourceElement};
use crate::kernel::{error::StreamError, shape::OutletId, stage::StageContext, stage_actor::StageActor};

const OUT: OutletId = OutletId::new(0);

/// The pending element, its ack target, and the matchers of one backpressured actor-ref source.
pub(crate) struct BackpressureSourceCore<T> {
  gate: AckGate,
  element: Option<(ActorRef, SourceElement<T>)>,
  completing: bool,
  ack_to: Option<ActorRef>,
  ack_message: Message,
  completion_matcher: CompletionMatcher,
  failure_matcher: FailureMatcher,
}

impl<T: Any + Send + Sync + Clone> BackpressureSourceCore<T> {
  pub(crate) fn new(
    ack_to: Option<ActorRef>,
    ack_message: Message,
    completion_matcher: CompletionMatcher,
    failure_matcher: FailureMatcher,
  ) -> Self {
    Self {
      gate: AckGate::Empty,
      element: None,
      completing: false,
      ack_to,
      ack_message,
      completion_matcher,
      failure_matcher,
    }
  }

  // ActorRefBackpressureSource.scala:62-84
  pub(crate) fn on_message(
    &mut self,
    cx: &mut StageContext<'_>,
    sender: ActorRef,
    message: Message,
  ) -> Result<(), StreamError> {
    let failure = self.failure_matcher.matches(&message);
    let completion = if failure.is_none() { self.completion_matcher.matches(&message) } else { None };
    match ActorRefMessageClass::classify(failure.is_some(), completion.map(CompletionStrategy::kind)) {
      | ActorRefMessageClass::Failure => {
        if let Some(error) = failure {
          cx.fail_stage(error);
        }
        Ok(())
      },
      | ActorRefMessageClass::CompleteDraining => {
        self.completing = true;
        self.try_push(cx)
      },
      | ActorRefMessageClass::CompleteImmediately => {
        cx.complete_stage();
        Ok(())
      },
      | ActorRefMessageClass::Element => {
        let element = match message.downcast_ref::<T>() {
          | Some(element) => SourceElement::Typed(element),
          | None => SourceElement::erase_message(message),
        };
        let admission = self.gate.admit();
        self.gate = self.gate.after_admission(admission);
        match admission {
          | AckGateAdmission::Overrun => {
            cx.fail_stage(StreamError::from_message(
              "IllegalStateException: Received new element before ack was signaled back",
            ));
            Ok(())
          },
          | AckGateAdmission::Accepted => {
            let ack_to = self.ack_to.clone().unwrap_or(sender);
            self.element = Some((ack_to, element.into_owned()));
            self.try_push(cx)
          },
        }
      },
    }
  }

  // ActorRefBackpressureSource.scala:86-97 — push, clear the slot, then ack; complete a draining
  // stage once nothing waits.
  pub(crate) fn try_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let step = self.gate.try_push(cx.is_available_out(OUT), self.completing);
    self.gate = step.gate;
    if step.push_and_ack {
      if let Some((ack_to, element)) = self.element.take() {
        cx.push_any(OUT, element.into_erased()).map_err(StreamError::from_protocol)?;
        let ack_sender = cx.stage_actor().map(StageActor::actor_ref).unwrap_or_else(|| ack_to.no_sender());
        ack_to.tell(self.ack_message.clone(), ack_sender);
      }
    }
    if step.complete {
      cx.complete_stage();
    }
    Ok(())
  }
}
