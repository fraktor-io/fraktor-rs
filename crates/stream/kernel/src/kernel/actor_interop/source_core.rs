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

//! The state of `Source.actorRef` (`ActorRefSource.scala:57-194`).

use alloc::string::{String, ToString};
use core::any::Any;

use fraktor_actor_kernel::kernel::{
  actor::logging::{LogClass, LogLevel, LogPublisher},
  event::EventStream,
  message::Message,
  UserValue,
};
use fraktor_stream_domain::actor_interop::{ActorRefElementDecision, ActorRefMessageClass, DrainingCompletion};

use super::{ActorInteropError, CompletionMatcher, CompletionStrategy, FailureMatcher, SourceElement};
use crate::kernel::{
  buffer::{release, ElementBuffer},
  error::{BufferOverflowError, StreamError},
  operators::OverflowStrategy,
  shape::OutletId,
  stage::StageContext,
};

const OUT: OutletId = OutletId::new(0);

/// Buffer, completion flag, and matchers of one `Source.actorRef` stage.
pub(crate) struct SourceCore<T> {
  buffer: ElementBuffer<SourceElement<T>>,
  max_buffer: u32,
  overflow: OverflowStrategy,
  completing: bool,
  completion_matcher: CompletionMatcher,
  failure_matcher: FailureMatcher,
  name: String,
  log: LogPublisher,
}

impl<T: Any + Send + Sync + Clone> SourceCore<T> {
  pub(crate) fn new(
    max_buffer: u32,
    overflow: OverflowStrategy,
    completion_matcher: CompletionMatcher,
    failure_matcher: FailureMatcher,
    name: String,
    event_stream: &EventStream,
  ) -> Self {
    Self {
      buffer: ElementBuffer::new(),
      max_buffer,
      overflow,
      completing: false,
      completion_matcher,
      failure_matcher,
      name,
      log: LogPublisher::new(event_stream, "ActorRefSource", LogClass::new(0)),
    }
  }

  // ActorRefSource.scala:98-109 — failure matcher first, then completion matcher, then data.
  pub(crate) fn on_message(&mut self, cx: &mut StageContext<'_>, message: Message) -> Result<(), StreamError> {
    // A panic of a matcher unwinds through the message, whose drop may panic as well.
    let message = UserValue::new(message);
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
        drop(message);
        self.completing = true;
        self.try_push(cx)
      },
      | ActorRefMessageClass::CompleteImmediately => {
        cx.complete_stage();
        Ok(())
      },
      | ActorRefMessageClass::Element => self.on_element(cx, message),
    }
  }

  // ActorRefSource.scala:110-178. A log runs the subscribers of the event stream, and the text of the element is code
  // of the user. Either may panic, so the element stays guarded until the buffer has it.
  fn on_element(&mut self, cx: &mut StageContext<'_>, message: UserValue<Message>) -> Result<(), StreamError> {
    let used = u32::try_from(self.buffer.len()).unwrap_or(u32::MAX);
    let decision = ActorRefElementDecision::decide(
      self.max_buffer,
      used,
      self.completing,
      cx.is_available_out(OUT),
      self.overflow.kind(),
    );
    match decision {
      | ActorRefElementDecision::DropWhileCompleting => {
        if self.log.is_enabled(LogLevel::Warning) {
          self.log.log(
            LogLevel::Warning,
            "Dropping element because Status.Success received already, only draining already buffered elements: [{}] \
             (pending: [{}] in stream [{}])",
            &[message.display_text(), used.to_string(), self.name.clone()],
          );
        }
        drop(message);
        Ok(())
      },
      | ActorRefElementDecision::PushDirect => {
        cx.push_any(OUT, SourceElement::<T>::of_message(message).into_erased()).map_err(StreamError::from_protocol)
      },
      | ActorRefElementDecision::Enqueue => {
        self.buffer.push_back(SourceElement::of_message(message));
        self.try_push(cx)
      },
      | ActorRefElementDecision::DropHeadAndEnqueue => {
        let element = UserValue::new(SourceElement::of_message(message));
        self.log_overflow(
          "Dropping the head element because buffer is full and overflowStrategy is: [DropHead] in stream [{}]",
        );
        self.buffer.release_front(1);
        self.buffer.push_back(element.into_inner());
        self.try_push(cx)
      },
      | ActorRefElementDecision::DropTailAndEnqueue => {
        let element = UserValue::new(SourceElement::of_message(message));
        self.log_overflow(
          "Dropping the tail element because buffer is full and overflowStrategy is: [DropTail] in stream [{}]",
        );
        release(self.buffer.pop_back());
        self.buffer.push_back(element.into_inner());
        self.try_push(cx)
      },
      | ActorRefElementDecision::DropBufferAndEnqueue => {
        let element = UserValue::new(SourceElement::of_message(message));
        self.log_overflow(
          "Dropping all the buffered elements because buffer is full and overflowStrategy is: [DropBuffer] in stream [{}]",
        );
        self.buffer.clear();
        self.buffer.push_back(element.into_inner());
        self.try_push(cx)
      },
      | ActorRefElementDecision::FailOverflow => {
        self.log_overflow("Failing because buffer is full and overflowStrategy is: [Fail] in stream [{}]");
        cx.fail_stage(StreamError::from_error(BufferOverflowError::new(self.max_buffer)));
        Ok(())
      },
      | ActorRefElementDecision::FailBackpressureUnsupported => {
        cx.fail_stage(StreamError::from_error(ActorInteropError::BackpressureUnsupported));
        Ok(())
      },
      | ActorRefElementDecision::DropWithoutDemand => {
        if self.log.is_enabled(LogLevel::Debug) {
          self.log.log(
            LogLevel::Debug,
            "Dropping element because there is no downstream demand and no buffer: [{}] in stream [{}]",
            &[message.display_text(), self.name.clone()],
          );
        }
        drop(message);
        Ok(())
      },
    }
  }

  fn log_overflow(&self, template: &str) {
    let level = match self.overflow {
      | OverflowStrategy::Fail => LogLevel::Error,
      | OverflowStrategy::DropHead
      | OverflowStrategy::DropTail
      | OverflowStrategy::DropBuffer
      | OverflowStrategy::Backpressure => LogLevel::Debug,
    };
    self.log.log(level, template, &[self.name.as_str()]);
  }

  // ActorRefSource.scala:185-194 — dequeue the head before pushing it, then complete a draining
  // stage whose buffer is empty.
  pub(crate) fn try_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if cx.is_available_out(OUT) {
      if let Some(head) = self.buffer.pop_front() {
        cx.push_any(OUT, head.into_erased()).map_err(StreamError::from_protocol)?;
      }
    }
    let remaining = u32::try_from(self.buffer.len()).unwrap_or(u32::MAX);
    if DrainingCompletion::completes(self.completing, remaining) {
      cx.complete_stage();
    }
    Ok(())
  }
}
