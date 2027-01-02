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

//! `Sink.actorRefWithBackpressure` (`ActorRefBackpressureSinkStage.scala:29-115`).

use alloc::{boxed::Box, vec};
use core::any::Any;

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, Terminated},
  message::Message,
  UserValue,
};
use fraktor_stream_domain::actor_interop::BackpressureSinkBuffer;

use super::{
  numeric_ack::{is_same_shared_float, numeric_ack_from_payload},
  ActorInteropError, BackpressureSinkCore, BackpressureSinkMessages, StageMessage, StageTarget,
};
use crate::kernel::{
  attributes::{Attributes, InputBufferAttribute},
  error::{AbruptStageTerminationError, StreamError},
  operators::{SharedCore, SinkStage},
  shape::InletId,
  stage::{CreateContext, InHandler, StageContext, StageLogic},
  stage_actor::StageActorReceive,
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const LABEL: &str = "ActorRefBackpressureSink";
/// `inheritedAttributes.get[InputBuffer](InputBuffer(16, 16)).max`.
const DEFAULT_MAX_BUFFER: u32 = 16;

/// A reusable sink that sends `on_init_message` to `target` and advances on matching
/// acknowledgements. The stage classifies acknowledgements by their message value, buffers up to
/// `InputBuffer.max` elements, and completes when `target` terminates.
pub struct ActorRefBackpressureSink<T> {
  target: StageTarget,
  messages: BackpressureSinkMessages<T>,
}

impl<T> Clone for ActorRefBackpressureSink<T> {
  fn clone(&self) -> Self {
    Self { target: self.target.clone(), messages: self.messages.clone() }
  }
}

struct BackpressureSinkInHandler<T> {
  core: SharedCore<BackpressureSinkCore<T>>,
}

impl<T: Any + Send + Sync> InHandler for BackpressureSinkInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(IN)?;
    self.core.run(|core| core.on_push(cx, element))
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.core.run(|core| {
      core.on_upstream_finish(cx);
      Ok(())
    })
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.core.run(|core| {
      core.on_upstream_failure(cx, error);
      Ok(())
    })
  }
}

impl<T: Any + Send + Sync> ActorRefBackpressureSink<T> {
  /// Creates `Sink.actorRefWithBackpressure(ref, messageAdapter, onInitMessage, ackMessage,
  /// onCompleteMessage, onFailureMessage)`.
  ///
  /// `None` accepts any acknowledgement. Compatible primitive numbers and characters compare
  /// using Scala numeric promotion. A float shared through `Arc` or a `'static` reference also
  /// matches the reply that carries that very instance, NaN included, as Scala's `==` accepts the
  /// same boxed number. Other comparisons use the configured
  /// acknowledgement's same-type `PartialEq`. A different user-defined type is ignored while
  /// the sink waits for a matching acknowledgement. Use [`Self::new_with_ack_type`] to specify a
  /// second type.
  #[must_use]
  pub fn new<A: Any + PartialEq + Send + Sync>(
    target: impl Into<StageTarget>,
    message_adapter: impl Fn(&ActorRef, T) -> Message + Send + Sync + 'static,
    on_init_message: impl Fn(&ActorRef) -> Message + Send + Sync + 'static,
    ack: Option<A>,
    on_complete_message: impl Into<StageMessage>,
    on_failure_message: impl Fn(StreamError) -> Message + Send + Sync + 'static,
  ) -> Self {
    Self::with_ack_matcher(
      target,
      message_adapter,
      on_init_message,
      ack,
      |_, _| None,
      on_complete_message,
      on_failure_message,
    )
  }

  /// Creates a sink that can compare acknowledgements of the specified reply type `B`.
  ///
  /// With a configured acknowledgement of type `A`, the sink uses the configured value as the
  /// left operand of `PartialEq` once per reply of type `A` or `B`, including when both types
  /// are the same. It ignores unrelated user-defined types without calling `PartialEq`.
  /// Primitive numeric comparison and the `None` mode follow [`Self::new`].
  ///
  /// The stage watches the target and sends both the initial message and elements from
  /// its own actor reference.
  ///
  /// ```
  /// # use fraktor_actor_port::ExecutionHost;
  /// # struct Host;
  /// # impl ExecutionHost for Host {
  /// #   fn catch(&self, body: &mut dyn FnMut()) -> Result<(), Box<dyn core::any::Any + Send>> {
  /// #     body();
  /// #     Ok(())
  /// #   }
  /// #   fn resume(&self, _payload: Box<dyn core::any::Any + Send>) -> ! {
  /// #     panic!("resumed")
  /// #   }
  /// #   fn context_id(&self) -> Option<usize> {
  /// #     None
  /// #   }
  /// #
  /// #   fn random_u64(&self) -> u64 {
  /// #     0x5eed
  /// #   }
  /// # }
  /// # fraktor_actor_port::define_execution_host!(Host);
  /// use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, message::Message};
  /// use fraktor_stream_kernel::kernel::actor_interop::ActorRefBackpressureSink;
  ///
  /// #[derive(PartialEq)]
  /// struct Configured(u32);
  /// struct Returned(u32);
  ///
  /// impl PartialEq<Returned> for Configured {
  ///   fn eq(&self, reply: &Returned) -> bool {
  ///     self.0 == reply.0
  ///   }
  /// }
  ///
  /// # fn example(target: ActorRef) {
  /// let _sink = ActorRefBackpressureSink::<i32>::new_with_ack_type::<Configured, Returned>(
  ///   target,
  ///   |_, value| Message::new(value),
  ///   |_| Message::new("start"),
  ///   Some(Configured(7)),
  ///   Message::new("done"),
  ///   |_| Message::new("failed"),
  /// );
  /// # }
  /// ```
  #[must_use]
  pub fn new_with_ack_type<A, B>(
    target: impl Into<StageTarget>,
    message_adapter: impl Fn(&ActorRef, T) -> Message + Send + Sync + 'static,
    on_init_message: impl Fn(&ActorRef) -> Message + Send + Sync + 'static,
    ack: Option<A>,
    on_complete_message: Message,
    on_failure_message: impl Fn(StreamError) -> Message + Send + Sync + 'static,
  ) -> Self
  where
    A: Any + PartialEq + PartialEq<B> + Send + Sync,
    B: Any + Send + Sync,
  {
    Self::with_ack_matcher(
      target,
      message_adapter,
      on_init_message,
      ack,
      |expected, message| message.downcast_ref::<B>().map(|received| expected.eq(received)),
      on_complete_message,
      on_failure_message,
    )
  }

  fn with_ack_matcher<A: Any + PartialEq + Send + Sync>(
    target: impl Into<StageTarget>,
    message_adapter: impl Fn(&ActorRef, T) -> Message + Send + Sync + 'static,
    on_init_message: impl Fn(&ActorRef) -> Message + Send + Sync + 'static,
    ack: Option<A>,
    match_reply: impl Fn(&A, &Message) -> Option<bool> + Send + Sync + 'static,
    on_complete_message: impl Into<StageMessage>,
    on_failure_message: impl Fn(StreamError) -> Message + Send + Sync + 'static,
  ) -> Self {
    // The conversions of the completion message and of the target may run code of the user. A panic of one of
    // them unwinds through all the other values, whose drops may panic as well.
    let target = UserValue::new(target);
    let message_adapter = UserValue::new(message_adapter);
    let on_init_message = UserValue::new(on_init_message);
    let ack = ack.map(UserValue::new);
    let match_reply = UserValue::new(match_reply);
    let on_complete_message = UserValue::new(on_complete_message);
    let on_failure_message = UserValue::new(on_failure_message);
    let is_ack: Box<dyn Fn(&Message) -> bool + Send + Sync> = match ack {
      | Some(ack) => {
        let numeric = numeric_ack_from_payload(&*ack);
        Box::new(move |message| {
          if message.inspect_payload(|payload| is_same_shared_float(&*ack, payload)) {
            return true;
          }
          if let Some(received) = message.downcast_ref::<A>() {
            return (*ack).eq(received);
          }
          if let Some(matches) = match_reply(&ack, message) {
            return matches;
          }
          numeric.as_ref().is_some_and(|expected| {
            message.inspect_payload(|payload| {
              numeric_ack_from_payload(payload).is_some_and(|received| expected.matches(received))
            })
          })
        })
      },
      | None => Box::new(|_| true),
    };
    let messages = BackpressureSinkMessages::new(
      message_adapter.into_inner(),
      on_init_message.into_inner(),
      is_ack,
      on_complete_message.into_inner(),
      on_failure_message.into_inner(),
    );
    // The last one: here `messages` guards what it holds.
    Self { target: target.into_inner().into(), messages }
  }
}

impl<T: Any + Send + Sync> SinkStage for ActorRefBackpressureSink<T> {
  type Mat = NotUsed;

  fn initial_attributes(&self) -> Attributes {
    Attributes::name("actorRefWithBackpressureSink")
  }

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    self.target.materialize(cx, |target| Ok((self.create_logic(target, in_conn, cx), NotUsed)))
  }
}

impl<T: Any + Send + Sync> ActorRefBackpressureSink<T> {
  fn create_logic(&self, target: ActorRef, in_conn: usize, cx: &CreateContext<'_>) -> StageLogic {
    let inherited = cx.inherited();
    let mut logic = StageLogic::new(vec![in_conn], vec![]);
    logic.set_label(LABEL);
    logic.set_attributes(inherited);
    let max = inherited.get::<InputBufferAttribute>().map_or(DEFAULT_MAX_BUFFER, InputBufferAttribute::max);
    let mut core = BackpressureSinkCore::new(target, self.messages.clone());
    let limits = BackpressureSinkBuffer::validate(max);
    if let Some(limits) = limits {
      core.set_limits(limits);
    }
    let core = SharedCore::new(core, LABEL);
    let start_core = core.clone();
    logic.set_pre_start(move |cx| {
      if limits.is_none() {
        return Err(StreamError::from_error(ActorInteropError::ZeroBufferSize));
      }
      // ActorRefBackpressureSinkStage.scala:70-75
      cx.set_keep_going(true);
      let target = start_core.run(|core| Ok(core.target().clone()))?;
      let receive_core = start_core.clone();
      let watched = target.clone();
      let self_ref = cx.get_stage_actor(StageActorReceive::new(move |cx, _sender, message| {
        // A panic of the comparison unwinds through the reply, whose drop may panic as well.
        let message = UserValue::new(message);
        if message.downcast_ref::<Terminated>().is_some_and(|notice| notice.target() == &watched) {
          cx.complete_stage();
          return Ok(());
        }
        receive_core.run(|core| core.on_message(cx, &message))
      }))?;
      start_core.run(|core| {
        core.set_self_ref(self_ref);
        Ok(())
      })?;
      if let Some(actor) = cx.stage_actor() {
        actor.watch(&target);
      }
      start_core.run(|core| {
        core.send_init();
        Ok(())
      })?;
      cx.pull(IN).map_err(StreamError::from_protocol)
    });
    let stop_core = core.clone();
    logic.set_post_stop(move || {
      let abrupt = StreamError::from_error(AbruptStageTerminationError::new(LABEL));
      let _outcome = stop_core.run(|core| {
        core.post_stop(abrupt);
        Ok(())
      });
    });
    logic.set_in_handler(0, Box::new(BackpressureSinkInHandler { core }));
    logic
  }
}
