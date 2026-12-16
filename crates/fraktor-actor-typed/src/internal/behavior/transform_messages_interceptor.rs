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

//! Interceptor backing [`Behavior::transform_messages`](crate::behavior::Behavior::transform_messages).

use core::panic::Location;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use crate::{
  behavior::{
    AnyBehaviorInterceptor, BehaviorInterceptor, Behaviors, MessageTransformer, PartialReceive, ReceiveTarget,
  },
  context::ActorContext,
  internal::behavior::InterceptorDecision,
};

/// Transforms incoming messages of type `O` into `I` using a partial
/// [`MessageTransformer`], leaving non-matching messages unhandled.
///
/// Mirrors `org.apache.pekko.actor.typed.internal.TransformMessagesInterceptor`:
/// - Unmatched messages return [`Behaviors::unhandled`].
/// - Stacking the same [`MessageTransformer`] deduplicates to a single interceptor.
/// - Stacking a different [`MessageTransformer`] panics with an illegal-state message.
pub(crate) struct TransformMessagesInterceptor<O: Send + 'static, I: Send + 'static> {
  transformer: MessageTransformer<O, I>,
}

impl<O: Send + 'static, I: Send + 'static> TransformMessagesInterceptor<O, I> {
  pub(crate) fn new(transformer: MessageTransformer<O, I>) -> Self {
    Self { transformer }
  }
}

impl<O: Send + 'static, I: Send + 'static> BehaviorInterceptor<O, I> for TransformMessagesInterceptor<O, I> {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<O>,
    message: O,
    target: &ReceiveTarget<'_, I>,
  ) -> Result<PartialReceive<I>, ActorError> {
    let transformed = self.transformer.apply(message);
    match InterceptorDecision::decide_transform_match(transformed.is_some()) {
      | InterceptorDecision::ForwardTransformed => {
        let inner_message = transformed.expect("matched transformer produced Some");
        target.apply(ctx, inner_message)
      },
      | _ => Ok(PartialReceive::Handled(Behaviors::unhandled())),
    }
  }

  fn is_same(&self, other: &AnyBehaviorInterceptor<'_>) -> bool {
    let other_info = other.transform_messages_info();
    let decision = match other_info {
      | Some((other_id, _)) => InterceptorDecision::decide_transform_is_same(self.transformer.id(), true, other_id),
      | None => InterceptorDecision::decide_transform_is_same(self.transformer.id(), false, 0),
    };
    match decision {
      | InterceptorDecision::SameTransform => true,
      | InterceptorDecision::TransformConflict => {
        let (_, other_loc) = other_info.expect("conflict requires other transform_messages info");
        panic!(
          "transformMessages can only be used one time in the same behavior stack. One defined in {}, and another in \
           {}",
          self.transformer.location(),
          other_loc,
        );
      },
      | _ => false,
    }
  }

  fn transform_messages_info(&self) -> Option<(u64, &'static Location<'static>)> {
    Some((self.transformer.id(), self.transformer.location()))
  }
}
