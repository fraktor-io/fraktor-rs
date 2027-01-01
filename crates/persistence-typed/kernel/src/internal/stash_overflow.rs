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

//! Full command stashes in typed persistence (StashManagement.scala:54-72).

use alloc::format;
use core::{any::type_name, num::NonZeroU64};

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, drop_one_by_one::DropOneByOne, message::Message};
use fraktor_actor_typed_kernel::{context::ActorContext, stash::StashOverflowError};
use fraktor_persistence_typed_domain::effector::{
  decide_typed_stash_overflow, TypedStashOverflowOutcome, TypedStashOverflowStrategy,
};
use spin::Mutex;

use super::{DroppedCommand, Input};

/// `stash-capacity` of `pekko.persistence.typed` (`persistence-typed/src/main/resources/reference.conf:29`).
pub(crate) const DEFAULT_STASH_CAPACITY: NonZeroU64 = NonZeroU64::new(4096).expect("not zero");

pub(crate) fn handle_typed_stash_overflow<M: Send + 'static>(
  ctx: &mut dyn ActorContext<M>,
  strategy: TypedStashOverflowStrategy,
  capacity: NonZeroU64,
  input: Input<M>,
) -> Result<(), ActorError> {
  match decide_typed_stash_overflow(strategy) {
    | TypedStashOverflowOutcome::DropAndPublish => {
      let name = match &input {
        | Input::Command(_) => type_name::<M>(),
        | Input::Erased(value) => {
          value.downcast_ref::<Message>().map_or_else(type_name::<M>, Message::payload_type_name)
        },
        | Input::Stop(_) => return Ok(()),
      };
      ctx.log().warn(&format!("Stash buffer is full, dropping message [{name}]"));
      drop_input(ctx, input, "Stash buffer is full");
      Ok(())
    },
    | TypedStashOverflowOutcome::FailActor => {
      // The supervisor hears of the overflow, and not of a panic of this drop.
      drop(DropOneByOne(Some(input)));
      Err(ActorError::from(StashOverflowError::new::<M>(capacity.get() as usize)))
    },
  }
}

pub(crate) fn drop_input<M: Send + 'static>(ctx: &mut dyn ActorContext<M>, input: Input<M>, reason: &str) {
  let message = match input {
    | Input::Command(command) => Message::from_envelope(DroppedCommand::new(command)),
    | Input::Erased(message) => Message::new(Mutex::new(message)),
    | Input::Stop(_) => return,
  };
  ctx.publish_dropped(message, reason);
}
