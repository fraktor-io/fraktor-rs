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

//! One temporary reply adapter per pending storage request.

use std::sync::Arc;

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext, FunctionRef, Status},
  message::Message,
  timing::timeout::Timeout,
};

use super::{Completed, Update, UpdateResult};

const CAPACITY: usize = 10;

/// Pipes each storage reply back through the repository mailbox before freeing its slot.
pub struct CustomerRepository {
  store: ActorRef,
  timeout: Timeout,
  pending: [Option<(Arc<Update>, FunctionRef)>; CAPACITY],
}

impl CustomerRepository {
  /// Storage receives an [`Update`] and replies with unit or [`Status::failure`].
  pub fn new(store: ActorRef, timeout: Timeout) -> Self {
    Self { store, timeout, pending: [const { None }; CAPACITY] }
  }

  fn update(&mut self, ctx: &mut ActorContext<'_>, update: Update) {
    let requester = ctx.sender();
    let Some(slot) = self.pending.iter().position(Option::is_none) else {
      let reason = format!("Max {CAPACITY} concurrent operations supported");
      ctx.tell(&requester, UpdateResult::Failed(update.0, reason));
      return;
    };

    // An allocation identifies one ask even if a restart reuses both the slot and customer ID.
    let operation = Arc::new(update);
    let owner = Arc::clone(&operation);
    let repository = ctx.self_ref();
    let adapter = ctx.add_function_ref(move |_, reply| {
      let result = if let Some(error) = reply.downcast_ref::<Status>().and_then(Status::cause) {
        UpdateResult::Failed(update.0, error.to_string())
      } else if reply.downcast_ref::<()>().is_some() {
        UpdateResult::Saved(update.0)
      } else {
        UpdateResult::Failed(update.0, "Unexpected storage reply".into())
      };
      repository.tell(
        Completed { slot, operation: Arc::clone(&operation), requester: requester.clone(), result },
        repository.no_sender(),
      );
    });
    let recipient = adapter.as_actor_ref();
    self.pending[slot] = Some((owner, adapter));
    self.store.ask_with_timeout(update, self.timeout).pipe_to(recipient);
  }
}

impl Actor for CustomerRepository {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(update) = message.downcast_ref::<Update>() {
      self.update(ctx, *update);
    } else if let Some(done) = message.downcast_ref::<Completed>() {
      let entry = &mut self.pending[done.slot];
      if let Some((_, adapter)) = entry.take_if(|(owner, _)| Arc::ptr_eq(owner, &done.operation)) {
        ctx.remove_function_ref(&adapter)?;
        ctx.tell(&done.requester, done.result.clone());
      }
    }
    Ok(())
  }

  fn post_stop_with_context(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    // The default pre_restart hook calls this before the new instance starts.
    for (_, adapter) in self.pending.iter_mut().filter_map(Option::take) {
      ctx.remove_function_ref(&adapter)?;
    }
    Ok(())
  }
}
