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

//! Command translation and post-commit execution.

use alloc::{format, sync::Arc, vec::Vec};
use core::any::type_name;

use fraktor_actor_kernel::kernel::{
  actor::supervision::ActorError, drop_one_by_one::DropOneByOne, message::Message, UserValue,
};
use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};
use fraktor_persistence_typed_domain::event_sourcing::effect_bridge::{
  classify_effect_dispatch, EffectDispatchPlan, SideEffectKind,
};

use super::{effect::SideEffect, user_stash::UserStash, Effect};
use crate::{internal::DroppedCommand, EffectorError, EventSourcedEffector};

pub(super) fn dispatch<M, E, S>(
  ctx: &mut dyn ActorContext<M>,
  effector: &EventSourcedEffector<S, E, M>,
  stash: &Arc<UserStash<M>>,
  fail_on_overflow: bool,
  command: UserValue<M>,
  effect: Effect<E, S>,
) -> Result<Behavior<M>, ActorError>
where
  M: Clone + Send + 'static,
  E: Send + 'static,
  S: Clone + Send + Sync + 'static,
{
  let Effect { kind, mut events, single, steps } = effect;
  let stop = steps.iter().any(|s| matches!(s, SideEffectKind::Stop));
  let drain = steps.iter().any(|s| matches!(s, SideEffectKind::UnstashAll));
  let plan = classify_effect_dispatch(kind, stop, drain);
  if !plan.valid {
    return Err(ActorError::message("A stashed command cannot stop its actor"));
  }
  if plan.publishes_unhandled {
    ctx.on_unhandled(command.into_inner());
  } else if plan.stashes_command {
    if stash.buffer.is_full() && !fail_on_overflow {
      ctx.log().warn(&format!("Stash buffer is full, dropping message [{}]", type_name::<M>()));
      ctx.publish_dropped(Message::from_envelope(DroppedCommand::new(command.into_inner())), "Stash buffer is full");
    } else {
      stash.buffer.try_stash(command.into_inner())?;
    }
  }
  if !plan.writes_journal {
    return finish(ctx, effector, stash, steps, plan);
  }
  let held = stash.clone();
  let handle = effector.clone();
  let done = move |ctx: &mut dyn ActorContext<M>| finish(ctx, &handle, &held, steps, plan);
  if single {
    let event = events.pop().ok_or(EffectorError::NotReady)?;
    effector.persist_event(ctx, event, move |ctx, event| {
      // Nobody wants the events back, and the end of them fails nobody.
      drop(UserValue::new(event));
      done(ctx)
    })
  } else {
    effector.persist_events(ctx, events.into_inner(), move |ctx, events| {
      drop(DropOneByOne(events));
      done(ctx)
    })
  }
}

fn finish<M, E, S>(
  ctx: &mut dyn ActorContext<M>,
  effector: &EventSourcedEffector<S, E, M>,
  stash: &Arc<UserStash<M>>,
  steps: DropOneByOne<Vec<SideEffect<S>>>,
  plan: EffectDispatchPlan,
) -> Result<Behavior<M>, ActorError>
where
  M: Clone + Send + 'static,
  E: Send + 'static,
  S: Clone + Send + Sync + 'static,
{
  effector.settle_sequence_nr();
  effector.with_state(move |state| {
    for step in steps {
      match step {
        | SideEffectKind::Callback(run) | SideEffectKind::Reply(run) => run(state),
        | SideEffectKind::Stop | SideEffectKind::UnstashAll => {},
      }
    }
  })?;
  // An unstash requests a turn even when the final behavior is stopped. The host
  // sends just the next command to dead letters in that case (Running.scala:1009-1041).
  let next = if plan.stops_after_side_effects { Behaviors::stopped() } else { Behaviors::same() };
  if plan.unstashes_after_side_effects {
    stash.start(ctx, next)
  } else {
    Ok(next)
  }
}
