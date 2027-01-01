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

//! Hands an effect to the effector (`Running.scala:225-263,374-407`).

use alloc::{sync::Arc, vec::Vec};

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, drop_one_by_one::DropOneByOne, UserValue};
use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};
use fraktor_persistence_typed_domain::{
  durable_state::{CommandDisposition, EffectPlan, SideEffectOutcome, StoreOperation},
  event_sourcing::effect_bridge::SideEffectKind,
};

use super::{effect::SideEffect, Effect};
use crate::{
  behavior::UserStash,
  internal::{handle_typed_stash_overflow, Input},
  state::{StateSourcedEffector, StateSourcedEffectorConfig},
};

/// Runs `effect`, which the handler returned for `command`.
pub(super) fn run_effect<M, S>(
  ctx: &mut dyn ActorContext<M>,
  effector: &StateSourcedEffector<S, M>,
  stash: &Arc<UserStash<M>>,
  config: &StateSourcedEffectorConfig<S>,
  command: UserValue<M>,
  effect: Effect<S>,
) -> Result<Behavior<M>, ActorError>
where
  M: Clone + Send + 'static,
  S: Send + 'static,
{
  let Effect { primary, steps } = effect;
  let plan = EffectPlan::of(primary);
  match plan.command {
    | CommandDisposition::Consumed => drop(command),
    | CommandDisposition::Unhandled => ctx.on_unhandled(command.into_inner()),
    | CommandDisposition::Stashed if stash.buffer.is_full() => {
      let settings = &config.settings;
      let input = Input::Command(command.into_inner());
      handle_typed_stash_overflow(ctx, settings.stash_overflow_strategy, settings.stash_capacity, input)?;
    },
    | CommandDisposition::Stashed => stash.buffer.try_stash(command.into_inner())?,
  }
  let stash = Arc::clone(stash);
  match plan.store {
    | StoreOperation::Nothing => {
      let outcome = effector.with_state(ctx, |state| run_steps(steps, state))?;
      finish(ctx, &stash, outcome)
    },
    | StoreOperation::Upsert(state) => {
      effector.persist_state(ctx, state, move |ctx, state| finish(ctx, &stash, run_steps(steps, state)))
    },
    | StoreOperation::Delete => {
      let handle = effector.clone();
      effector.delete_state(ctx, move |ctx| {
        let outcome = handle.with_state(ctx, |state| run_steps(steps, state))?;
        finish(ctx, &stash, outcome)
      })
    },
  }
}

fn run_steps<S>(steps: DropOneByOne<Vec<SideEffect<S>>>, state: &S) -> SideEffectOutcome {
  let mut outcome = SideEffectOutcome::NONE;
  for step in steps {
    outcome = outcome.after(&step);
    if let SideEffectKind::Callback(run) | SideEffectKind::Reply(run) = step {
      run(state);
    }
  }
  outcome
}

/// A stopped aggregate still begins an unstash. The effector then sends one command to the dead
/// letters: the oldest one of the user stash if the unstash found any, and otherwise the oldest one
/// that waited for the write (`StashManagement.scala:77-90`, `StashBufferImpl.scala:243-257`). The end
/// of the actor clears both stashes (`DurableStateBehaviorImpl.scala:164-168`).
fn finish<M: Clone + Send + 'static>(
  ctx: &mut dyn ActorContext<M>,
  stash: &Arc<UserStash<M>>,
  outcome: SideEffectOutcome,
) -> Result<Behavior<M>, ActorError> {
  let next = if outcome.stops { Behaviors::stopped() } else { Behaviors::same() };
  if outcome.unstashes {
    stash.start(ctx, next)
  } else {
    Ok(next)
  }
}
