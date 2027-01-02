// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Actors that make a behavior which never runs, and which nobody else owns (#4214): one whose own
//! factory panics, and children whose names are refused.

use std::{
  panic::{catch_unwind, panic_any, AssertUnwindSafe},
  sync::Arc,
};

use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};
use fraktor_testkit_typed::TestError;

use crate::{
  ending_typed_behavior::{Command, Ending, Surface},
  frail::{Frail, Journal},
};

/// A deferred behavior whose factory owns a value, and ends as `made` does.
fn deferred(journal: &Arc<Journal>, made: impl Fn() -> Behavior<Command> + Send + Sync + 'static) -> Behavior<Command> {
  let value = Frail::new(journal);
  Behaviors::setup(move |_ctx| {
    value.touch();
    made()
  })
}

/// Spawns a child that owns a value under `name`, which is refused with a panic.
fn spawn_in_vain(ctx: &mut dyn ActorContext<Command>, journal: &Arc<Journal>, name: &str) {
  ctx.spawn(deferred(journal, Behaviors::empty), name);
}

/// Spawns one child under a taken name and one under an illegal name. The actor catches the first
/// refusal, and with [`Ending::Replace`] the second one as well.
fn spawn_both(ctx: &mut dyn ActorContext<Command>, journal: &Arc<Journal>, how: Ending) {
  let taken = catch_unwind(AssertUnwindSafe(|| spawn_in_vain(ctx, journal, "taken")));
  assert!(taken.is_err(), "the name of a child is taken");
  if how == Ending::Fail {
    spawn_in_vain(ctx, journal, "no name");
  } else {
    let illegal = catch_unwind(AssertUnwindSafe(|| spawn_in_vain(ctx, journal, "no name")));
    assert!(illegal.is_err(), "a name has no space");
  }
}

/// The behavior that makes the others when it gets the command that ends it. `next` is the one behind
/// it.
pub(crate) fn making(
  ctx: &mut dyn ActorContext<Command>,
  journal: &Arc<Journal>,
  (surface, how): (Surface, Ending),
  next: Behavior<Command>,
) -> Behavior<Command> {
  ctx.spawn(Behaviors::ignore::<()>(), "taken");
  let journal = Arc::clone(journal);
  Behaviors::receive(move |ctx: &mut dyn ActorContext<Command>, command| {
    if !matches!(command, Command::Fail | Command::Replace) {
      return Behaviors::same();
    }
    if surface == Surface::ReturnedFactory {
      return deferred(&journal, || panic_any(TestError::new("the factory panics (expected)")));
    }
    spawn_both(ctx, &journal, how);
    next.clone()
  })
}
