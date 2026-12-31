// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! An actor that puts off the unstashes of the behavior inside it, as an effector does (#3915).

use std::sync::Arc;

use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors},
  context::{ActorContext, EffectorScope},
  stash::StashBuffer,
};

use crate::{
  ending_typed_behavior::Command,
  frail::{Frail, Journal},
};

/// The first message panics when it has its turn. The other two are values of the user.
const MESSAGES: usize = 3;

/// The behavior that asks for the unstashes. Each one brings a function of the user.
fn asking(stash: StashBuffer<Command>, journal: &Arc<Journal>) -> Behavior<Command> {
  let journal = Arc::clone(journal);
  Behaviors::try_receive(move |ctx: &mut dyn ActorContext<Command>, command| match command {
    | Command::Unstash => {
      let function = Frail::new(&journal);
      stash.try_unstash(ctx, Behaviors::same(), MESSAGES, move |stashed| {
        function.touch();
        stashed
      })
    },
    | Command::Burst => panic!("the handler of an unstashed message panics (expected)"),
    | _ => Ok(Behaviors::same()),
  })
}

/// Keeps its messages in a stash. The unstashes wait in the scope of the actor until `Fail` gives
/// them their turn.
pub(crate) fn deferring(ctx: &mut dyn ActorContext<Command>, journal: &Arc<Journal>) -> Behavior<Command> {
  *ctx.effector_scope().expect("the scope of a real actor") = EffectorScope::running();
  let stash = StashBuffer::new(MESSAGES);
  let asking = asking(stash.clone(), journal);
  Behaviors::try_receive(move |ctx: &mut dyn ActorContext<Command>, command| match command {
    | Command::Quit => Ok(Behaviors::stopped()),
    | Command::Burst | Command::Keep(_) => {
      stash.stash(command);
      Ok(Behaviors::same())
    },
    | Command::Fail => {
      let unstashes = ctx.effector_scope().map(EffectorScope::take_unstashes).unwrap_or_default();
      for mut unstash in unstashes {
        assert!(unstash.begin_turn(), "a message waits for its turn");
        let _next: Behavior<Command> = unstash.handle_next(ctx, &asking)?;
      }
      Ok(Behaviors::same())
    },
    | command => {
      asking.interpret_message(ctx, command)?;
      Ok(Behaviors::same())
    },
  })
}

/// Fills the stash, and asks for it twice.
pub(crate) fn commands(journal: &Arc<Journal>) -> [Command; 5] {
  let keep = || Command::Keep(Arc::new(Frail::new(journal)));
  [Command::Burst, keep(), keep(), Command::Unstash, Command::Unstash]
}
