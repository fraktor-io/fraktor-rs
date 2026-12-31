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

//! What the typed kernel sets aside for an effector and for a guardian that starts, if nobody comes
//! for it (#3906).

use std::convert::Infallible;
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::extension::ExtensionError;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors};
use fraktor_actor_typed_kernel::context::{ActorContext, EffectorScope};
use fraktor_actor_typed_kernel::extension::{Extension, ExtensionId, TypedExtensionsSetup};
use fraktor_actor_typed_kernel::stash::StashBuffer;
use fraktor_testkit_typed::TestError;

use super::stage::{Holder, Notes, Order};

/// Runs in the scope of an effector and asks it for two unstashes at `Hold`. Each has a function that
/// owns a value. No effector takes them.
pub(super) fn asking_an_effector(notes: &Notes) -> Behavior<Order> {
  let (notes, stash) = (notes.clone(), StashBuffer::new(2));
  Behaviors::receive(move |ctx: &mut dyn ActorContext<Order>, order| match order {
    | Order::Hold(holder) => {
      *ctx.effector_scope().expect("a scope") = EffectorScope::running();
      for value in notes.values(holder) {
        stash.stash(Order::Ping);
        let wrap = move |order| {
          let _kept = &value;
          order
        };
        stash.unstash(ctx, Behaviors::same(), 1, wrap);
      }
      Behaviors::same()
    },
    | Order::End => Behaviors::stopped(),
    | _ => Behaviors::same(),
  })
}

struct Loaded;

impl Extension for Loaded {}

/// An extension that gives the guardian a message at which it fails, and two values behind it.
struct Early(Notes, Holder);

impl ExtensionId for Early {
  type Ext = Loaded;

  fn create_extension(&self, system: &ActorSystem<Infallible>) -> Result<Loaded, ExtensionError> {
    let guardian = system.guardian().unsafe_upcast::<Order>();
    guardian.tell(Order::Ping);
    self.0.values(self.1).into_iter().for_each(|value| guardian.tell(Order::Keep(value)));
    Ok(Loaded)
  }
}

/// A system whose guardian got messages before its start and has not handled them yet. It fails at
/// the first one.
pub(super) struct StartingGuardian(ActorSystem<Order>);

impl StartingGuardian {
  pub(super) fn new(notes: &Notes, holder: Holder) -> Self {
    let setup = TypedExtensionsSetup::new().with_library_extension(Early(notes.clone(), holder));
    let fails = Behaviors::try_receive(|_: &mut dyn ActorContext<Order>, _| {
      Err(TestError::new("the guardian fails (expected)").into())
    });
    let boundary = Arc::new(ChannelBoundary::new());
    let system =
      ActorSystem::try_with_setup(fails, "EarlyMessages", boundary, ActorSystemSetup::empty().with_setup(setup))
        .expect("the system starts");
    system.classic().set_event_sink(Arc::new(notes.clone()));
    Self(system)
  }

  /// Runs the system, and returns whether it has ended with its guardian.
  pub(super) fn fails(self) -> bool {
    self.0.classic().downgrade().run_until_idle();
    self.0.when_terminated().is_completed()
  }
}
