// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The actor an actor stage talks to.

use alloc::boxed::Box;

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, PoisonPill},
  UserValue,
};

use crate::kernel::{
  error::StreamError,
  stage::{CreateContext, StageLogic},
  sync::Arc,
};

type Resolve = dyn Fn(&CreateContext<'_>) -> Result<ActorRef, StreamError> + Send + Sync;

/// The actor that a stage sends to or acknowledges: one reference for every materialization, or an
/// actor that belongs to one materialization.
///
/// Pekko's typed builders pass `ref.toClassic` to the classic ones (`ActorSink.scala:73-79`,
/// `ActorSource.scala:101-107`), because both references send the same object. Here the messages of
/// a typed reference need an actor in between that converts them, and it stops with the stage.
#[derive(Clone)]
pub struct StageTarget {
  kind: Kind,
}

enum Kind {
  Shared(ActorRef),
  /// A stage holds other values of the user beside this one (#4178).
  PerMaterialization(UserValue<Arc<Resolve>>),
}

impl Clone for Kind {
  fn clone(&self) -> Self {
    match self {
      | Self::Shared(target) => Self::Shared(target.clone()),
      | Self::PerMaterialization(resolve) => Self::PerMaterialization(UserValue::new((**resolve).clone())),
    }
  }
}

impl StageTarget {
  /// Runs `resolve` for each materialization. The stage owns the actor it returns and stops it with a
  /// `PoisonPill` when the stage stops or cannot be created. An error fails the materialization.
  #[must_use]
  pub fn per_materialization(
    resolve: impl Fn(&CreateContext<'_>) -> Result<ActorRef, StreamError> + Send + Sync + 'static,
  ) -> Self {
    let resolve: Box<Resolve> = Box::new(resolve);
    Self { kind: Kind::PerMaterialization(UserValue::new(Arc::from(resolve))) }
  }

  /// Passes the actor of this materialization to `create`.
  pub(crate) fn materialize<Mat>(
    &self,
    cx: &CreateContext<'_>,
    create: impl FnOnce(ActorRef) -> Result<(StageLogic, Mat), StreamError>,
  ) -> Result<(StageLogic, Mat), StreamError> {
    let resolve = match &self.kind {
      | Kind::Shared(target) => return create(target.clone()),
      | Kind::PerMaterialization(resolve) => resolve,
    };
    let owned = resolve(cx)?;
    match create(owned.clone()) {
      | Ok((mut logic, mat)) => {
        logic.own_actor(owned);
        Ok((logic, mat))
      },
      | Err(error) => {
        owned.tell(PoisonPill, owned.no_sender());
        Err(error)
      },
    }
  }
}

impl From<ActorRef> for StageTarget {
  fn from(target: ActorRef) -> Self {
    Self { kind: Kind::Shared(target) }
  }
}
