// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! A target whose conversion to a classic reference goes wrong, and a stage that hides its failure (#4224).

use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::Arc,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_path::ActorPath, actor_ref::ActorRef as ClassicActorRef},
  message::Message,
  UserValue,
};
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, internal::actor_ref::ActorRefImpl};
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  graph_ops::GraphStage,
  shape::Inlet,
  stage::{CreateContext, InHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

use super::{
  bench::Way,
  brittle::{Bomb, Value},
};

pub(crate) const CONVERSION_PANIC: &str = "the conversion of the target panics (expected)";

/// What [`BrittleTarget`] answers when a builder asks for its classic reference.
#[derive(Clone, Copy)]
pub(crate) enum Conversion {
  Works,
  Refuses,
  Panics,
}

impl Conversion {
  pub(crate) const fn of(way: Way) -> Self {
    match way {
      | Way::Refused => Self::Refuses,
      | Way::ConversionFails => Self::Panics,
      | _ => Self::Works,
    }
  }
}

/// A typed reference that the user has written.
pub(crate) struct BrittleTarget {
  actor: ActorRef<Value>,
  conversion: Conversion,
  _bomb: Option<Bomb>,
}

impl BrittleTarget {
  pub(crate) fn wrap(actor: ActorRef<Value>, conversion: Conversion, bomb: Option<Bomb>) -> ActorRef<Value> {
    ActorRef::new(Arc::new(Self { actor, conversion, _bomb: bomb }))
  }
}

impl ActorRefImpl<Value> for BrittleTarget {
  fn tell(&self, message: Value) {
    self.actor.tell(message);
  }

  fn envelope(&self, message: Value) -> Option<Message> {
    self.actor.envelope(message)
  }

  fn path(&self) -> &ActorPath {
    self.actor.path()
  }

  fn uid(&self) -> i32 {
    self.actor.uid()
  }

  fn classic_ref(&self) -> Option<ClassicActorRef> {
    match self.conversion {
      | Conversion::Works => self.actor.classic_ref(),
      | Conversion::Refuses => None,
      | Conversion::Panics => panic!("{CONVERSION_PANIC}"),
    }
  }
}

type FailureFunction = Arc<UserValue<Box<dyn Fn(StreamError) -> Value + Send + Sync>>>;

/// A broken stage of a plain sink: it calls the failure function, and completes as if it had not panicked.
#[derive(Clone)]
pub(crate) struct SwallowingSink {
  failure: FailureFunction,
  _kept: Arc<[UserValue<Bomb>; 2]>,
}

impl SwallowingSink {
  pub(crate) fn new(failure: impl Fn(StreamError) -> Value + Send + Sync + 'static, kept: [Bomb; 2]) -> Self {
    Self { failure: Arc::new(UserValue::new(Box::new(failure))), _kept: Arc::new(kept.map(UserValue::new)) }
  }
}

impl InHandler for SwallowingSink {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    // The caller keeps the error, so that no second panic meets the one of the function.
    let error = UserValue::new(error);
    let swallowed = catch_unwind(AssertUnwindSafe(|| (self.failure)(error.clone())));
    assert!(swallowed.is_err(), "the failure function panics");
    cx.complete_stage();
    Ok(())
  }
}

impl GraphStage for SwallowingSink {
  type Shape = Inlet<Value>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_in_handler(0, Box::new(self.clone()));
    Ok((logic, NotUsed))
  }
}
