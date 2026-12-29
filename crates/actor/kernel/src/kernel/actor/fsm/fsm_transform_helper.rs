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

//! The composition of a state function with a transformation of the state
//! it answers.

use core::marker::PhantomData;

use crate::kernel::actor::fsm::Fsm;
use crate::kernel::actor::fsm::FsmState;
use crate::kernel::actor::fsm::FsmView;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::ActorContext;
use crate::kernel::message::Message;

/// What a state function answers: a state, `None` for an event it does not
/// handle, or the error that fails the actor.
type StateAnswer<S, D> = Result<Option<FsmState<S, D>>, ActorError>;

/// A state function waiting for the transformation of the state it answers.
///
/// Mirrors `FSM.TransformHelper` (`FSM.scala:530-533`), which
/// [`Fsm::transform`] returns and whose [`using`](Self::using) builds the
/// composed state function.
pub struct FsmTransformHelper<F, S, D> {
  func: F,
  _types: PhantomData<fn() -> (S, D)>,
}

impl<F, S, D> FsmTransformHelper<F, S, D>
where
  F: FnMut(&mut ActorContext<'_>, &FsmView<S>, &Message, &D) -> Result<Option<FsmState<S, D>>, ActorError>
    + Send
    + 'static,
  S: 'static,
  D: 'static,
{
  /// Returns the state function that answers as the wrapped one does and
  /// then hands the answer to `and_then`.
  ///
  /// Mirrors `TransformHelper.using(andThen)`, which is
  /// `func.andThen(andThen.orElse { case x => x })`: an event the wrapped
  /// function does not handle stays unhandled (`None`), an error passes
  /// through, and `and_then`
  /// is called only with a state the wrapped function answered. The
  /// original's `andThen` is a partial function completed by the
  /// identity; the port's `and_then` is a total function, so a case it
  /// does not change returns the state it was given.
  pub fn using<T>(
    self,
    and_then: T,
  ) -> impl FnMut(&mut ActorContext<'_>, &FsmView<S>, &Message, &D) -> StateAnswer<S, D> + Send + 'static
  where
    T: FnMut(FsmState<S, D>) -> FsmState<S, D> + Send + 'static,
  {
    let mut func = self.func;
    let mut and_then = and_then;
    move |context: &mut ActorContext<'_>, view: &FsmView<S>, event: &Message, data: &D| {
      func(context, view, event, data).map(|answer| answer.map(&mut and_then))
    }
  }
}

impl<S, D> Fsm<S, D>
where
  S: Clone + PartialEq + Send + Sync + 'static,
  D: Send + 'static,
{
  /// Starts transforming the state a state function answers.
  ///
  /// Mirrors `FSM.transform(func)` (`FSM.scala:535`). The composed
  /// function that [`FsmTransformHelper::using`] returns is an ordinary
  /// state function, which [`when`](Self::when),
  /// [`when_with_state_timeout`](Self::when_with_state_timeout), and
  /// [`when_unhandled`](Self::when_unhandled) take as they take any other.
  pub fn transform<F>(func: F) -> FsmTransformHelper<F, S, D>
  where
    F: FnMut(&mut ActorContext<'_>, &FsmView<S>, &Message, &D) -> Result<Option<FsmState<S, D>>, ActorError>
      + Send
      + 'static,
  {
    FsmTransformHelper { func, _types: PhantomData }
  }
}
