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

//! What a user callback may return: a plain value or a `Result`.

use crate::kernel::actor::supervision::ActorError;

/// The return value of a user callback whose failure the runtime catches and
/// goes on from, as Pekko goes on from an exception.
///
/// A callback that cannot fail returns its plain value. One that can fail
/// returns a `Result`, and its `Err` takes the path of Pekko's exception on
/// every host, also in `no_std`, where a panic cannot be caught. An API that
/// takes a callback asks for `Fn() -> R` with `R: IntoCallbackResult<T>` and
/// so accepts both. `E` is the failure type of the layer: [`ActorError`]
/// unless the layer names its own.
///
/// # Which callbacks accept both forms
///
/// - A closure of the user whose value has a type the API names (`()`, `bool`, or a type with an
///   implementation of its own) accepts the plain value and the `Result`.
/// - A closure whose value has a type the caller chooses, such as `FnOnce() -> Result<F, E>`,
///   returns only the `Result`.
/// - A trait method the user implements returns only the `Result`.
///
/// So each named type has its own implementation, and there is none for every
/// `T`. Rust would accept `impl<T, E> IntoCallbackResult<T, E> for T` next to
/// the one for `Result`, but a `Result<T, E>` would then be the value itself or
/// the outcome of a `T`. Where the caller chooses `T`, the compiler cannot tell
/// which and refuses the call (`E0283`). Only this crate can implement the
/// trait for a type of another crate, so an API that names a new value type
/// adds the implementation here or next to that type.
///
/// ```
/// use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, IntoCallbackResult};
///
/// fn matches<R: IntoCallbackResult<bool>>(filter: impl Fn(&str) -> R, text: &str) -> Result<bool, ActorError> {
///   filter(text).into_callback_result()
/// }
///
/// assert!(matches!(matches(|text| text.is_empty(), ""), Ok(true)));
/// assert!(matches!(matches(|text| Ok(text.parse::<u8>()? > 1), "2"), Ok(true)));
/// assert!(matches(|text| Ok(text.parse::<u8>()? > 1), "two").is_err());
/// ```
pub trait IntoCallbackResult<T, E = ActorError> {
  /// Returns the callback's value, or the failure it returned.
  ///
  /// # Errors
  ///
  /// Returns the `Err` of a callback that returned a `Result`.
  fn into_callback_result(self) -> Result<T, E>;
}

impl<T, E> IntoCallbackResult<T, E> for Result<T, E> {
  fn into_callback_result(self) -> Self {
    self
  }
}

impl<E> IntoCallbackResult<(), E> for () {
  fn into_callback_result(self) -> Result<(), E> {
    Ok(())
  }
}

impl<E> IntoCallbackResult<bool, E> for bool {
  fn into_callback_result(self) -> Result<bool, E> {
    Ok(self)
  }
}
