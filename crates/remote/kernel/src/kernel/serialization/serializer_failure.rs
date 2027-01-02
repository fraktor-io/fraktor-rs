// SPDX-License-Identifier: Apache-2.0

//! What a serializer of the user throws (`Codecs.scala:175-176, 693-694`).

use core::error::Error;

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, drop_one_by_one::DropOneByOne};
use fraktor_actor_port::{execution_host, PanicPayload};

/// The failure of one call into a serializer, which Pekko catches as one `Throwable`.
///
/// Both values belong to the user, whose `Drop` may panic. A second panic in the unwind of the first one ends the
/// process, so each value keeps the panic of its `Drop` inside from the moment the serializer hands it over.
pub(crate) enum SerializerFailure<E> {
  /// The error that the serializer returned.
  Returned(DropOneByOne<Option<E>>),
  /// The payload of its panic.
  Raised(DropOneByOne<Option<PanicPayload>>),
}

impl<E> SerializerFailure<E> {
  pub(crate) const fn returned(error: E) -> Self {
    Self::Returned(DropOneByOne(Some(error)))
  }

  pub(crate) const fn raised(payload: PanicPayload) -> Self {
    Self::Raised(DropOneByOne(Some(payload)))
  }

  /// Runs `body`, which calls a serializer.
  pub(crate) fn catching<R>(body: impl FnOnce() -> Result<R, E>) -> Result<R, Self> {
    match catch_panic(body) {
      | Ok(outcome) => outcome.map_err(Self::returned),
      | Err(payload) => Err(Self::raised(payload)),
    }
  }
}

impl<E: 'static> SerializerFailure<E> {
  /// The error of the serializer, whether it returned it or panicked with it.
  pub(crate) fn error(&self) -> Option<&E> {
    match self {
      | Self::Returned(error) => error.as_ref(),
      | Self::Raised(payload) => payload.as_ref().and_then(|payload| payload.downcast_ref()),
    }
  }
}

impl<E: Error + Send + Sync + 'static> SerializerFailure<E> {
  /// The value itself, with its type, which tells one failure from another (`SerializationErrorSpec.scala:57`).
  ///
  /// It does not ask the value for its text. `FailureCause::from_actor_error` does that, once and for everybody.
  pub(crate) fn into_error(self) -> ActorError {
    match self {
      | Self::Returned(error) => ActorError::from(taken(error)),
      | Self::Raised(payload) => match taken(payload).downcast::<E>() {
        | Ok(error) => ActorError::from(*error),
        | Err(payload) => ActorError::from_panic_payload(payload),
      },
    }
  }
}

/// Runs `body`, and returns the payload of its panic. On a host that cannot unwind, a panic ends the program as usual.
pub(crate) fn catch_panic<R>(body: impl FnOnce() -> R) -> Result<R, PanicPayload> {
  let (mut body, mut result) = (Some(body), None);
  execution_host().catch(&mut || result = body.take().map(|body| body()))?;
  Ok(result.expect("the execution host runs the body"))
}

fn taken<V>(value: DropOneByOne<Option<V>>) -> V {
  value.into_inner().expect("the value stays until it is taken once")
}
