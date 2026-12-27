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

//! Turns a panic of user code into an [`ActorError`].

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_port::execution_host;

/// Runs `body` and returns its panic as an error, which the caller settles before it fails, as a
/// `catch` with `NonFatal` does in Pekko. The error keeps the payload of the panic.
pub(crate) fn catch_panic<R>(body: impl FnOnce() -> Result<R, ActorError>) -> Result<R, ActorError> {
  let mut body = Some(body);
  let mut outcome = None;
  match execution_host().catch(&mut || {
    if let Some(body) = body.take() {
      outcome = Some(body());
    }
  }) {
    | Ok(()) => outcome.expect("the execution host runs the body before returning Ok"),
    | Err(payload) => Err(ActorError::from_panic_payload(payload)),
  }
}
