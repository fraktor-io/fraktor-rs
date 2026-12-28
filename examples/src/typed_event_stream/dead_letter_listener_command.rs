// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Command protocol for [`dead_letter_listener`](super::dead_letter_listener).

use fraktor_actor_typed_kernel::eventstream::DeadLetter;

/// Commands handled by the typed `DeadLetterListener`.
#[derive(Clone, Debug)]
pub enum DeadLetterListenerCommand {
  /// Wraps a typed [`DeadLetter`] event received from the system `EventStream`.
  DeadLetterWrapper(DeadLetter),
}
