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

//! The proof of which execution context the caller runs in.

use core::marker::PhantomData;

/// Proves that the caller runs in the execution context that [`number`](Self::number) stands for.
///
/// [`ExecutionHost::context_id`](crate::ExecutionHost::context_id) is the word of a host that any
/// safe code can write, so no `unsafe` code may rest on it. This proof is made by `unsafe` code only,
/// and it stays in the context that made it: it is neither `Send` nor `Sync`, so that a host cannot
/// keep the proof of one thread and hand it to another one. Two proofs with the same number, of which
/// one is at hand and the context of the other one still lives, are of the same context.
///
/// ```compile_fail,E0277
/// fn hand_over(proof: fraktor_actor_port::UniqueContextId) {
///   std::thread::spawn(move || proof.number());
/// }
/// ```
///
/// ```compile_fail,E0277
/// static KEPT: std::sync::OnceLock<fraktor_actor_port::UniqueContextId> = std::sync::OnceLock::new();
/// ```
///
/// ```compile_fail,E0133
/// let forged = fraktor_actor_port::UniqueContextId::new(42);
/// ```
#[derive(Debug, PartialEq, Eq)]
pub struct UniqueContextId {
  number: usize,
  stays_in_its_context: PhantomData<*const ()>,
}

impl UniqueContextId {
  /// Vouches that `number` stands for the context of the caller.
  ///
  /// A context runs its code one step after the other: a thread, an interrupt handler, or the only
  /// one of a program without either.
  ///
  /// # Safety
  ///
  /// While the context of the caller lives, no other context of the process may get a proof with the
  /// same `number`, whoever makes it. The address of memory that the context has to itself, such as a
  /// variable of the thread, is such a number.
  #[must_use]
  pub const unsafe fn new(number: usize) -> Self {
    Self { number, stays_in_its_context: PhantomData }
  }

  /// Returns the number that no other living context has.
  #[must_use]
  pub const fn number(&self) -> usize {
    self.number
  }
}
