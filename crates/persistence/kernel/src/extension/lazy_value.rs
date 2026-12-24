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

//! A value that is made when somebody asks for it first.

use core::cell::OnceCell;

use fraktor_actor_kernel::kernel::sync::LendCell;

/// Does what a `lazy val` of Scala does: one caller makes the value while the
/// others wait for it, and a caller that fails leaves the next one to try.
///
/// A creation that asks for its own value waits for itself, as the actor
/// kernel's [`LendCell`] describes. The same creation never ends in Pekko.
pub(super) struct LazyValue<T>(LendCell<OnceCell<T>>);

impl<T: Clone> LazyValue<T> {
  pub(super) const fn new() -> Self {
    Self(LendCell::new(OnceCell::new()))
  }

  pub(super) fn get_or_create<E>(&self, create: impl FnOnce() -> Result<T, E>) -> Result<T, E> {
    let value = self.0.lend().expect("nobody takes the value out");
    if let Some(value) = value.get() {
      return Ok(value.clone());
    }
    let created = create()?;
    Ok(value.get_or_init(|| created).clone())
  }
}
