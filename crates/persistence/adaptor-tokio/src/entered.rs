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

//! Drops the plugin in its runtime even when a detached task releases its last reference.

use std::ops::Deref;

use tokio::runtime::Handle;

pub(crate) struct Entered<T> {
  pub(crate) handle: Handle,
  inner: Option<T>,
}

impl<T> Entered<T> {
  pub(crate) const fn new(inner: T, handle: Handle) -> Self {
    Self { inner: Some(inner), handle }
  }
}

impl<T> Deref for Entered<T> {
  type Target = T;

  fn deref(&self) -> &T {
    self.inner.as_ref().expect("plugin used after drop")
  }
}

impl<T> Drop for Entered<T> {
  fn drop(&mut self) {
    let _entered = self.handle.enter();
    drop(self.inner.take());
  }
}
