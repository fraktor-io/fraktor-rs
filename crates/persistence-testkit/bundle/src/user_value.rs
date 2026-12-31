// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A value of the user that a test kit or one of its results holds.

use std::{
  fmt::{Debug, Formatter, Result as FmtResult},
  ops::Deref,
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

/// Holds one value of the user until its owner returns it or lets it go, and keeps a panic of its
/// drop inside.
///
/// A call that fails unwinds while it holds such values. A second panic would abort the process of
/// the test and hide why the call failed. A result holds several of them side by side, and two that
/// panic would abort the process as well. Pekko leaves the values to the garbage collector.
///
/// The results compare, clone and show their values, and read them in `const` functions, which the
/// `UserValue` of the actor kernel does not offer.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct UserValue<V>(DropOneByOne<Option<V>>);

impl<V> UserValue<V> {
  pub(crate) const fn new(value: V) -> Self {
    Self(DropOneByOne(Some(value)))
  }

  pub(crate) const fn get(&self) -> &V {
    self.0 .0.as_ref().expect("nobody has taken the value out")
  }

  /// Hands the value back to the user.
  pub(crate) fn into_inner(mut self) -> V {
    self.0.take().expect("only this call takes the value out")
  }
}

impl<V> Deref for UserValue<V> {
  type Target = V;

  fn deref(&self) -> &V {
    self.get()
  }
}

/// Shows the value alone, because it is part of the messages of the test kits.
impl<V: Debug> Debug for UserValue<V> {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
    (**self).fmt(formatter)
  }
}
