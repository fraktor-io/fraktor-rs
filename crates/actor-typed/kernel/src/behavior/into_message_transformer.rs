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

//! Conversion into a [`MessageTransformer`].

use crate::behavior::MessageTransformer;

/// Converts a closure or a reusable [`MessageTransformer`] into a
/// [`MessageTransformer`] for [`Behavior::transform_messages`](crate::behavior::Behavior::transform_messages).
///
/// Passing a closure creates a fresh transformer with a new identity on every
/// call; passing a [`MessageTransformer`] (or a reference to one) preserves
/// its identity across recursive or repeated wraps.
pub trait IntoMessageTransformer<O: 'static, I: 'static> {
  /// Converts `self` into a [`MessageTransformer`].
  #[track_caller]
  fn into_message_transformer(self) -> MessageTransformer<O, I>;
}

impl<O: 'static, I: 'static, F> IntoMessageTransformer<O, I> for F
where
  F: Fn(O) -> Option<I> + Send + Sync + 'static,
{
  #[track_caller]
  fn into_message_transformer(self) -> MessageTransformer<O, I> {
    MessageTransformer::new(self)
  }
}

impl<O: 'static, I: 'static> IntoMessageTransformer<O, I> for MessageTransformer<O, I> {
  fn into_message_transformer(self) -> MessageTransformer<O, I> {
    self
  }
}

impl<O: 'static, I: 'static> IntoMessageTransformer<O, I> for &MessageTransformer<O, I> {
  fn into_message_transformer(self) -> MessageTransformer<O, I> {
    self.clone()
  }
}
