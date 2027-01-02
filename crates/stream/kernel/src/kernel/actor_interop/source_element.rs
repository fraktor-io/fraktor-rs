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

use alloc::boxed::Box;
use core::any::Any;

use fraktor_actor_kernel::kernel::{message::Message, UserValue};

use crate::kernel::stage::SharedSourceMessage;

/// Data the source can move into a downstream port.
pub(crate) enum SourceElement<T> {
  Typed(T),
  Erased(Box<dyn Any + Send>),
}

impl<T> SourceElement<T> {
  fn erase_message(message: Message) -> Self {
    let element = message.try_into_erased_payload().unwrap_or_else(|shared| Box::new(SharedSourceMessage(shared)));
    Self::Erased(element)
  }
}

impl<T: Any + Clone> SourceElement<T> {
  /// Takes the element out of `message`. A message that only gave a clone of it is dropped, and so is one whose
  /// element panics in its `Clone`.
  pub(crate) fn of_message(message: UserValue<Message>) -> Self {
    let Some(element) = message.downcast_ref::<T>().cloned() else {
      return Self::erase_message(message.into_inner());
    };
    Self::Typed(element)
  }
}

impl<T: Any + Send> SourceElement<T> {
  pub(crate) fn into_erased(self) -> Box<dyn Any + Send> {
    match self {
      | Self::Typed(value) => Box::new(value),
      | Self::Erased(value) => value,
    }
  }
}
