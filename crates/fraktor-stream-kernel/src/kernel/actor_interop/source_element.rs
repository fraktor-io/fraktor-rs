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

use fraktor_actor_kernel::kernel::message::Message;

use crate::kernel::stage::SharedSourceMessage;

/// Data the source can move into a downstream port.
pub(crate) enum SourceElement<T> {
  Typed(T),
  Erased(Box<dyn Any + Send>),
}

impl<T> SourceElement<T> {
  pub(crate) fn erase_message(message: Message) -> Self {
    let element = message.try_into_erased_payload().unwrap_or_else(|shared| Box::new(SharedSourceMessage(shared)));
    Self::Erased(element)
  }
}

impl<T: Clone> SourceElement<&T> {
  pub(crate) fn into_owned(self) -> SourceElement<T> {
    match self {
      | Self::Typed(value) => SourceElement::Typed(value.clone()),
      | Self::Erased(value) => SourceElement::Erased(value),
    }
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
