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

//! The envelope a typed message travels in through the kernel, and the loan
//! of its message.

mod erased_message;
mod lent_message;
mod message;
mod slot;

pub(crate) use erased_message::ErasedCarriedMessage;
pub(crate) use lent_message::LentMessage;
pub(crate) use message::CarriedMessage;
pub(crate) use slot::{CarriedSlot, Held, SharedMessage};
