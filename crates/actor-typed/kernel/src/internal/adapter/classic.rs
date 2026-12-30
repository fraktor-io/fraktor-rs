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

//! Typed references to actors of the kernel.

mod actor_ref;
mod erased_handle_ref;
mod erased_ref;
mod message_ref;

pub(crate) use actor_ref::{tell_carried, ClassicRef};
pub(crate) use erased_handle_ref::ErasedClassicHandleRef;
pub(crate) use erased_ref::ErasedClassicRef;
pub(crate) use message_ref::ClassicMessageRef;
