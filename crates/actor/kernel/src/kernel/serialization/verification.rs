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

//! The verification that a message can be serialized before an actor gets it.
//!
//! Mirrors the part of `actor/dungeon/Dispatch.scala:172-224` that
//! `serialize-messages` switches on.

mod library_messages;
mod serialization_check;
mod serialization_check_failed;

pub(crate) use library_messages::LibraryMessages;
pub(crate) use serialization_check::SerializationCheck;
pub use serialization_check_failed::SerializationCheckFailed;
