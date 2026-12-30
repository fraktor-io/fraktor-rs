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

//! A replay that the in-memory journal answers past the replays of every journal
//! (`InmemJournal.scala:54-62,139-150`).
//!
//! Hidden, because Pekko keeps it for its own modules (`private[persistence]`).

mod message_with_meta;
mod replay_with_meta;

pub use message_with_meta::MessageWithMeta;
pub use replay_with_meta::ReplayWithMeta;
