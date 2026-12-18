// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The operations classic actor contexts, references and systems gain from the
//! adapter.
//!
//! Mirrors the `ClassicActorContextOps`, `ClassicActorRefOps` and
//! `ClassicActorSystemOps` implicit classes of Pekko's
//! `scaladsl/adapter/package.scala`.

mod context_ops;
mod ref_ops;
mod system_ops;

pub use context_ops::ClassicActorContextOps;
pub use ref_ops::ClassicActorRefOps;
pub use system_ops::ClassicActorSystemOps;
