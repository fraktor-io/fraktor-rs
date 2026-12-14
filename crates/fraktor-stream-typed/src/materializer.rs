// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Typed `SystemMaterializer` and actor-context-bound `TypedMaterializer`
//! (`Materializer.scala:200-290`, `SystemMaterializer.scala`).

mod bound_materializer_actor;
mod system_materializer;
mod system_materializer_id;
mod typed_materializer;

pub use system_materializer::SystemMaterializer;
pub use typed_materializer::TypedMaterializer;
