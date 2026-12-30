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

//! Pure decisions of the `statefulMapConcat` operator (`Ops.scala:2544-2625`).

mod stateful_map_concat_recovery;
mod stateful_map_concat_step;

#[cfg(test)]
#[path = "stateful_map_concat_test.rs"]
mod tests;

pub use stateful_map_concat_recovery::StatefulMapConcatRecovery;
pub use stateful_map_concat_step::StatefulMapConcatStep;
