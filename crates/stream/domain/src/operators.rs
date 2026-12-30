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

//! Pure judgments of the linear operators `limitWeighted` and `mapConcat`
//! (`Ops.scala:855-886`, `MapConcat.scala:36-88`).

mod limit_budget;
mod map_concat_step;

#[cfg(test)]
#[path = "operators_test.rs"]
mod tests;

pub use limit_budget::LimitBudget;
pub use map_concat_step::MapConcatStep;
