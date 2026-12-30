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

//! The operators `collectFirst` and `collectWhile` (`impl/fusing/CollectFirst.scala`,
//! `impl/fusing/CollectWhile.scala`), and the supervised partial function that they share with `collect`.

mod collect_first_stage;
mod collect_while_stage;
mod partial_function;
mod supervised_partial;

pub(crate) use collect_first_stage::CollectFirstStage;
pub(crate) use collect_while_stage::CollectWhileStage;
pub(crate) use partial_function::PartialFunction;
pub(crate) use supervised_partial::SupervisedPartial;
