// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Which ids of DNS requests are taken, and until when.

mod id_draws;
mod question_outcome;
mod question_step;
mod reserved_ids;

pub use id_draws::IdDraws;
pub use question_outcome::QuestionOutcome;
pub use question_step::QuestionStep;
pub use reserved_ids::ReservedIds;
