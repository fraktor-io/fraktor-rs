// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Race two Classic lookups as in Pekko v2.0.0 TailChopping.scala:28-66.

mod deadline;
mod lookup;
mod outcome;
mod reply;
mod tail_chopping;

use deadline::Deadline;
pub use lookup::Lookup;
pub use outcome::Outcome;
pub use reply::Reply;
pub use tail_chopping::TailChopping;
