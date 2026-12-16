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

//! Classic customer updates with a bounded set of concurrent storage asks.
//! Pekko v2.0.0 InteractionPatternsSpec.scala:594-646 and PipeToSupport.scala:31-35.

mod completed;
mod customer_repository;
mod update;
mod update_result;

use completed::Completed;
pub use customer_repository::CustomerRepository;
pub use update::Update;
pub use update_result::UpdateResult;
