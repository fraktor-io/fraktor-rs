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

//! The specs of Apache Pekko for the pure part of the cluster sharding, and the cases that they leave open.

mod coordinator_state_spec;
mod deprecated_least_shard_allocation_strategy_spec;
mod entities_spec;
mod least_shard_allocation_strategy_randomized_spec;
mod least_shard_allocation_strategy_spec;
mod region_entry_spec;
mod support;
