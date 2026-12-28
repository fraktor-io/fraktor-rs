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

//! The cases of `VersionVectorSpec`, `LWWRegisterSpec`, `PruningStateSpec` and `WriteAggregatorSpec`
//! (`distributed-data/src/test/scala/org/apache/pekko/cluster/ddata`) about the domain, with edge cases.

mod lww_register_spec;
mod majority_size_spec;
mod pruning_state_spec;
mod support;
mod version_vector_spec;
