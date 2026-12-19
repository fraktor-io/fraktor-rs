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

//! The port for the ids of DNS requests: the generator, its policy, and the
//! error it reports.

mod id_generation_error;
mod id_generator;
mod id_generator_policy;

pub use id_generation_error::IdGenerationError;
pub use id_generator::IdGenerator;
pub use id_generator_policy::IdGeneratorPolicy;
