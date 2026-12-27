// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! An immutable map from `i32` keys to `i32` values.

mod immutable_int_map_value;
#[cfg(test)]
mod int_map_property_test;
#[cfg(test)]
mod int_map_spec_test;

pub(crate) use immutable_int_map_value::ImmutableIntMap;
