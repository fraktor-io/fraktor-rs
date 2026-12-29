// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2021-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A list that orders values by how often they were updated.

mod frequency_list_error;
#[cfg(test)]
mod frequency_list_mbt_test;
mod frequency_list_value;
#[cfg(test)]
mod list_property_test;
#[cfg(test)]
mod list_spec_test;

pub(crate) use frequency_list_error::FrequencyListError;
pub(crate) use frequency_list_value::FrequencyList;
