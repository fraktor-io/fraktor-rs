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

//! The specs of `coordination` and the replays of its models.

mod cached_walks;
mod error_log_order_test;
mod host;
mod lease_construction_mbt_test;
mod lease_contract_mbt_test;
mod lease_health_check_spec;
mod lease_lookup_naming_test;
mod lease_ownership_spec;
mod lease_provider_spec;
mod lease_provider_test;
mod named_values;
mod setup_drop_mbt_test;
mod setup_drop_test;
mod timeout_settings_spec;
