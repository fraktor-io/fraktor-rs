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

//! Specs and model replays of the event-sourced effector in a real actor system.

mod aggregate_fixture;
mod effector_current_behavior_spec;
mod effector_signals_spec;
mod effector_supervision_spec;
mod effector_with_stash_spec;
mod event_sourced_effector_spec;
mod failure_signals_spec;
mod four_phase_hardening_spec;
mod four_phase_host;
mod four_phase_mbt_test;
mod four_phase_pekko_spec;
mod four_phase_pool_mbt_test;
mod mbt_support_test;
mod pekko_behavior_and_failure_spec;
mod pekko_retention_and_adapter_spec;
mod persistence_typed_domain_judgments_mbt_test;
mod persistence_typed_effector_mbt_test;
mod persistence_typed_effector_pool_mbt_test;
mod recovery_permitter_spec;
mod recovery_state_mbt_test;
mod signals_driver;
mod threadless_boundary;
mod typed_stash_overflow_mbt_test;
