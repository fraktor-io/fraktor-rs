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

use super::PluginSelection;

#[test]
fn a_named_plugin_needs_one_of_the_two_configurations() {
  for default_is_defined in [false, true] {
    let named = |in_system_config, in_lookup_config| {
      PluginSelection::of(false, default_is_defined, in_system_config, in_lookup_config)
    };
    assert_eq!(named(false, false), PluginSelection::NotConfigured);
    assert_eq!(named(true, false), PluginSelection::Configured);
    assert_eq!(named(false, true), PluginSelection::Configured);
    assert_eq!(named(true, true), PluginSelection::Configured);
  }
}

#[test]
fn the_default_plugin_needs_the_configuration_of_the_system() {
  for in_lookup_config in [false, true] {
    let default =
      |is_defined, in_system_config| PluginSelection::of(true, is_defined, in_system_config, in_lookup_config);
    assert_eq!(default(false, false), PluginSelection::DefaultNotDefined);
    assert_eq!(default(false, true), PluginSelection::DefaultNotDefined);
    assert_eq!(default(true, false), PluginSelection::NotConfigured);
    assert_eq!(default(true, true), PluginSelection::Configured);
  }
}
