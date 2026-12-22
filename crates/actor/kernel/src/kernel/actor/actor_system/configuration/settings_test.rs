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

use alloc::string::{String, ToString};

use super::Settings;
use crate::kernel::actor::setup::{ActorSystemSetup, Setup};

use alloc::format;
#[derive(Debug)]
struct Home {
  #[expect(dead_code, reason = "read only through Debug, which renders the settings")]
  path: &'static str,
}

impl Setup for Home {}

fn settings(user_name: Option<&str>) -> Settings {
  let setup = ActorSystemSetup::empty().with_setup(Home { path: "/home/alice/data" });
  Settings::new(String::from("Sys"), setup, user_name.map(String::from))
}

#[test]
fn renders_the_name_and_every_setup() {
  let text = settings(None).to_string();
  assert!(text.contains("name = \"Sys\""), "{text}");
  assert!(text.contains("Home { path: \"/home/alice/data\" }"), "{text}");
}

#[test]
fn replaces_the_user_name_with_a_marker() {
  let text = settings(Some("alice")).to_string();
  assert!(!text.contains("alice"), "{text}");
  assert!(text.contains("/home/<username>/data"), "{text}");
}

#[test]
fn the_debug_form_is_redacted_as_well() {
  let text = format!("{:?}", settings(Some("alice")));
  assert!(!text.contains("alice"), "{text}");
  assert!(text.contains("<username>"), "{text}");
}

#[test]
fn an_empty_user_name_redacts_nothing() {
  assert_eq!(settings(Some("")).to_string(), settings(None).to_string());
}
