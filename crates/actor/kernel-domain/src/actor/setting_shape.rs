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

//! What a configuration holds at one key.

/// What a configuration holds at one key, as far as layering tells values apart.
#[derive(Clone, Copy)]
#[cfg_attr(test, derive(PartialEq, Eq, Debug))]
pub enum SettingShape {
  /// Anything but an object: a string, a number, a list, or `null`.
  Value,
  /// An object, which holds keys of its own.
  Object,
}

impl SettingShape {
  /// Returns what a configuration holds at a key on the path of one of its settings.
  ///
  /// `is_last_key` says whether the path ends at the key, and `is_object` whether the setting at the
  /// end of the path is an object. A key with another key beneath it always holds an object.
  #[must_use]
  pub const fn on_path(is_last_key: bool, is_object: bool) -> Self {
    if is_last_key && !is_object {
      Self::Value
    } else {
      Self::Object
    }
  }
}
