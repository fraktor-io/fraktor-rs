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

//! Extracts the address and the path elements of an absolute actor path.

use alloc::string::String;
use alloc::string::ToString;
use alloc::vec::Vec;

use crate::kernel::actor::address::UriParts;
use fraktor_actor_kernel_domain::actor::Address;

/// Entry point for splitting an absolute actor path into its address and its
/// name elements.
///
/// Mirrors `org.apache.pekko.actor.ActorPathExtractor`.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ActorPathExtractor;

impl ActorPathExtractor {
  /// Splits `path` into its address and name elements, or returns `None`
  /// when `path` is not an absolute actor path.
  ///
  /// The raw path is split on `/` without percent-decoding, a fragment is
  /// appended to the last element after `#`, and the element before the
  /// first `/` is dropped, as `split(path, uri.getRawFragment).drop(1)` does.
  pub(crate) fn try_apply(path: &str) -> Option<(Address, Vec<String>)> {
    let parts = UriParts::parse(path)?;
    let address = parts.address()?;
    let mut elements: Vec<String> = parts.raw_path().split('/').map(str::to_string).collect();
    if let Some(fragment) = parts.raw_fragment() {
      let last = elements.len() - 1;
      elements[last].push('#');
      elements[last].push_str(fragment);
    }
    elements.remove(0);
    Some((address, elements))
  }
}
