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

//! The bytes of a [`ByteString`] as the one slice that a port takes.

use alloc::borrow::Cow;

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;

/// Returns the bytes of `bytes` as one slice, so that a port gets each element in one call. Only
/// two or more fragments are copied.
pub(crate) fn contiguous_bytes(bytes: &ByteString) -> Cow<'_, [u8]> {
  let mut fragments = bytes.as_non_empty_byte_slices();
  match (fragments.next(), fragments.next()) {
    | (Some(only), None) => Cow::Borrowed(only),
    | (None, _) => Cow::Borrowed(&[]),
    | _ => Cow::Owned(bytes.to_vec()),
  }
}
