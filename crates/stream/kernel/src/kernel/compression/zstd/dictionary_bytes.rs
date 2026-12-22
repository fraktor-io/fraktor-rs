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

//! The bytes of a zstd dictionary slice (`ZstdDictionaryImpl.requireSlice`,
//! `ZstdDecompressor.dictionaryBytes`).

use alloc::{format, vec::Vec};

use fraktor_stream_kernel_domain::compression::{DictionaryShape, DictionarySlice};

use crate::kernel::{compression::zstd::ZstdDictionary, error::StreamError, io::IllegalArgumentError};

/// The checked shape of `dictionary` (`ZstdCompressor.loadDictionary`).
///
/// # Errors
/// Returns `IllegalArgumentError` when only one of offset and length is set.
pub(crate) fn dictionary_shape(dictionary: &ZstdDictionary) -> Result<DictionaryShape, StreamError> {
  match DictionaryShape::classify(
    dictionary.level().is_some(),
    dictionary.offset().is_some(),
    dictionary.length().is_some(),
  ) {
    | DictionaryShape::Unpaired => {
      Err(StreamError::from_error(IllegalArgumentError::new("ZstdDictionary offset and length must be set together")))
    },
    | shape => Ok(shape),
  }
}

/// The bytes of the dictionary's slice, or all of them without a slice (`requireSlice`).
///
/// # Errors
/// Returns `IllegalArgumentError` when the slice is not inside the dictionary or only one of offset
/// and length is set.
pub(crate) fn dictionary_bytes(dictionary: &ZstdDictionary) -> Result<Vec<u8>, StreamError> {
  let bytes = dictionary.dictionary().to_vec();
  match (dictionary_shape(dictionary)?, dictionary.offset(), dictionary.length()) {
    | (DictionaryShape::Slice | DictionaryShape::SliceWithLevel, Some(offset), Some(length)) => {
      let size = i32::try_from(bytes.len()).unwrap_or(i32::MAX);
      if !DictionarySlice::is_within(offset, length, size) {
        return Err(StreamError::from_error(IllegalArgumentError::requirement_failed(&format!(
          "ZstdDictionary offset [{offset}] and length [{length}] must be within the dictionary of [{}] bytes",
          bytes.len()
        ))));
      }
      let start = offset as usize;
      Ok(bytes[start..start + length as usize].to_vec())
    },
    | _ => Ok(bytes),
  }
}
