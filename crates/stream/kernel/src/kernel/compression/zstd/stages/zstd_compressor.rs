// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `ZstdCompressor`
//! (`stream/src/main/scala/org/apache/pekko/stream/impl/io/compression/ZstdCompressor.scala:30-142`).

use alloc::{boxed::Box, vec, vec::Vec};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_domain::compression::{DictionaryShape, ZstdParameterBounds};
use fraktor_stream_port::zstd::{
  ZstdCodecFactoryPort, ZstdCompressContextPort, ZstdDictCompressPort, ZstdEndDirective,
};

use crate::kernel::{
  compression::{
    codec_call,
    zstd::{dictionary_bytes, dictionary_shape, ZstdDictionary},
    Compressor,
  },
  error::StreamError,
};

const OUTPUT_BUFFER_SIZE: usize = 65_536;

/// Compresses into zstd frames with a compression context and an optional dictionary.
pub struct ZstdCompressor {
  context: Box<dyn ZstdCompressContextPort>,
  dict_compress: Option<Box<dyn ZstdDictCompressPort>>,
  output: Vec<u8>,
}

impl ZstdCompressor {
  /// A compressor at the default level without a dictionary (`new ZstdCompressor`).
  ///
  /// # Errors
  /// Returns the libzstd failure of the setup.
  pub fn with_defaults(factory: &dyn ZstdCodecFactoryPort) -> Result<Self, StreamError> {
    Self::new(factory, ZstdParameterBounds::DEFAULT_LEVEL, None, 0)
  }

  /// A compressor at `level` with `dictionary` and a window of `2^window_log` bytes (0 for the
  /// default of the level). A failing setup closes the context and the digested dictionary it
  /// opened before it returns the error (`ZstdCompressor.scala:53-62`, `92-100`).
  ///
  /// # Errors
  /// Returns `IllegalArgumentError` for a dictionary slice outside the dictionary or an unpaired
  /// offset and length, or the libzstd failure.
  pub fn new(
    factory: &dyn ZstdCodecFactoryPort,
    level: i32,
    dictionary: Option<&ZstdDictionary>,
    window_log: i32,
  ) -> Result<Self, StreamError> {
    let mut context = factory.new_compress_context();
    match Self::setup(factory, context.as_mut(), level, dictionary, window_log) {
      | Ok(dict_compress) => Ok(Self { context, dict_compress, output: vec![0; OUTPUT_BUFFER_SIZE] }),
      | Err(error) => {
        context.close();
        Err(error)
      },
    }
  }

  fn setup(
    factory: &dyn ZstdCodecFactoryPort,
    context: &mut dyn ZstdCompressContextPort,
    level: i32,
    dictionary: Option<&ZstdDictionary>,
    window_log: i32,
  ) -> Result<Option<Box<dyn ZstdDictCompressPort>>, StreamError> {
    codec_call(|| context.set_level(level))?;
    if window_log != 0 {
      codec_call(|| context.set_window_log(window_log))?;
    }
    match dictionary {
      | Some(dictionary) => Self::load_dictionary(factory, context, dictionary),
      | None => Ok(None),
    }
  }

  fn load_dictionary(
    factory: &dyn ZstdCodecFactoryPort,
    context: &mut dyn ZstdCompressContextPort,
    dictionary: &ZstdDictionary,
  ) -> Result<Option<Box<dyn ZstdDictCompressPort>>, StreamError> {
    let shape = dictionary_shape(dictionary)?;
    let bytes = dictionary_bytes(dictionary)?;
    match (shape, dictionary.level()) {
      | (DictionaryShape::WholeWithLevel | DictionaryShape::SliceWithLevel, Some(level)) => {
        let mut digested = codec_call(|| factory.new_dict_compress(&bytes, level))?;
        match codec_call(|| context.load_dict_compress(digested.as_ref())) {
          | Ok(()) => Ok(Some(digested)),
          | Err(error) => {
            digested.close();
            Err(error)
          },
        }
      },
      | _ => {
        codec_call(|| context.load_dictionary(&bytes))?;
        Ok(None)
      },
    }
  }

  fn compress_stream(&mut self, input: &ByteString, directive: ZstdEndDirective) -> Result<ByteString, StreamError> {
    let mut builder = Vec::new();
    let fragments: Vec<&[u8]> = input.as_non_empty_byte_slices().collect();
    let last = fragments.len().saturating_sub(1);
    for (index, fragment) in fragments.iter().enumerate() {
      let fragment_directive = if index == last { directive } else { ZstdEndDirective::Continue };
      self.compress_buffer(fragment, fragment_directive, &mut builder)?;
    }
    if input.is_empty() && directive != ZstdEndDirective::Continue {
      self.compress_buffer(&[], directive, &mut builder)?;
    }
    Ok(ByteString::from(builder))
  }

  fn compress_buffer(
    &mut self,
    input: &[u8],
    directive: ZstdEndDirective,
    builder: &mut Vec<u8>,
  ) -> Result<(), StreamError> {
    let mut remaining = input;
    loop {
      let context = &mut self.context;
      let output = &mut self.output;
      let progress = codec_call(|| context.compress_stream(remaining, output, directive))?;
      builder.extend_from_slice(&self.output[..progress.produced]);
      remaining = &remaining[progress.consumed..];
      let done = if directive == ZstdEndDirective::Continue { remaining.is_empty() } else { progress.flushed };
      if done {
        return Ok(());
      }
    }
  }
}

impl Compressor for ZstdCompressor {
  fn compress(&mut self, input: &ByteString) -> Result<ByteString, StreamError> {
    self.compress_stream(input, ZstdEndDirective::Continue)
  }

  fn flush(&mut self) -> Result<ByteString, StreamError> {
    self.compress_stream(&ByteString::empty(), ZstdEndDirective::Flush)
  }

  fn finish(&mut self) -> Result<ByteString, StreamError> {
    self.compress_stream(&ByteString::empty(), ZstdEndDirective::End)
  }

  fn compress_and_flush(&mut self, input: &ByteString) -> Result<ByteString, StreamError> {
    self.compress_stream(input, ZstdEndDirective::Flush)
  }

  fn compress_and_finish(&mut self, input: &ByteString) -> Result<ByteString, StreamError> {
    self.compress_stream(input, ZstdEndDirective::End)
  }

  fn close(&mut self) {
    self.context.close();
    if let Some(dict_compress) = self.dict_compress.as_mut() {
      dict_compress.close();
    }
  }
}
