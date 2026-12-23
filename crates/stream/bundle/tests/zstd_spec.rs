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

//! Port of `stream-tests/src/test/scala/org/apache/pekko/stream/io/compression/ZstdSpec.scala`
//! and `ZstdAutoFlushSpec.scala`, each with the cases of the abstract `CoderSpec.scala` (#1900).
//!
//! The `zstd` crate stands in for zstd-jni: its streams are `ZstdOutputStream` and
//! `ZstdInputStream`, and its constants are `Zstd.minCompressionLevel()` and the others. The Java
//! and Scala DSL calls of the original are the same Rust calls.

extern crate fraktor_actor;

use std::{
  any::Any,
  io::{Read, Result as IoResult},
  panic::{catch_unwind, UnwindSafe},
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream::dsl::Compression;
use fraktor_stream_adaptor_zstd::ZstdCodecFactory;
use fraktor_stream_kernel::kernel::compression::zstd::stages::ZstdCompressor;
use fraktor_stream_kernel::kernel::{
  compression::{
    zstd::{ZstdCompressionSettings, ZstdDecompressionSettings, ZstdDictionary, ZstdError},
    Compressor,
  },
  error::StreamError,
  io::IllegalArgumentError,
  operators::FlowStage,
  traversal::NotUsed,
};
use fraktor_stream_port::zstd::progress::ZstdCompressProgress;
use fraktor_stream_port::zstd::{
  ZstdCodecFactoryPort, ZstdCompressContextPort, ZstdDecompressContextPort, ZstdDictCompressPort, ZstdEndDirective,
};
use fraktor_stream_port::{IoErrorKind, PortIoError};
use fraktor_stream_testkit::testkit::{CoderSpecTexts, LinearStreamProbe};
use zstd::{
  bulk::{Compressor as BulkCompressor, Decompressor},
  stream::{decode_all, encode_all, read::Decoder},
  zstd_safe,
};

struct ZstdCodec<const AUTO_FLUSH: bool>;

impl<const AUTO_FLUSH: bool> ZstdCodec<AUTO_FLUSH> {
  fn new_compressor() -> Box<dyn Compressor> {
    Box::new(ZstdCompressor::with_defaults(&ZstdCodecFactory).expect("compressor"))
  }

  fn encoder_flow() -> Arc<dyn FlowStage<Mat = NotUsed>> {
    Compression::zstd_with_settings(&ZstdCompressionSettings::new().with_auto_flush(AUTO_FLUSH))
  }

  fn decoder_flow(max_bytes_per_chunk: i32) -> Arc<dyn FlowStage<Mat = NotUsed>> {
    Compression::zstd_decompress(max_bytes_per_chunk)
  }

  fn default_decoder_flow() -> Arc<dyn FlowStage<Mat = NotUsed>> {
    Self::decoder_flow(Compression::ZSTD_DECOMPRESS_MAX_BLOCK_SIZE)
  }

  fn stream_encode(input: &[u8]) -> Vec<u8> {
    encode_all(input, zstd_safe::CLEVEL_DEFAULT).expect("ZstdOutputStream")
  }

  fn stream_decode(input: &[u8]) -> Vec<u8> {
    decode_all(input).expect("ZstdInputStream")
  }

  fn is_corrupt_input(error: &StreamError) -> bool {
    error.downcast_ref::<ZstdError>().is_some()
  }

  // Pekko v2.0.0 `ZstdDecompressor.scala:122-133` pushes each decoded frame, and the corrupt frame
  // throws out of `decompressByteBufferStream`, failing the stage.
  const CORRUPT_SUBSEQUENT_BLOCK_MESSAGE: &'static str = "Data corruption detected";
  const DECODED_BEFORE_CORRUPT_SUBSEQUENT_BLOCK: &'static [&'static str] = &["Hello,", " dear "];

  fn corrupt_subsequent_block_failure(error: &StreamError) -> Option<String> {
    error.downcast_ref::<ZstdError>().map(ToString::to_string)
  }

  const fn auto_flush() -> bool {
    AUTO_FLUSH
  }
}

fn bytes_of(bytes: &[u8]) -> ByteString {
  ByteString::from_array(bytes, 0, bytes.len())
}

fn run_flow(input: Vec<ByteString>, flow: Arc<dyn FlowStage<Mat = NotUsed>>) -> Result<ByteString, StreamError> {
  LinearStreamProbe::<ByteString, ByteString>::from_elements(input, vec![flow])
    .run_to_seq()
    .map(|parts| parts.iter().fold(ByteString::empty(), |all, part| all.concat(part)))
}

fn random_bytes(length: usize) -> Vec<u8> {
  let mut seed = 42_u64;
  (0..length)
    .map(|_| {
      seed ^= seed << 13;
      seed ^= seed >> 7;
      seed ^= seed << 17;
      seed.to_le_bytes()[0]
    })
    .collect()
}

fn decode_with_long_max(compressed: &ByteString, window_log_max: u32) -> IoResult<Vec<u8>> {
  let source = compressed.to_vec();
  let mut decoder = Decoder::new(&source[..])?;
  decoder.window_log_max(window_log_max)?;
  let mut output = Vec::new();
  decoder.read_to_end(&mut output)?;
  Ok(output)
}

fn decompress_with_dictionary(compressed: &ByteString, dictionary: &[u8], capacity: usize) -> Vec<u8> {
  Decompressor::with_dictionary(dictionary)
    .and_then(|mut decompressor| decompressor.decompress(&compressed.to_vec(), capacity))
    .expect("Zstd.decompress with a dictionary")
}

fn assert_illegal_argument<T>(result: Result<T, StreamError>) -> String {
  let Err(error) = result else { panic!("an IllegalArgumentError was expected") };
  assert!(error.downcast_ref::<IllegalArgumentError>().is_some(), "not an IllegalArgumentError: {error}");
  error.to_string()
}

fn assert_construction_panic<T>(message: &str, construct: impl FnOnce() -> T + UnwindSafe) {
  let Err(payload) = catch_unwind(construct) else { panic!("construction must panic: {message}") };
  let text = payload.downcast_ref::<String>().expect("a formatted panic message");
  assert!(text.contains(message), "unexpected panic: {text}");
}

#[test]
fn zstd_preconditions_fail_synchronously() {
  // ZstdCompressionSettings.scala:37-44 and ZstdDecompressionSettings.scala:36-40.
  assert_construction_panic("requirement failed: level", || Compression::zstd_with_level(23, None));
  assert_construction_panic("requirement failed: maxBytesPerChunk", || Compression::zstd_decompress(0));
  assert_construction_panic("requirement failed: windowLog", || ZstdCompressionSettings::new().with_window_log(9));
  assert_construction_panic("requirement failed: windowLogMax", || {
    ZstdDecompressionSettings::new().with_window_log_max(9)
  });
}

#[test]
fn closed_zstd_contexts_reject_window_parameters_as_illegal_state() {
  let mut encoder = ZstdCodecFactory.new_compress_context();
  let mut decoder = ZstdCodecFactory.new_decompress_context();
  assert_eq!(encoder.set_window_log(-1).unwrap_err().kind(), IoErrorKind::InvalidArgument);
  assert_eq!(decoder.set_window_log_max(-1).unwrap_err().kind(), IoErrorKind::InvalidArgument);
  encoder.close();
  decoder.close();
  assert_eq!(encoder.set_window_log(-1).unwrap_err().kind(), IoErrorKind::IllegalState);
  assert_eq!(decoder.set_window_log_max(-1).unwrap_err().kind(), IoErrorKind::IllegalState);
}

fn assert_zstd_error(result: Result<ByteString, StreamError>) -> String {
  let error = result.expect_err("a ZstdError was expected");
  let zstd = error.downcast_ref::<ZstdError>().unwrap_or_else(|| panic!("not a ZstdError: {error}"));
  zstd.message().to_owned()
}

fn padded_dictionary() -> Vec<u8> {
  format!("padding{}", CoderSpecTexts::SMALL.repeat(4)).into_bytes()
}

struct RecordedContext(Arc<Mutex<Box<dyn ZstdCompressContextPort>>>);

impl RecordedContext {
  fn set_level(&self, level: i32) -> Result<(), PortIoError> {
    self.0.lock().unwrap().set_level(level)
  }
}

impl ZstdCompressContextPort for RecordedContext {
  fn set_level(&mut self, level: i32) -> Result<(), PortIoError> {
    self.0.lock().unwrap().set_level(level)
  }

  fn set_window_log(&mut self, window_log: i32) -> Result<(), PortIoError> {
    self.0.lock().unwrap().set_window_log(window_log)
  }

  fn load_dictionary(&mut self, dictionary: &[u8]) -> Result<(), PortIoError> {
    self.0.lock().unwrap().load_dictionary(dictionary)
  }

  fn load_dict_compress(&mut self, dictionary: &dyn ZstdDictCompressPort) -> Result<(), PortIoError> {
    let recorded = dictionary.as_any().downcast_ref::<RecordedDictionary>().expect("a recorded dictionary");
    self.0.lock().unwrap().load_dict_compress(recorded.0.lock().unwrap().as_ref())
  }

  fn compress_stream(
    &mut self,
    input: &[u8],
    output: &mut [u8],
    directive: ZstdEndDirective,
  ) -> Result<ZstdCompressProgress, PortIoError> {
    self.0.lock().unwrap().compress_stream(input, output, directive)
  }

  fn close(&mut self) {
    self.0.lock().unwrap().close();
  }
}

#[derive(Clone)]
struct RecordedDictionary(Arc<Mutex<Box<dyn ZstdDictCompressPort>>>);

impl ZstdDictCompressPort for RecordedDictionary {
  fn close(&mut self) {
    self.0.lock().unwrap().close();
  }

  fn as_any(&self) -> &dyn Any {
    self
  }
}

// The context is recorded outside of the compressor, as the original overrides `newCompressCtx`.
#[derive(Default)]
struct RecordingFactory {
  contexts: Mutex<Vec<RecordedContext>>,
  dictionaries: Mutex<Vec<RecordedDictionary>>,
}

impl ZstdCodecFactoryPort for RecordingFactory {
  fn new_compress_context(&self) -> Box<dyn ZstdCompressContextPort> {
    let shared = Arc::new(Mutex::new(ZstdCodecFactory.new_compress_context()));
    self.contexts.lock().unwrap().push(RecordedContext(shared.clone()));
    Box::new(RecordedContext(shared))
  }

  fn new_dict_compress(&self, dictionary: &[u8], level: i32) -> Result<Box<dyn ZstdDictCompressPort>, PortIoError> {
    let dictionary = RecordedDictionary(Arc::new(Mutex::new(ZstdCodecFactory.new_dict_compress(dictionary, level)?)));
    self.dictionaries.lock().unwrap().push(dictionary.clone());
    Ok(Box::new(dictionary))
  }

  fn new_decompress_context(&self) -> Box<dyn ZstdDecompressContextPort> {
    ZstdCodecFactory.new_decompress_context()
  }
}

fn assert_closed(result: Result<(), PortIoError>) {
  assert_eq!(result.expect_err("the context must be closed").kind(), IoErrorKind::IllegalState);
}

macro_rules! zstd_extra_cases {
  () => {
    #[test]
    fn decode_concatenated_compressions() {
      let input = coder_join(&[encode("Hello, "), encode("dear "), encode("User!")]);
      assert_eq!(our_decode(&input).unwrap().decode_string(), "Hello, dear User!");
    }

    #[test]
    fn throw_an_error_on_truncated_input() {
      let truncated = stream_encode(&coder_bytes(CoderSpecTexts::SMALL)).drop_right(5);
      assert_eq!(super::assert_zstd_error(our_decode(&truncated)), "Truncated zstd stream");
    }

    #[test]
    fn throw_an_error_if_compressed_data_is_just_missing_the_end_of_the_frame() {
      let flushed = Codec::new_compressor().compress_and_flush(&coder_bytes(CoderSpecTexts::SMALL)).unwrap();
      assert_eq!(super::assert_zstd_error(our_decode(&flushed)), "Truncated zstd stream");
    }

    #[test]
    fn decompress_input_whose_size_is_an_exact_multiple_of_max_bytes_per_chunk() {
      let input = super::bytes_of(&[1_u8; 4096]);
      let compressed = our_encode(&input);
      for chunk_size in [4096, 2048, 1024, 4095, 4097] {
        let single = super::run_flow(vec![compressed.clone()], Codec::decoder_flow(chunk_size));
        assert_eq!(single.unwrap(), input, "maxBytesPerChunk = {chunk_size}");
        let twice = super::run_flow(vec![compressed.clone(), compressed.clone()], Codec::decoder_flow(chunk_size));
        assert_eq!(twice.unwrap(), input.concat(&input), "maxBytesPerChunk = {chunk_size}");
      }
    }

    #[test]
    fn compress_and_decompress_multi_fragment_byte_strings() {
      fn fragmented(bytes: &ByteString) -> ByteString {
        let mut padded = vec![0_u8];
        padded.extend(bytes.to_vec());
        super::bytes_of(&padded).drop(1).grouped(100).fold(ByteString::empty(), |all, part| all.concat(&part))
      }
      let input = fragmented(&coder_bytes(CoderSpecTexts::LARGE));
      let compressed = our_encode(&input);
      assert_eq!(stream_decode(&compressed), CoderSpecTexts::LARGE);
      assert_eq!(our_decode(&fragmented(&compressed)).unwrap(), input);
    }

    #[test]
    fn define_the_same_constants_as_zstd_jni() {
      assert_eq!(Compression::ZSTD_MIN_COMPRESSION_LEVEL, zstd_safe::min_c_level());
      assert_eq!(Compression::ZSTD_MAX_COMPRESSION_LEVEL, zstd_safe::max_c_level());
      assert_eq!(Compression::ZSTD_DEFAULT_COMPRESSION_LEVEL, zstd_safe::CLEVEL_DEFAULT);
      assert_eq!(Compression::ZSTD_DECOMPRESS_MAX_BLOCK_SIZE as u32, zstd_safe::BLOCKSIZE_MAX);
      assert_eq!(Compression::ZSTD_MIN_WINDOW_LOG as u32, zstd_safe::WINDOWLOG_MIN);
      assert_eq!(Compression::ZSTD_MAX_WINDOW_LOG as u32, zstd_safe::WINDOWLOG_MAX_64);
    }

    #[test]
    fn limit_the_compression_window_with_window_log() {
      let input = super::bytes_of(&vec![1_u8; 1 << 16]);
      let compress = |settings: &ZstdCompressionSettings| {
        super::run_flow(vec![input.clone()], Compression::zstd_with_settings(settings)).unwrap()
      };
      let highest = ZstdCompressionSettings::new().with_level(Compression::ZSTD_MAX_COMPRESSION_LEVEL);

      let unlimited = compress(&highest);
      assert!(super::decode_with_long_max(&unlimited, 23).is_err());

      let limited = compress(&highest.with_window_log(23));
      assert_eq!(super::decode_with_long_max(&limited, 23).unwrap(), input.to_vec());
      assert_eq!(our_decode(&limited).unwrap(), input);
      assert!(super::decode_with_long_max(&limited, 22).is_err());

      let with_dictionary = compress(
        &highest
          .with_window_log(23)
          .with_auto_flush(false)
          .with_dictionary(ZstdDictionary::new(coder_bytes(CoderSpecTexts::SMALL))),
      );
      let decompressed =
        super::decompress_with_dictionary(&with_dictionary, CoderSpecTexts::SMALL.as_bytes(), input.len());
      assert_eq!(decompressed, input.to_vec());
    }

    #[test]
    fn limit_the_decompression_window_with_window_log_max() {
      let input = super::bytes_of(&vec![1_u8; 1 << 16]);
      let settings = ZstdCompressionSettings::new().with_window_log(24);
      let compressed = super::run_flow(vec![input.clone()], Compression::zstd_with_settings(&settings)).unwrap();
      let decompress = |window_log_max: i32| {
        let settings = ZstdDecompressionSettings::new().with_window_log_max(window_log_max);
        super::run_flow(vec![compressed.clone()], Compression::zstd_decompress_with_settings(&settings))
      };

      super::assert_zstd_error(decompress(23));
      assert_eq!(decompress(24).unwrap(), input);
      assert_eq!(our_decode(&compressed).unwrap(), input);
    }

    #[test]
    fn validate_the_compression_settings() {
      let settings = ZstdCompressionSettings::new();
      assert_eq!(settings.level(), Compression::ZSTD_DEFAULT_COMPRESSION_LEVEL);
      assert!(settings.auto_flush());
      assert_eq!(settings.window_log(), 0);
      assert_eq!(settings.dictionary(), None);
      assert_eq!(ZstdCompressionSettings::default(), settings);

      for window_log in [-1, Compression::ZSTD_MIN_WINDOW_LOG - 1, Compression::ZSTD_MAX_WINDOW_LOG + 1] {
        super::assert_construction_panic("requirement failed: windowLog", || settings.with_window_log(window_log));
      }
      for level in [Compression::ZSTD_MIN_COMPRESSION_LEVEL - 1, Compression::ZSTD_MAX_COMPRESSION_LEVEL + 1] {
        super::assert_construction_panic("requirement failed: level", || settings.with_level(level));
      }

      let updated = settings
        .with_level(19)
        .with_auto_flush(false)
        .with_window_log(23)
        .with_dictionary(ZstdDictionary::from_bytes(CoderSpecTexts::SMALL.as_bytes()));
      assert_eq!((updated.level(), updated.auto_flush(), updated.window_log()), (19, false, 23));
      assert_eq!(updated.dictionary().map(ZstdDictionary::dictionary), Some(&coder_bytes(CoderSpecTexts::SMALL)));
      assert_eq!(updated.without_dictionary().dictionary(), None);
      assert_eq!(settings.level(), Compression::ZSTD_DEFAULT_COMPRESSION_LEVEL);
    }

    #[test]
    fn validate_the_decompression_settings() {
      let settings = ZstdDecompressionSettings::new();
      assert_eq!(settings.max_bytes_per_chunk(), Compression::ZSTD_DECOMPRESS_MAX_BLOCK_SIZE);
      assert_eq!(settings.dictionary(), None);
      assert_eq!(ZstdDecompressionSettings::default(), settings);
      super::assert_construction_panic("requirement failed: maxBytesPerChunk", || settings.with_max_bytes_per_chunk(0));
      assert_eq!(settings.with_max_bytes_per_chunk(1024).max_bytes_per_chunk(), 1024);
      let with_dictionary = settings.with_dictionary(ZstdDictionary::new(coder_bytes(CoderSpecTexts::SMALL)));
      assert_eq!(with_dictionary.without_dictionary().dictionary(), None);
      assert_eq!(settings.window_log_max(), 0);
      assert_eq!(settings.with_window_log_max(23).window_log_max(), 23);
      assert_eq!(settings.with_window_log_max(23).with_window_log_max(0).window_log_max(), 0);
      for window_log_max in [-1, Compression::ZSTD_MIN_WINDOW_LOG - 1, Compression::ZSTD_MAX_WINDOW_LOG + 1] {
        super::assert_construction_panic("requirement failed: windowLogMax", || {
          settings.with_window_log_max(window_log_max)
        });
      }
    }

    #[test]
    fn encode_string_dictionaries_as_utf8() {
      let text = "dictionary é中";
      assert_eq!(ZstdDictionary::from_text(text).dictionary(), &super::bytes_of(text.as_bytes()));
    }

    #[test]
    fn give_the_java_dictionary_value_semantics() {
      let mut dict_bytes = CoderSpecTexts::SMALL.as_bytes().to_vec();
      let level = Some(Compression::ZSTD_DEFAULT_COMPRESSION_LEVEL);
      let dictionary = ZstdDictionary::from_parts(super::bytes_of(&dict_bytes), level, None, None);
      assert_eq!(dictionary, ZstdDictionary::from_parts(super::bytes_of(&dict_bytes.clone()), level, None, None));
      assert_ne!(dictionary, ZstdDictionary::from_bytes(&dict_bytes));
      dict_bytes.fill(0);
      assert_eq!(dictionary.dictionary(), &coder_bytes(CoderSpecTexts::SMALL));
      let mut handed_over = dictionary.dictionary().to_vec();
      handed_over.fill(0);
      assert_eq!(dictionary.dictionary(), &coder_bytes(CoderSpecTexts::SMALL));
    }

    #[test]
    fn give_the_scala_dictionary_value_semantics() {
      use std::hash::{BuildHasher, BuildHasherDefault, DefaultHasher};
      let hash = |dictionary: &ZstdDictionary| BuildHasherDefault::<DefaultHasher>::default().hash_one(dictionary);
      let mut dict_bytes = CoderSpecTexts::SMALL.as_bytes().to_vec();
      let level = Compression::ZSTD_DEFAULT_COMPRESSION_LEVEL;
      let dictionary = ZstdDictionary::with_level(super::bytes_of(&dict_bytes), level);
      assert_eq!(dictionary, ZstdDictionary::with_level(super::bytes_of(&dict_bytes.clone()), level));
      assert_eq!(hash(&dictionary), hash(&ZstdDictionary::with_level(coder_bytes(CoderSpecTexts::SMALL), level)));
      assert_ne!(dictionary, ZstdDictionary::from_bytes(&dict_bytes));
      dict_bytes.fill(0);
      assert_eq!(dictionary.dictionary(), &coder_bytes(CoderSpecTexts::SMALL));
      let mut handed_over = dictionary.dictionary().to_vec();
      handed_over.fill(0);
      assert_eq!(dictionary.dictionary(), &coder_bytes(CoderSpecTexts::SMALL));
    }

    #[test]
    fn decompress_with_a_dictionary() {
      let dict_bytes = super::random_bytes(4096);
      let input = super::bytes_of(&dict_bytes);
      let level = Compression::ZSTD_DEFAULT_COMPRESSION_LEVEL;
      let flow = Compression::zstd_with_level(level, Some(ZstdDictionary::from_bytes(&dict_bytes)));
      let compressed = super::run_flow(vec![input.clone()], flow).unwrap();
      assert!(compressed.len() < input.len() / 10);
      for dictionary in [
        ZstdDictionary::from_bytes(&dict_bytes),
        ZstdDictionary::with_level(super::bytes_of(&dict_bytes), Compression::ZSTD_MAX_COMPRESSION_LEVEL),
      ] {
        let settings = ZstdDecompressionSettings::new().with_dictionary(dictionary);
        let decoded = super::run_flow(vec![compressed.clone()], Compression::zstd_decompress_with_settings(&settings));
        assert_eq!(decoded.unwrap(), input);
      }
      super::assert_zstd_error(our_decode(&compressed));
    }

    #[test]
    fn decompress_with_a_dictionary_slice() {
      let content = super::random_bytes(4096);
      let mut dict_bytes = b"padding".to_vec();
      dict_bytes.extend(&content);
      let level = Compression::ZSTD_DEFAULT_COMPRESSION_LEVEL;
      let dictionary = ZstdDictionary::slice(super::bytes_of(&dict_bytes), level, 7, content.len() as i32);
      let input = super::bytes_of(&content);
      let mut compressor = ZstdCompressor::new(&ZstdCodecFactory, level, Some(&dictionary), 0).unwrap();
      let compressed = compressor.compress_and_finish(&input).unwrap();
      assert!(compressed.len() < input.len() / 10);
      let settings = ZstdDecompressionSettings::new().with_dictionary(dictionary);
      let decoded = super::run_flow(vec![compressed], Compression::zstd_decompress_with_settings(&settings));
      assert_eq!(decoded.unwrap(), input);
    }

    #[test]
    fn reject_a_frame_that_references_bytes_outside_the_dictionary_slice() {
      let dictionary = super::random_bytes(4103);
      let prefix = &dictionary[..4096];
      let level = Compression::ZSTD_DEFAULT_COMPRESSION_LEVEL;
      let encoded = super::BulkCompressor::with_dictionary(level, &dictionary).unwrap().compress(prefix).unwrap();
      assert!(encoded.len() < prefix.len() / 10);
      let compressed = super::bytes_of(&encoded);
      let full = ZstdDecompressionSettings::new().with_dictionary(ZstdDictionary::from_bytes(&dictionary));
      let decoded = super::run_flow(vec![compressed.clone()], Compression::zstd_decompress_with_settings(&full));
      assert_eq!(decoded.unwrap().to_vec(), prefix);

      let slice = ZstdDictionary::slice(super::bytes_of(&dictionary), level, 4096, 7);
      let limited = full.with_dictionary(slice);
      super::assert_zstd_error(super::run_flow(vec![compressed], Compression::zstd_decompress_with_settings(&limited)));
    }

    #[test]
    fn reject_a_decompression_dictionary_slice_outside_the_dictionary() {
      let small = coder_bytes(CoderSpecTexts::SMALL);
      let level = Compression::ZSTD_DEFAULT_COMPRESSION_LEVEL;
      for (offset, length) in [(-1, 4), (0, -1), (1, small.len() as i32)] {
        let dictionary = ZstdDictionary::slice(small.clone(), level, offset, length);
        let settings = ZstdDecompressionSettings::new().with_dictionary(dictionary);
        super::assert_construction_panic("must be within the dictionary", || {
          Compression::zstd_decompress_with_settings(&settings)
        });
      }
    }

    #[test]
    fn decompress_with_a_copy_of_the_dictionary() {
      let mut dict_bytes = super::random_bytes(4096);
      let input = super::bytes_of(&dict_bytes);
      let dictionary = ZstdDictionary::from_bytes(&dict_bytes);
      let mut compressor =
        ZstdCompressor::new(&ZstdCodecFactory, Compression::ZSTD_DEFAULT_COMPRESSION_LEVEL, Some(&dictionary), 0)
          .unwrap();
      let compressed = compressor.compress_and_finish(&input).unwrap();
      let settings = ZstdDecompressionSettings::new().with_dictionary(ZstdDictionary::from_bytes(&dict_bytes));
      let decompress = Compression::zstd_decompress_with_settings(&settings);
      // Changing the array after the operator is created does not affect it.
      dict_bytes.fill(0);
      // Every materialization loads the dictionary into its own context.
      for _ in 1..=2 {
        let decoded = super::run_flow(vec![compressed.clone()], decompress.clone());
        assert_eq!(decoded.unwrap(), input);
      }
    }

    #[test]
    fn reject_a_decompression_dictionary_with_only_one_of_offset_and_length() {
      let dictionary = ZstdDictionary::from_parts(coder_bytes(CoderSpecTexts::SMALL), None, Some(1), None);
      let settings = ZstdDecompressionSettings::new().with_dictionary(dictionary);
      super::assert_construction_panic("offset and length must be set together", || {
        Compression::zstd_decompress_with_settings(&settings)
      });
    }

    #[test]
    fn close_the_compression_context_when_the_compressor_setup_fails() {
      let factory = super::RecordingFactory::default();
      let level = Compression::ZSTD_DEFAULT_COMPRESSION_LEVEL;
      let small = coder_bytes(CoderSpecTexts::SMALL);
      let mut valid =
        ZstdCompressor::new(&factory, level, Some(&ZstdDictionary::with_level(small.clone(), level)), 0).unwrap();
      factory.contexts.lock().unwrap()[0].set_level(level).expect("still open");
      valid.close();
      super::assert_closed(factory.contexts.lock().unwrap()[0].set_level(level));

      factory.contexts.lock().unwrap().clear();
      let outside = ZstdDictionary::slice(small.clone(), level, -1, small.len() as i32);
      assert!(ZstdCompressor::new(&factory, level, Some(&outside), 0).is_err());
      let contexts = factory.contexts.lock().unwrap();
      assert_eq!(contexts.len(), 1);
      super::assert_closed(contexts[0].set_level(level));
    }

    #[test]
    fn close_the_compression_dictionary_with_the_compressor() {
      let dict_bytes = super::padded_dictionary();
      let level = Compression::ZSTD_DEFAULT_COMPRESSION_LEVEL;
      let factory = super::RecordingFactory::default();
      let load_into = |digested: &super::RecordedDictionary| {
        let mut context = ZstdCodecFactory.new_compress_context();
        let loaded = context.load_dict_compress(digested.0.lock().unwrap().as_ref());
        context.close();
        loaded
      };
      for dictionary in [
        ZstdDictionary::with_level(super::bytes_of(&dict_bytes), level),
        ZstdDictionary::slice(super::bytes_of(&dict_bytes), level, 7, dict_bytes.len() as i32 - 7),
      ] {
        let mut compressor = ZstdCompressor::new(&factory, level, Some(&dictionary), 0).unwrap();
        let digested = factory.dictionaries.lock().unwrap().pop().expect("a digested dictionary");
        compressor.compress_and_finish(&coder_bytes(CoderSpecTexts::SMALL)).unwrap();
        load_into(&digested).expect("still open");
        compressor.close();
        super::assert_closed(load_into(&digested));
      }
      let undigested = ZstdDictionary::from_bytes(&dict_bytes);
      let _compressor = ZstdCompressor::new(&factory, level, Some(&undigested), 0).unwrap();
      assert!(factory.dictionaries.lock().unwrap().is_empty());
    }

    #[test]
    fn compress_with_a_dictionary_slice() {
      let dict_bytes = super::padded_dictionary();
      let level = Compression::ZSTD_DEFAULT_COMPRESSION_LEVEL;
      let dictionary = ZstdDictionary::slice(super::bytes_of(&dict_bytes), level, 7, dict_bytes.len() as i32 - 7);
      let mut compressor = ZstdCompressor::new(&ZstdCodecFactory, level, Some(&dictionary), 0).unwrap();
      let compressed = compressor.compress_and_finish(&coder_bytes(CoderSpecTexts::SMALL)).unwrap();
      let decompressed = super::decompress_with_dictionary(&compressed, &dict_bytes[7..], CoderSpecTexts::SMALL.len());
      assert_eq!(decompressed, CoderSpecTexts::SMALL.as_bytes());
    }

    #[test]
    fn compress_with_a_dictionary_slice_without_a_level() {
      let dict_bytes = super::padded_dictionary();
      let length = dict_bytes.len() as i32 - 7;
      let dictionary = ZstdDictionary::from_parts(super::bytes_of(&dict_bytes), None, Some(7), Some(length));
      let level = Compression::ZSTD_DEFAULT_COMPRESSION_LEVEL;
      let mut compressor = ZstdCompressor::new(&ZstdCodecFactory, level, Some(&dictionary), 0).unwrap();
      let compressed = compressor.compress_and_finish(&coder_bytes(CoderSpecTexts::SMALL)).unwrap();
      let decompressed = super::decompress_with_dictionary(&compressed, &dict_bytes[7..], CoderSpecTexts::SMALL.len());
      assert_eq!(decompressed, CoderSpecTexts::SMALL.as_bytes());
    }

    #[test]
    fn reject_a_compression_dictionary_slice_outside_the_dictionary() {
      let small = coder_bytes(CoderSpecTexts::SMALL);
      let default_level = Compression::ZSTD_DEFAULT_COMPRESSION_LEVEL;
      for level in [None, Some(default_level)] {
        for (offset, length) in [(-1, 4), (0, -1), (1, small.len() as i32)] {
          let dictionary = ZstdDictionary::from_parts(small.clone(), level, Some(offset), Some(length));
          let created = ZstdCompressor::new(&ZstdCodecFactory, default_level, Some(&dictionary), 0);
          let message = super::assert_illegal_argument(created);
          assert!(
            message.contains("must be within the dictionary"),
            "level {level:?}, offset {offset}, length {length}"
          );
        }
      }
    }

    #[test]
    fn reject_a_compression_dictionary_with_only_one_of_offset_and_length() {
      let dictionary = ZstdDictionary::from_parts(coder_bytes(CoderSpecTexts::SMALL), None, Some(1), None);
      let level = Compression::ZSTD_DEFAULT_COMPRESSION_LEVEL;
      super::assert_illegal_argument(ZstdCompressor::new(&ZstdCodecFactory, level, Some(&dictionary), 0));
    }
  };
}

mod zstd_default_spec {
  use super::*;

  type Codec = ZstdCodec<true>;

  coder_spec_cases!(Codec);
  zstd_extra_cases!();
}

mod zstd_auto_flush_spec {
  use super::*;

  type Codec = ZstdCodec<false>;

  coder_spec_cases!(Codec);
  zstd_extra_cases!();
}
