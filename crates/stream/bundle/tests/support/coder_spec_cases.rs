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

//! The cases of the abstract `CoderSpec` (`CoderSpec.scala:37-216`), generated for one codec.

/// Generates the 17 runnable cases of `CoderSpec` as `#[test]` functions in the calling module, plus
/// `emits_decoded_prefix_then_fails_on_corrupt_subsequent_block`, which asserts Pekko v2.0.0's behaviour
/// for the case upstream leaves `pending`.
///
/// `$codec` is a type whose associated functions are the abstract members of `CoderSpec`: `new_compressor()`, `encoder_flow()`, `decoder_flow(max_bytes_per_chunk)`,
/// `default_decoder_flow()`, `stream_encode(&[u8])`, `stream_decode(&[u8])`,
/// `is_corrupt_input(&StreamError)` and `auto_flush()`. It also provides
/// `DECODED_BEFORE_CORRUPT_SUBSEQUENT_BLOCK`, `CORRUPT_SUBSEQUENT_BLOCK_MESSAGE` and
/// `corrupt_subsequent_block_failure(&StreamError)`, the message of the expected failure kind.
/// The calling test crate depends on `fraktor-actor-kernel`, `fraktor-stream-kernel` and
/// `fraktor-stream-testkit`.
macro_rules! coder_spec_cases {
  ($codec:ty) => {
    fn coder_bytes(text: &str) -> ::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString {
      ::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString::from_string(text)
    }

    fn coder_join(
      parts: &[::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString],
    ) -> ::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString {
      parts
        .iter()
        .fold(::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString::empty(), |all, part| all.concat(part))
    }

    fn our_encode(
      input: &::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString,
    ) -> ::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString {
      <$codec>::new_compressor().compress_and_finish(input).expect("compress")
    }

    fn encode(text: &str) -> ::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString {
      our_encode(&coder_bytes(text))
    }

    fn decode_chunks(
      chunks: ::std::vec::Vec<::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString>,
    ) -> ::core::result::Result<
      ::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString,
      ::fraktor_stream_kernel::kernel::error::StreamError,
    > {
      ::fraktor_stream_testkit::testkit::LinearStreamProbe::<
        ::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString,
        ::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString,
      >::from_elements(chunks, vec![<$codec>::default_decoder_flow()])
      .run_to_seq()
      .map(|parts| coder_join(&parts))
    }

    fn our_decode(
      input: &::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString,
    ) -> ::core::result::Result<
      ::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString,
      ::fraktor_stream_kernel::kernel::error::StreamError,
    > {
      decode_chunks(vec![input.clone()])
    }

    fn stream_encode(
      input: &::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString,
    ) -> ::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString {
      let encoded = <$codec>::stream_encode(&input.to_vec());
      ::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString::from_array(&encoded, 0, encoded.len())
    }

    fn stream_decode(input: &::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString) -> String {
      String::from_utf8(<$codec>::stream_decode(&input.to_vec())).expect("UTF-8")
    }

    fn corrupt_content() -> ::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString {
      let mut content = encode(::fraktor_stream_testkit::testkit::CoderSpecTexts::LARGE).to_vec();
      content[14] = 36;
      ::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString::from_array(&content, 0, content.len())
    }

    #[test]
    fn produce_valid_data_on_immediate_finish() {
      let finished = <$codec>::new_compressor().finish().expect("finish");
      assert_eq!(stream_decode(&finished), ::fraktor_stream_testkit::testkit::CoderSpecTexts::EMPTY);
    }

    #[test]
    fn properly_encode_an_empty_string() {
      let text = ::fraktor_stream_testkit::testkit::CoderSpecTexts::EMPTY;
      assert_eq!(stream_decode(&our_encode(&coder_bytes(text))), text);
    }

    #[test]
    fn properly_decode_an_empty_string() {
      let text = ::fraktor_stream_testkit::testkit::CoderSpecTexts::EMPTY;
      assert_eq!(our_decode(&stream_encode(&coder_bytes(text))).unwrap().decode_string(), text);
    }

    #[test]
    fn properly_round_trip_encode_decode_an_empty_string() {
      let text = ::fraktor_stream_testkit::testkit::CoderSpecTexts::EMPTY;
      assert_eq!(our_decode(&our_encode(&coder_bytes(text))).unwrap().decode_string(), text);
    }

    #[test]
    fn properly_encode_a_small_string() {
      let text = ::fraktor_stream_testkit::testkit::CoderSpecTexts::SMALL;
      assert_eq!(stream_decode(&our_encode(&coder_bytes(text))), text);
    }

    #[test]
    fn properly_decode_a_small_string() {
      let text = ::fraktor_stream_testkit::testkit::CoderSpecTexts::SMALL;
      assert_eq!(our_decode(&stream_encode(&coder_bytes(text))).unwrap().decode_string(), text);
    }

    #[test]
    fn properly_round_trip_encode_decode_a_small_string() {
      let text = ::fraktor_stream_testkit::testkit::CoderSpecTexts::SMALL;
      assert_eq!(our_decode(&our_encode(&coder_bytes(text))).unwrap().decode_string(), text);
    }

    #[test]
    fn properly_encode_a_large_string() {
      let text = ::fraktor_stream_testkit::testkit::CoderSpecTexts::LARGE;
      assert_eq!(stream_decode(&our_encode(&coder_bytes(text))), text);
    }

    #[test]
    fn properly_decode_a_large_string() {
      let text = ::fraktor_stream_testkit::testkit::CoderSpecTexts::LARGE;
      assert_eq!(our_decode(&stream_encode(&coder_bytes(text))).unwrap().decode_string(), text);
    }

    #[test]
    fn properly_round_trip_encode_decode_a_large_string() {
      let text = ::fraktor_stream_testkit::testkit::CoderSpecTexts::LARGE;
      assert_eq!(our_decode(&our_encode(&coder_bytes(text))).unwrap().decode_string(), text);
    }

    #[test]
    fn throw_an_error_on_corrupt_input() {
      let error = our_decode(&corrupt_content()).expect_err("corrupt input must fail");
      assert!(<$codec>::is_corrupt_input(&error), "unexpected failure: {error}");
    }

    // Upstream `CoderSpec.scala:93-96` is `pending`; this asserts what Pekko v2.0.0 does instead (GAP-SCO-003).
    #[test]
    fn emits_decoded_prefix_then_fails_on_corrupt_subsequent_block() {
      let input = coder_join(&[encode("Hello,"), encode(" dear "), corrupt_content()]);
      let mut probe = ::fraktor_stream_testkit::testkit::LinearStreamProbe::<
        ::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString,
        ::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString,
      >::from_elements(vec![input], vec![<$codec>::default_decoder_flow()]);
      probe.request(u64::MAX / 2);
      for text in <$codec>::DECODED_BEFORE_CORRUPT_SUBSEQUENT_BLOCK {
        probe.expect_next(coder_bytes(text));
      }
      let error = probe.expect_error();
      assert_eq!(
        <$codec>::corrupt_subsequent_block_failure(&error).as_deref(),
        Some(<$codec>::CORRUPT_SUBSEQUENT_BLOCK_MESSAGE),
        "unexpected failure: {error:?}"
      );
    }

    #[test]
    fn decompress_in_very_small_chunks() {
      let compressed = encode("Hello");
      assert_eq!(decode_chunks(vec![compressed.take(10), compressed.drop(10)]).unwrap().decode_string(), "Hello");
    }

    #[test]
    fn support_chunked_round_trip_encoding_decoding() {
      let mut compressor = <$codec>::new_compressor();
      let mut compressed: ::std::vec::Vec<_> = coder_bytes(::fraktor_stream_testkit::testkit::CoderSpecTexts::LARGE)
        .grouped(::core::num::NonZeroUsize::new(512).expect("a positive size"))
        .map(|chunk| compressor.compress_and_flush(&chunk).expect("compress"))
        .collect();
      compressed.push(compressor.finish().expect("finish"));
      assert_eq!(
        decode_chunks(compressed).unwrap().decode_string(),
        ::fraktor_stream_testkit::testkit::CoderSpecTexts::LARGE
      );
    }

    #[test]
    fn works_for_any_split_in_prefix_plus_suffix() {
      let compressed = stream_encode(&coder_bytes(::fraktor_stream_testkit::testkit::CoderSpecTexts::SMALL));
      for prefix_size in 0..=compressed.len() {
        let decoded = decode_chunks(vec![compressed.take(prefix_size), compressed.drop(prefix_size)]);
        assert_eq!(
          decoded.unwrap().decode_string(),
          ::fraktor_stream_testkit::testkit::CoderSpecTexts::SMALL,
          "prefix {prefix_size}"
        );
      }
    }

    #[test]
    fn works_for_chunked_compressed_data_of_sizes_just_above_1024() {
      let input = coder_bytes(::fraktor_stream_testkit::testkit::CoderSpecTexts::JSON_DOCUMENT);
      let compressed = <$codec>::new_compressor().compress_and_finish(&input).expect("compress");
      assert_eq!(our_decode(&compressed).unwrap(), input);
    }

    #[test]
    fn should_not_produce_huge_byte_strings_for_some_input() {
      let ones = [1_u8; 10];
      let compressed = stream_encode(&::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString::from_array(
        &ones,
        0,
        ones.len(),
      ));
      let limit = 4;
      let chunks = ::fraktor_stream_testkit::testkit::LinearStreamProbe::<
        ::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString,
        ::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString,
      >::from_elements(vec![compressed], vec![<$codec>::decoder_flow(limit)])
      .run_to_seq()
      .unwrap();
      assert!(chunks.len() <= 4200, "limit(4200) exceeded: {}", chunks.len());
      assert!(chunks.iter().all(|chunk| (1..=limit as usize).contains(&chunk.len())));
      assert_eq!(chunks.iter().flat_map(|chunk| chunk.iterator()).collect::<::std::vec::Vec<_>>(), ones);
    }

    #[test]
    fn be_able_to_decode_chunk_by_chunk_depending_on_input_chunks() {
      if !<$codec>::auto_flush() {
        return;
      }
      let mut seed = 0x2545_f491_u32;
      let sizes: ::std::vec::Vec<usize> = (0..1000)
        .map(|_| {
          seed ^= seed << 13;
          seed ^= seed >> 17;
          seed ^= seed << 5;
          100 + (seed % 900) as usize
        })
        .collect();
      let elements = sizes
        .iter()
        .map(|size| {
          ::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString::from_array(&vec![1_u8; *size], 0, *size)
        })
        .collect();
      let round_trip = ::fraktor_stream_testkit::testkit::LinearStreamProbe::<
        ::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString,
        ::fraktor_actor_kernel::kernel::bytes::byte_string::ByteString,
      >::from_elements(elements, vec![<$codec>::encoder_flow(), <$codec>::default_decoder_flow()])
      .run_to_seq()
      .unwrap();
      assert_eq!(round_trip.iter().map(|chunk| chunk.len()).collect::<::std::vec::Vec<_>>(), sizes);
    }
  };
}
