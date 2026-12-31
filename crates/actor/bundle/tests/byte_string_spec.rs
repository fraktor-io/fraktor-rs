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

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-tests/src/test/scala/org/apache/pekko/util/ByteStringSpec.scala
// Original test names are kept as comments next to the ported cases, with the
// line of the original.
//
// Design: docs/design/issue-190-bytestring.md. The group 1 cases and properties
// are followed by the fixed cases listed in docs/design/issue-190-bytestring-cases.md.
//
// The original's ScalaCheck `check` runs each property on 1000 inputs
// (`minSuccessful = 1000`, L40-L41). The port runs each one on 1000 inputs from
// a fixed-seed SplitMix64; a failure names the property, the seed, and the
// iteration, so it repeats. The generators copy `genSimpleByteString` (L43-L49),
// `arbitraryByteString` (L51-L58), `arbitraryByteStringSlice` (L62-L71) and
// `arbitraryByteStringGrouped` (L73-L80). ScalaCheck's size grows from 0 to 100
// over a run; the port's size is the iteration modulo 101. Half the values come
// from the copy of `arbitraryByteString`; the other half come in one of five
// shapes picked at random (empty, a whole array, part of an array, two
// fragments, three or more fragments), so that every shape is drawn often.
//
// Each generated value comes with a model: its bytes, and the part of each
// shared array it holds. `ByteString(bytes)` of the original is built as
// `ByteString::from_shared` of a fresh array, so the test knows where every
// array starts in memory. The model is computed from the generator's inputs,
// never from the byte string under test.
//
// The original API and its Rust counterpart:
//
// - `a ++ b` is `a.concat(&b)`; `size` and `length` are `len()`.
// - `ByteString1C(array)` is `ByteString::from_shared(array)` and
//   `ByteString1(array, offset, length)` is
//   `ByteString::from_shared_range(array, offset, length)`, the two forms of
//   `fromArrayUnsafe`. `ByteString1(array)` is the range over the whole array.
//   `ByteStrings(Vector(x, y))` is `x.concat(&y)`.
//   `ByteString1.fromString(s)` is `from_shared_range` over the UTF-8 bytes of
//   `s`; `ByteString(s)` and `ByteString(s, UTF_8)` are `from_string(s)`.
// - `expectByteString2` and `expectByteStrings` (L108-L119) test the class at
//   run time. The port has one type, so it counts the fragments
//   (`as_byte_slices`): two for `ByteString2`, three or more for `ByteStrings`.
// - `eq` and `theSameInstanceAs` on a non-empty value are checked by pointer:
//   the values must expose the same slices of the same arrays
//   (`as_non_empty_byte_slices`, the start pointer and the length of each).
//   For an empty value both sides expose no slice.
// - An `Int` argument of the original can be negative or larger than the
//   length. `usize` has no negative values; the original treats a negative
//   count or index like zero, so the port draws `0`, an index inside, the
//   length, the length plus one, `usize::MAX`, and a random `usize`.
// - `indexWhere`, `indexOf` return `-1` for no match; the port returns `None`.
// - `asByteBuffers` is `as_byte_slices` and `asByteBuffersUnsafe` is
//   `as_non_empty_byte_slices`, slices of the shared arrays instead of
//   `ByteBuffer`s. `getByteBuffers` is the Java alias of `asByteBuffers`
//   (`asByteBuffers.asJava`), so it is the same method.
// - `decodeString(UTF_8)` is `decode_string()`, `encodeBase64` is
//   `encode_base64()`, and `decodeBase64` is `decode_base64()`, which returns
//   `None` where the original Base64 decoder throws. `java.util.Base64.getEncoder`
//   is a reference encoder written in this file.
// - `toArray` is `to_vec()`, `apply(i)` is `get(i)`, `head` and `last` return
//   an `Option`. `foreach` and `foldLeft` are the `for_each` and `fold` of
//   `iterator()`; the sums add the bytes as signed `Byte`s into an `i32`, as the
//   original's `Int` accumulator does.
// - `toString` is `Display`.

use std::{
  panic::{self, AssertUnwindSafe},
  sync::Arc,
};

use fraktor_actor_kernel::kernel::bytes::byte_string::{ByteString, IndexOutOfBoundsError, SerializationProxyError};

// ---------------------------------------------------------------------------
// Inputs

use std::any::Any;
use std::num::NonZeroUsize;
const MIN_SUCCESSFUL: usize = 1000;
const MAX_SIZE: usize = 100;

struct SplitMix64 {
  state: u64,
}

impl SplitMix64 {
  fn new(seed: u64) -> Self {
    Self { state: seed }
  }

  fn next_u64(&mut self) -> u64 {
    self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = self.state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
  }
}

// The part of a shared array that one fragment of a byte string holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Piece {
  base: usize,
  array_len: usize,
  start: usize,
  len: usize,
}

impl Piece {
  fn address(&self) -> usize {
    self.base + self.start
  }
}

// What a byte string must hold: its bytes and the parts of the arrays it
// shares, in order, with no empty part.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Model {
  bytes: Vec<u8>,
  pieces: Vec<Piece>,
}

impl Model {
  fn empty() -> Self {
    Self { bytes: Vec::new(), pieces: Vec::new() }
  }

  fn whole(array: &Arc<[u8]>) -> Self {
    let pieces = if array.is_empty() {
      Vec::new()
    } else {
      vec![Piece { base: base_of(array), array_len: array.len(), start: 0, len: array.len() }]
    };
    Self { bytes: array.to_vec(), pieces }
  }

  fn len(&self) -> usize {
    self.bytes.len()
  }

  fn slice(&self, from: usize, until: usize) -> Self {
    let until = until.min(self.len());
    if from >= until {
      return Self::empty();
    }
    let mut pieces = Vec::new();
    let mut offset = 0;
    for piece in &self.pieces {
      let (low, high) = (offset, offset + piece.len);
      let (start, end) = (from.max(low), until.min(high));
      if start < end {
        pieces.push(Piece { start: piece.start + (start - low), len: end - start, ..*piece });
      }
      offset = high;
    }
    Self { bytes: self.bytes[from..until].to_vec(), pieces }
  }

  fn take(&self, n: usize) -> Self {
    self.slice(0, n)
  }

  fn drop(&self, n: usize) -> Self {
    self.slice(n, self.len())
  }

  fn take_right(&self, n: usize) -> Self {
    self.drop(self.len().saturating_sub(n))
  }

  fn drop_right(&self, n: usize) -> Self {
    self.take(self.len().saturating_sub(n))
  }

  // Pekko joins two single fragments that are adjacent ranges of one array
  // (`ByteString1 ++ ByteString1`, ByteString.scala L667-L669); every other
  // concatenation keeps the fragments of both sides.
  fn concat(&self, other: &Self) -> Self {
    let bytes = [self.bytes.as_slice(), other.bytes.as_slice()].concat();
    let pieces = match (self.pieces.as_slice(), other.pieces.as_slice()) {
      | ([], right) => right.to_vec(),
      | (left, []) => left.to_vec(),
      | ([left], [right]) if left.base == right.base && left.start + left.len == right.start => {
        vec![Piece { len: left.len + right.len, ..*left }]
      },
      | (left, right) => [left, right].concat(),
    };
    Self { bytes, pieces }
  }

  fn is_compact(&self) -> bool {
    match self.pieces.as_slice() {
      | [] => true,
      | [piece] => piece.start == 0 && piece.len == piece.array_len,
      | _ => false,
    }
  }

  fn addresses(&self) -> Vec<(usize, usize)> {
    self.pieces.iter().map(|piece| (piece.address(), piece.len)).collect()
  }
}

// A generated byte string, its model, and the arrays it was built from, kept
// alive so that no other allocation can take their addresses.
#[derive(Clone, Debug)]
struct Sample {
  value: ByteString,
  model: Model,
  _arrays: Vec<Arc<[u8]>>,
}

impl Sample {
  fn empty() -> Self {
    Self { value: ByteString::empty(), model: Model::empty(), _arrays: Vec::new() }
  }

  fn len(&self) -> usize {
    self.model.len()
  }

  fn bytes(&self) -> &[u8] {
    &self.model.bytes
  }

  fn concat(&self, other: &Self) -> Self {
    Self {
      value: self.value.concat(&other.value),
      model: self.model.concat(&other.model),
      _arrays: [self._arrays.as_slice(), other._arrays.as_slice()].concat(),
    }
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
  Empty,
  WholeArray,
  PartOfArray,
  TwoFragments,
  ManyFragments,
}

const SHAPES: [Shape; 5] =
  [Shape::Empty, Shape::WholeArray, Shape::PartOfArray, Shape::TwoFragments, Shape::ManyFragments];

fn shape_of(model: &Model) -> Shape {
  match model.pieces.as_slice() {
    | [] => Shape::Empty,
    | [_] if model.is_compact() => Shape::WholeArray,
    | [_] => Shape::PartOfArray,
    | [_, _] => Shape::TwoFragments,
    | _ => Shape::ManyFragments,
  }
}

struct Gen {
  random: SplitMix64,
  size: usize,
}

impl Gen {
  fn new(seed: u64, iteration: usize) -> Self {
    let mut mixer = SplitMix64::new(seed ^ (iteration as u64).wrapping_mul(0xD1B5_4A32_D192_ED03));
    Self { random: SplitMix64::new(mixer.next_u64()), size: iteration % (MAX_SIZE + 1) }
  }

  // A value in `0..bound`; `bound` is positive.
  fn below(&mut self, bound: usize) -> usize {
    (self.random.next_u64() % bound as u64) as usize
  }

  // A value in `low..=high`, as ScalaCheck's `Gen.choose`.
  fn choose(&mut self, low: usize, high: usize) -> usize {
    low + self.below(high - low + 1)
  }

  fn byte(&mut self) -> u8 {
    self.random.next_u64() as u8
  }

  fn bytes(&mut self, n: usize) -> Vec<u8> {
    (0..n).map(|_| self.byte()).collect()
  }

  fn array(&mut self, n: usize) -> Arc<[u8]> {
    Arc::from(self.bytes(n))
  }

  // An index or a count for a value of length `len`: the original's `Int`,
  // whose negative values act as zero.
  fn index(&mut self, len: usize) -> usize {
    match self.below(6) {
      | 0 => 0,
      | 1 if len > 1 => self.choose(1, len - 1),
      | 1 | 2 => len,
      | 3 => len + 1,
      | 4 => usize::MAX,
      | _ => self.random.next_u64() as usize,
    }
  }

  // Original: `genSimpleByteString(min, max)` (L43-L49), `ByteString(b).slice(from, until)`.
  fn simple(&mut self, min: usize, max: usize) -> Sample {
    let n = self.choose(min, max);
    let array = self.array(n);
    let from = self.choose(0, n);
    let until = self.choose(from, n);
    Sample {
      value: ByteString::from_shared(array.clone()).slice(from, until),
      model: Model::whole(&array).slice(from, until),
      _arrays: vec![array],
    }
  }

  // Original: `arbitraryByteString` (L51-L58).
  fn arbitrary_byte_string(&mut self) -> Sample {
    let size = self.size;
    let chunks = self.choose(0, size);
    let max = 1.max(size / chunks.max(1));
    let mut result = Sample::empty();
    for _ in 0..chunks {
      let chunk = self.simple(1, max);
      result = result.concat(&chunk);
    }
    result
  }

  // A fragment of at least one byte: a whole array or a part of one.
  fn fragment(&mut self) -> Sample {
    if self.below(2) == 0 {
      let n = self.choose(1, 1.max(self.size));
      let array = self.array(n);
      Sample { value: ByteString::from_shared(array.clone()), model: Model::whole(&array), _arrays: vec![array] }
    } else {
      self.part_of_array()
    }
  }

  fn part_of_array(&mut self) -> Sample {
    let n = self.choose(2, 2.max(self.size));
    let array = self.array(n);
    let (from, until) = loop {
      let from = self.choose(0, n - 1);
      let until = self.choose(from + 1, n);
      if until - from < n {
        break (from, until);
      }
    };
    let value = if self.below(2) == 0 {
      ByteString::from_shared_range(array.clone(), from, until - from)
    } else {
      ByteString::from_shared(array.clone()).slice(from, until)
    };
    Sample { value, model: Model::whole(&array).slice(from, until), _arrays: vec![array] }
  }

  fn shaped(&mut self, shape: Shape) -> Sample {
    match shape {
      | Shape::Empty => {
        if self.below(2) == 0 {
          Sample::empty()
        } else {
          let n = self.choose(1, 1.max(self.size));
          let array = self.array(n);
          let at = self.choose(0, n);
          Sample {
            value: ByteString::from_shared(array.clone()).slice(at, at),
            model: Model::empty(),
            _arrays: vec![array],
          }
        }
      },
      | Shape::WholeArray => {
        let n = self.choose(1, 1.max(self.size));
        let array = self.array(n);
        Sample { value: ByteString::from_shared(array.clone()), model: Model::whole(&array), _arrays: vec![array] }
      },
      | Shape::PartOfArray => self.part_of_array(),
      | Shape::TwoFragments => {
        let first = self.fragment();
        first.concat(&self.fragment())
      },
      | Shape::ManyFragments => {
        let count = self.choose(3, 6);
        let mut result = Sample::empty();
        for _ in 0..count {
          let fragment = self.fragment();
          result = result.concat(&fragment);
        }
        result
      },
    }
  }

  // The `ByteString` that every property of the original draws.
  fn byte_string(&mut self) -> Sample {
    if self.below(2) == 0 {
      self.arbitrary_byte_string()
    } else {
      let shape = SHAPES[self.below(SHAPES.len())];
      self.shaped(shape)
    }
  }

  // Original: `arbitraryByteStringSlice` (L62-L71).
  fn byte_string_slice(&mut self) -> (Sample, usize, usize) {
    let xs = self.byte_string();
    let from = self.choose(0, xs.len().saturating_sub(1));
    let until = self.choose(from, from.max(xs.len()));
    (xs, from, until)
  }

  // Original: `arbitraryByteStringGrouped` (L73-L80).
  fn byte_string_grouped(&mut self) -> (Sample, NonZeroUsize) {
    let xs = self.byte_string();
    let size = self.choose(1, 1.max(xs.len()));
    (xs, positive(size))
  }

  // A byte string of exactly `len` bytes in several fragments.
  fn byte_string_of_len(&mut self, len: usize) -> Sample {
    let mut result = Sample::empty();
    let mut left = len;
    while left > 0 {
      let n = self.choose(1, left);
      let extra_front = self.choose(0, 2);
      let extra_back = self.choose(0, 2);
      let array = self.array(extra_front + n + extra_back);
      let fragment = Sample {
        value: ByteString::from_shared(array.clone()).slice(extra_front, extra_front + n),
        model: Model::whole(&array).slice(extra_front, extra_front + n),
        _arrays: vec![array],
      };
      result = result.concat(&fragment);
      left -= n;
    }
    result
  }

  // Original: `arbitrary[String]`. The port also draws characters outside the
  // Basic Multilingual Plane, which take four bytes in UTF-8.
  fn string(&mut self) -> String {
    let len = self.choose(0, self.size);
    (0..len)
      .map(|_| loop {
        let candidate = match self.below(4) {
          | 0 => self.choose(0, 0x7F),
          | 1 => self.choose(0x80, 0x7FF),
          | 2 => self.choose(0x800, 0xFFFF),
          | _ => self.choose(0x1_0000, 0x10_FFFF),
        };
        if let Some(c) = char::from_u32(candidate as u32) {
          break c;
        }
      })
      .collect()
  }

  // A byte string with the malformed units of the design's section 8.2 built
  // in: the exception (`0xED`, a byte in `0xA0..=0xBF`, and a continuation
  // byte or none), a `0xED` unit cut before a byte that is not a continuation
  // byte, the scalars next to the surrogates, and the other malformed shapes
  // between ASCII, so that a unit is not always alone. Uniform bytes make the
  // exception rare: one `0xED` in 256, then one byte in 32.
  fn malformed_byte_string(&mut self) -> Sample {
    let parties = self.choose(1, 5);
    let mut bytes = Vec::new();
    for _ in 0..parties {
      match self.below(6) {
        | 0 => bytes.push(self.choose(0x20, 0x7E) as u8),
        | 1 => {
          bytes.push(0xED);
          bytes.push(self.choose(0xA0, 0xBF) as u8);
          if self.below(3) == 0 {
            bytes.push(self.choose(0x80, 0xBF) as u8);
          }
        },
        | 2 => {
          // `0xED,0x80..=0x9F` is a scalar below the surrogates, D000..D7FF.
          bytes.extend([0xED, self.choose(0x80, 0x9F) as u8, self.choose(0x80, 0xBF) as u8]);
        },
        | 3 => {
          // A unit cut before a byte that is not a continuation byte.
          let third = [0x00_u8, 0x41, 0xC0, 0xED, 0xF5, self.byte()][self.below(6)];
          bytes.extend([0xED, self.choose(0xA0, 0xBF) as u8, third]);
        },
        | 4 => bytes.extend([0xEE, self.choose(0x80, 0xBF) as u8, self.choose(0x80, 0xBF) as u8]),
        | _ => {
          let count = self.choose(0, 4);
          bytes.extend(self.bytes(count));
        },
      }
    }
    let array: Arc<[u8]> = Arc::from(bytes);
    Sample {
      value: ByteString::from_shared(array.clone()).slice(0, array.len()),
      model: Model::whole(&array),
      _arrays: vec![array],
    }
  }

  // A far less uniform generator than the port's strings: the characters are
  // UTF-8 characters, but the fragments are cut at random places, so a
  // character often spans two fragments. The result is the same string.
  fn cut_string_byte_string(&mut self) -> Sample {
    let text = self.string();
    let encoded: Vec<u8> = text
      .chars()
      .flat_map(|c| {
        let mut buffer = [0_u8; 4];
        c.encode_utf8(&mut buffer).as_bytes().to_vec()
      })
      .collect();
    let array: Arc<[u8]> = encoded.into();
    Sample {
      value: ByteString::from_shared(array.clone()).slice(0, array.len()),
      model: Model::whole(&array),
      _arrays: vec![array],
    }
  }
}

fn positive(size: usize) -> NonZeroUsize {
  NonZeroUsize::new(size).expect("a positive size")
}

fn seed_of(name: &str) -> u64 {
  name.bytes().fold(0xCBF2_9CE4_8422_2325, |hash, byte| (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01B3))
}

fn panic_message(payload: &(dyn Any + Send)) -> String {
  if let Some(message) = payload.downcast_ref::<String>() {
    message.clone()
  } else if let Some(message) = payload.downcast_ref::<&str>() {
    (*message).to_owned()
  } else {
    String::from("<panic without a message>")
  }
}

// Original: `check(property)` with `minSuccessful = 1000`.
fn check(name: &str, mut property: impl FnMut(&mut Gen)) {
  let seed = seed_of(name);
  for iteration in 0..MIN_SUCCESSFUL {
    let mut input = Gen::new(seed, iteration);
    let size = input.size;
    if let Err(payload) = panic::catch_unwind(AssertUnwindSafe(|| property(&mut input))) {
      panic!("{name}: failed at seed={seed:#018x} iteration={iteration} size={size}: {}", panic_message(&*payload));
    }
  }
}

// The same, with the seed under another salt, so that a property that uses a
// generator of its own draws different inputs from one that uses the port's.
fn check_with(name: &str, salt: u64, mut property: impl FnMut(&mut Gen)) {
  let seed = seed_of(name) ^ salt;
  for iteration in 0..MIN_SUCCESSFUL {
    let mut input = Gen::new(seed, iteration);
    let size = input.size;
    if let Err(payload) = panic::catch_unwind(AssertUnwindSafe(|| property(&mut input))) {
      panic!("{name}: failed at seed={seed:#018x} iteration={iteration} size={size}: {}", panic_message(&*payload));
    }
  }
}

// The same, on `count` inputs of greater size: the malformed units of the
// design's section 8.2 are longer than the port's strings, and the iteration
// sets the size, so the run needs more than 1000 iterations to reach them.
fn check_sized(name: &str, salt: u64, count: usize, max_size: usize, mut property: impl FnMut(&mut Gen)) {
  let seed = seed_of(name) ^ salt;
  for iteration in 0..count {
    let size = (iteration * max_size / count).min(max_size);
    let mut input = Gen::new(seed, iteration);
    input.size = size;
    if let Err(payload) = panic::catch_unwind(AssertUnwindSafe(|| property(&mut input))) {
      panic!("{name}: failed at seed={seed:#018x} iteration={iteration} size={size}: {}", panic_message(&*payload));
    }
  }
}

// ---------------------------------------------------------------------------
// Views of a byte string

fn base_of(array: &Arc<[u8]>) -> usize {
  Arc::as_ptr(array).cast::<u8>() as usize
}

fn shared(bytes: &[u8]) -> Arc<[u8]> {
  Arc::from(bytes)
}

// Original: `ByteString(array)` and `ByteString(bb)`, a copy of the bytes.
fn copy_of(bytes: &[u8]) -> ByteString {
  ByteString::from_array(bytes, 0, bytes.len())
}

fn content(value: &ByteString) -> Vec<u8> {
  value.iterator().collect()
}

// The start address and the length of each non-empty slice.
fn non_empty_slices(value: &ByteString) -> Vec<(usize, usize)> {
  value.as_non_empty_byte_slices().map(|slice| (slice.as_ptr() as usize, slice.len())).collect()
}

fn slice_lengths(value: &ByteString) -> Vec<usize> {
  value.as_byte_slices().map(<[u8]>::len).collect()
}

// Original: `expectByteString2` (L108-L112).
fn expect_byte_string2(value: &ByteString) {
  let fragments = value.as_byte_slices().count();
  assert_eq!(fragments, 2, "Expected ByteString2, got {fragments} fragments");
}

// Original: `expectByteStrings` (L114-L118).
fn expect_byte_strings(value: &ByteString) {
  let fragments = value.as_byte_slices().count();
  assert!(fragments >= 3, "Expected ByteStrings, got {fragments} fragments");
}

// Original: `x eq y` on two byte strings. Both must expose the same slices of
// the same arrays.
fn assert_same_instance(actual: &ByteString, expected: &ByteString, what: &str) {
  assert_eq!(non_empty_slices(actual), non_empty_slices(expected), "{what}: not the same instance");
}

// Every observable part of `value` against its model.
fn assert_matches_model(value: &ByteString, model: &Model, what: &str) {
  assert_eq!(content(value), model.bytes, "{what}: bytes");
  assert_eq!(value.len(), model.len(), "{what}: len");
  assert_eq!(value.is_empty(), model.bytes.is_empty(), "{what}: is_empty");
  assert_eq!(non_empty_slices(value), model.addresses(), "{what}: shared slices");
  assert_eq!(value.is_compact(), model.is_compact(), "{what}: is_compact");
  let all: Vec<(usize, usize)> = value.as_byte_slices().map(|slice| (slice.as_ptr() as usize, slice.len())).collect();
  if model.bytes.is_empty() {
    assert_eq!(all.len(), 1, "{what}: as_byte_slices of an empty value");
    assert_eq!(all[0].1, 0, "{what}: as_byte_slices of an empty value");
  } else {
    assert_eq!(all, model.addresses(), "{what}: as_byte_slices");
  }
}

// `java.util.Base64.getEncoder.encode`, written as RFC 4648 section 4 says
// it: the input is one stream of bits, most significant bit first; each 6
// bits become one symbol, the last symbol is filled up with zero bits, and
// `=` pads the output to a multiple of 4 symbols. The vectors in
// `reference_base64_matches_known_vectors` check this reference.
fn reference_base64(bytes: &[u8]) -> Vec<u8> {
  let alphabet: Vec<_> = (b'A'..=b'Z').chain(b'a'..=b'z').chain(b'0'..=b'9').chain(*b"+/").collect();
  let bits: Vec<bool> = bytes.iter().flat_map(|&byte| (0..8).rev().map(move |shift| byte >> shift & 1 == 1)).collect();
  let mut out: Vec<u8> = bits
    .chunks(6)
    .map(|chunk| {
      let value = (0..6).fold(0_u8, |acc, index| acc << 1 | u8::from(chunk.get(index).copied().unwrap_or(false)));
      alphabet[usize::from(value)]
    })
    .collect();
  while !out.len().is_multiple_of(4) {
    out.push(b'=');
  }
  out
}

// Fixed UTF-8 decoding contract vectors derived from RFC 3629 / Unicode
// Standard maximal subpart rules and the public `ByteString::decode_string`
// surrogate replacement contract (a 3-byte encoded surrogate `0xED 0xA0..=0xBF
// 0x80..=0xBF` or its 2-byte prefix `0xED 0xA0..=0xBF` maps to a single U+FFFD).
fn utf8_contract_vectors() -> &'static [(&'static [u8], &'static str)] {
  &[
    // Valid scalars: empty, ASCII, and 2/3/4-byte range boundaries.
    (&[], ""),
    (&[0x00, b'A', b'z', 0x7F], "\u{0000}Az\u{007F}"),
    (&[0xC2, 0x80], "\u{0080}"),
    (&[0xDF, 0xBF], "\u{07FF}"),
    (&[0xE0, 0xA0, 0x80], "\u{0800}"),
    (&[0xED, 0x9F, 0xBF], "\u{D7FF}"),
    (&[0xEE, 0x80, 0x80], "\u{E000}"),
    (&[0xEF, 0xBF, 0xBF], "\u{FFFF}"),
    (&[0xF0, 0x90, 0x80, 0x80], "\u{10000}"),
    (&[0xF4, 0x8F, 0xBF, 0xBF], "\u{10FFFF}"),
    // Lone continuation bytes.
    (&[0x80], "\u{FFFD}"),
    (&[0xBF], "\u{FFFD}"),
    (&[0x80, 0xBF], "\u{FFFD}\u{FFFD}"),
    // Overlong encodings (maximal subpart length 1 per byte).
    (&[0xC0, 0x80], "\u{FFFD}\u{FFFD}"),
    (&[0xC1, 0xBF], "\u{FFFD}\u{FFFD}"),
    (&[0xE0, 0x80, 0x80], "\u{FFFD}\u{FFFD}\u{FFFD}"),
    (&[0xE0, 0x9F, 0xBF], "\u{FFFD}\u{FFFD}\u{FFFD}"),
    (&[0xF0, 0x80, 0x80, 0x80], "\u{FFFD}\u{FFFD}\u{FFFD}\u{FFFD}"),
    (&[0xF0, 0x8F, 0xBF, 0xBF], "\u{FFFD}\u{FFFD}\u{FFFD}\u{FFFD}"),
    // Out-of-range (> U+10FFFF) and invalid lead bytes (0xF5..=0xFF).
    (&[0xF4, 0x90, 0x80, 0x80], "\u{FFFD}\u{FFFD}\u{FFFD}\u{FFFD}"),
    (&[0xF5, 0x80, 0x80, 0x80], "\u{FFFD}\u{FFFD}\u{FFFD}\u{FFFD}"),
    (&[0xF5, 0xF8, 0xFC, 0xFE, 0xFF], "\u{FFFD}\u{FFFD}\u{FFFD}\u{FFFD}\u{FFFD}"),
    // Truncated 2-, 3-, and 4-byte sequences at every cut point.
    (&[0xC2], "\u{FFFD}"),
    (&[0xE1], "\u{FFFD}"),
    (&[0xE1, 0x80], "\u{FFFD}"),
    (&[0xE0, 0xA0], "\u{FFFD}"),
    (&[0xF0], "\u{FFFD}"),
    (&[0xF0, 0x90], "\u{FFFD}"),
    (&[0xF0, 0x90, 0x80], "\u{FFFD}"),
    (&[0xF4, 0x8F, 0xBF], "\u{FFFD}"),
    // Recovery on following ASCII bytes.
    (&[0xC2, b'A'], "\u{FFFD}A"),
    (&[0xE1, 0x80, b'A'], "\u{FFFD}A"),
    (&[0xF0, 0x90, 0x80, b'A'], "\u{FFFD}A"),
    (&[b'a', 0x80, b'b'], "a\u{FFFD}b"),
    (&[0xE0, 0x80, b'A'], "\u{FFFD}\u{FFFD}A"),
    // Encoded surrogate contract: 3-byte units, 2-byte prefixes, and trailing bytes.
    (&[0xED, 0xA0, 0x80], "\u{FFFD}"),
    (&[0xED, 0xAD, 0xBF], "\u{FFFD}"),
    (&[0xED, 0xAE, 0x80], "\u{FFFD}"),
    (&[0xED, 0xAF, 0xBF], "\u{FFFD}"),
    (&[0xED, 0xB0, 0x80], "\u{FFFD}"),
    (&[0xED, 0xBF, 0xBF], "\u{FFFD}"),
    (&[0xED, 0xA0, 0x80, 0xED, 0xB0, 0x80], "\u{FFFD}\u{FFFD}"),
    (&[0xED, 0xA0], "\u{FFFD}"),
    (&[0xED, 0xBF], "\u{FFFD}"),
    (&[0xED, 0xA0, b'A'], "\u{FFFD}A"),
    (&[b'a', 0xED, 0xBF, 0xBF, b'b'], "a\u{FFFD}b"),
    (&[0xED, 0xA0, 0x80, 0x80], "\u{FFFD}\u{FFFD}"),
    (&[0xED, 0xBF, 0xBF, 0xBF], "\u{FFFD}\u{FFFD}"),
    (&[0xE1, 0x80, 0xED, 0xA0, 0x80, 0x80], "\u{FFFD}\u{FFFD}\u{FFFD}"),
  ]
}

// Reference UTF-8 decoder for the `ByteString::decode_string` contract. It
// replaces as `String::from_utf8_lossy` does (one U+FFFD for each maximal
// subpart of an ill-formed sequence per RFC 3629 / Unicode Standard), except
// for `0xED` followed by `0xA0..=0xBF` (an encoded surrogate): `0xED`, that
// byte, and a following continuation byte (`0x80..=0xBF`), if present, become
// a single U+FFFD. `0xED` never ends up inside another replaced sequence, so
// the segments between those units decode on their own.
//
// The properties below check both `decode_string` and this reference against
// `utf8_contract_vectors`.
fn reference_decode_utf8(bytes: &[u8]) -> String {
  let mut out = String::new();
  let mut start = 0;
  let mut index = 0;
  while index < bytes.len() {
    if bytes[index] == 0xED && bytes.get(index + 1).is_some_and(|byte| (0xA0..=0xBF).contains(byte)) {
      out.push_str(&String::from_utf8_lossy(&bytes[start..index]));
      out.push('\u{FFFD}');
      index += 2;
      if bytes.get(index).is_some_and(|byte| (0x80..=0xBF).contains(byte)) {
        index += 1;
      }
      start = index;
    } else {
      index += 1;
    }
  }
  out.push_str(&String::from_utf8_lossy(&bytes[start..]));
  out
}

fn reference_display(bytes: &[u8]) -> String {
  let shown: Vec<String> = bytes.iter().take(100).map(|&byte| (byte as i8).to_string()).collect();
  let mut text = format!("ByteString({})", shown.join(", "));
  if bytes.len() > 100 {
    text.push_str(&format!("... and [{}] more", bytes.len() - 100));
  }
  text
}

fn signed_sum(bytes: impl IntoIterator<Item = u8>) -> i32 {
  bytes.into_iter().fold(0, |acc, byte| acc + i32::from(byte as i8))
}

// ---------------------------------------------------------------------------
// "A ByteString" must (original L2140)

mod a_byte_string {
  use super::*;

  // "have correct size" when (L2141)
  mod have_correct_size {
    use super::*;

    // "concatenating" (L2142)
    #[test]
    fn concatenating() {
      check("have correct size when concatenating", |input| {
        let (a, b) = (input.byte_string(), input.byte_string());
        assert_eq!(a.value.concat(&b.value).len(), a.value.len() + b.value.len());
      });
    }

    // "dropping" (L2143)
    #[test]
    fn dropping() {
      check("have correct size when dropping", |input| {
        let (a, b) = (input.byte_string(), input.byte_string());
        assert_eq!(a.value.concat(&b.value).drop(b.value.len()).len(), a.value.len());
      });
    }

    // "taking" (L2144)
    #[test]
    fn taking() {
      check("have correct size when taking", |input| {
        let (a, b) = (input.byte_string(), input.byte_string());
        assert_eq!(a.value.concat(&b.value).take(a.value.len()), a.value);
      });
    }

    // "takingRight" (L2145)
    #[test]
    fn taking_right() {
      check("have correct size when takingRight", |input| {
        let (a, b) = (input.byte_string(), input.byte_string());
        assert_eq!(a.value.concat(&b.value).take_right(b.value.len()), b.value);
      });
    }

    // "dropping then taking" (L2146)
    #[test]
    fn dropping_then_taking() {
      check("have correct size when dropping then taking", |input| {
        let (a, b) = (input.byte_string(), input.byte_string());
        assert_eq!(b.value.concat(&a.value).concat(&b.value).drop(b.value.len()).take(a.value.len()), a.value);
      });
    }

    // "droppingRight" (L2149)
    #[test]
    fn dropping_right() {
      check("have correct size when droppingRight", |input| {
        let (a, b) = (input.byte_string(), input.byte_string());
        assert_eq!(b.value.concat(&a.value).concat(&b.value).drop(b.value.len()).drop_right(b.value.len()), a.value);
      });
    }
  }

  // "be sequential" when (L2152)
  mod be_sequential {
    use super::*;

    // "taking" (L2153)
    #[test]
    fn taking() {
      check("be sequential when taking", |input| {
        let (a, b) = (input.byte_string(), input.byte_string());
        assert_eq!(a.value.concat(&b.value).take(a.value.len()), a.value);
      });
    }

    // "dropping" (L2154)
    #[test]
    fn dropping() {
      check("be sequential when dropping", |input| {
        let (a, b) = (input.byte_string(), input.byte_string());
        assert_eq!(a.value.concat(&b.value).drop(a.value.len()), b.value);
      });
    }
  }

  // "preserve concatenation direction" when (L2157)
  mod preserve_concatenation_direction {
    use super::*;

    // "creating ByteString2 from two simple fragments" (L2158)
    #[test]
    fn creating_byte_string2_from_two_simple_fragments() {
      let compact = ByteString::from_shared(shared(&[1, 2]));
      let sliced = ByteString::from_shared_range(shared(&[0, 3, 4, 5]), 1, 2);

      let forward = compact.concat(&sliced);
      expect_byte_string2(&forward);
      assert_eq!(forward, copy_of(&[1, 2, 3, 4]));
      assert_eq!(slice_lengths(&forward), vec![2, 2]);

      let reverse = sliced.concat(&compact);
      expect_byte_string2(&reverse);
      assert_eq!(reverse, copy_of(&[3, 4, 1, 2]));
      assert_eq!(slice_lengths(&reverse), vec![2, 2]);
    }

    // "promoting ByteString2 to ByteStrings when prepending or appending another fragment" (L2171)
    #[test]
    fn promoting_byte_string2_to_byte_strings_when_prepending_or_appending_another_fragment() {
      let middle = ByteString::from_shared(shared(&[2, 3])).concat(&ByteString::from_shared(shared(&[4, 5])));
      expect_byte_string2(&middle);
      let prefix = ByteString::from_shared(shared(&[1]));
      let suffix = ByteString::from_shared(shared(&[6]));

      let prepended = prefix.concat(&middle);
      expect_byte_strings(&prepended);
      assert_eq!(prepended, copy_of(&[1, 2, 3, 4, 5]));
      // The fragments of both sides are kept as they are, as in Pekko's
      // `ByteStrings(this.toByteString1, bs)`.
      assert_eq!(slice_lengths(&prepended), vec![1, 2, 2]);

      let appended = middle.concat(&suffix);
      expect_byte_strings(&appended);
      assert_eq!(appended, copy_of(&[2, 3, 4, 5, 6]));
      assert_eq!(slice_lengths(&appended), vec![2, 2, 1]);

      let both = prepended.concat(&suffix);
      expect_byte_strings(&both);
      assert_eq!(both, copy_of(&[1, 2, 3, 4, 5, 6]));
      assert_eq!(slice_lengths(&both), vec![1, 2, 2, 1]);
    }
  }

  // "be equal to the original" when (L2186)
  mod be_equal_to_the_original {
    use super::*;

    // "compacting" (L2187)
    #[test]
    fn compacting() {
      check("be equal to the original when compacting", |input| {
        let xs = input.byte_string();
        let ys = xs.value.compact();
        assert_eq!(xs.value, ys);
        assert!(ys.is_compact());
      });
    }

    // "recombining" (L2192)
    #[test]
    fn recombining() {
      check("be equal to the original when recombining", |input| {
        let xs = input.byte_string();
        let from = input.index(xs.len());
        let until = input.index(xs.len());
        exercise_recombining(&xs.value, from, until);
      });
    }

    // Original: `excerciseRecombining` (L2199-L2203).
    fn exercise_recombining(xs: &ByteString, from: usize, until: usize) {
      let (tmp, c) = xs.split_at(until);
      let (a, b) = tmp.split_at(from);
      assert_eq!(a.concat(&b).concat(&c), *xs, "from={from} until={until}");
    }

    // Original: `ByteString1(bytes)`, a `ByteString1` over the whole array.
    fn byte_string1(bytes: &[u8]) -> ByteString {
      ByteString::from_shared_range(shared(bytes), 0, bytes.len())
    }

    // "recombining - edge cases" (L2204)
    //
    // The negative `Int`s of the original (`-2147483648`, `-324234`) act as
    // zero. Each large positive `Int` is passed as it is, and once more as
    // `usize::MAX`.
    #[test]
    fn recombining_edge_cases() {
      let large = |value: usize| [value, usize::MAX];

      for until in large(112_121_212) {
        exercise_recombining(&byte_string1(&[1]).concat(&byte_string1(&[2])), 0, until);
      }
      exercise_recombining(&byte_string1(&[100]), 0, 2);
      // -2147483648 acts as 0.
      exercise_recombining(&byte_string1(&[100]), 0, 2);
      exercise_recombining(&byte_string1(b"ab").concat(&byte_string1(b"cd")), 0, 1);
      for until in large(234_232) {
        exercise_recombining(&byte_string1(b"abc").drop(1).take(1), 0, until);
      }
      for until in large(2_147_483_647) {
        exercise_recombining(&ByteString::from_string("a"), 0, until);
      }
      for from in large(2_147_483_647) {
        exercise_recombining(&byte_string1(b"ab").concat(&byte_string1(b"cd")).drop(2), from, 1);
      }
      for from_and_until in large(2_147_483_647) {
        exercise_recombining(&byte_string1(b"ab").drop(1), from_and_until, from_and_until);
      }
    }
  }

  // "behave as expected" when (L2222)
  mod behave_as_expected {
    use super::*;

    // "created from and decoding to String" (L2223)
    #[test]
    fn created_from_and_decoding_to_string() {
      check("behave as expected when created from and decoding to String", |input| {
        let s = input.string();
        assert_eq!(ByteString::from_string(&s).decode_string(), s);
      });
    }

    // "taking its own length" (L2229)
    #[test]
    fn taking_its_own_length() {
      check("behave as expected when taking its own length", |input| {
        let b = input.byte_string();
        assert_same_instance(&b.value.take(b.value.len()), &b.value, "b.take(b.length) eq b");
      });
    }

    // "created from and decoding to Base64" (L2235)
    #[test]
    fn created_from_and_decoding_to_base64() {
      check("behave as expected when created from and decoding to Base64", |input| {
        let a = input.byte_string();
        let encoded = a.value.encode_base64();
        assert_eq!(encoded, copy_of(&reference_base64(a.bytes())));
        assert_eq!(encoded.decode_base64(), Some(a.value));
      });
    }

    // "created from iterator" (L2243)
    #[test]
    fn created_from_iterator() {
      check("behave as expected when created from iterator", |input| {
        let a = input.byte_string();
        let as_iterator = a.value.iterator();
        assert_eq!(ByteString::from_iterator(as_iterator), a.value);
      });
    }

    // "compacting" (L2250)
    #[test]
    fn compacting() {
      check("behave as expected when compacting", |input| {
        let a = input.byte_string();
        let was_compact = a.value.is_compact();
        let b = a.value.compact();
        if was_compact {
          assert_same_instance(&b, &a.value, "b eq a");
        }
        assert_eq!(b, a.value);
        assert!(b.is_compact());
        assert_same_instance(&b.compact(), &b, "b.compact eq b");
      });
    }

    // "asByteBuffers" (L2261)
    #[test]
    fn as_byte_buffers() {
      check("behave as expected when asByteBuffers (1)", |input| {
        let a = input.byte_string();
        if a.value.is_compact() {
          let slices: Vec<&[u8]> = a.value.as_byte_slices().collect();
          assert_eq!(slices.len(), 1);
          // Pekko's `asByteBuffer` of a compact value wraps all of its bytes.
          assert_eq!(slices[0], a.bytes());
        } else {
          assert!(a.value.as_byte_slices().count() > 0);
        }
      });
      check("behave as expected when asByteBuffers (2)", |input| {
        let a = input.byte_string();
        let joined = a.value.as_byte_slices().fold(ByteString::empty(), |bs, bb| bs.concat(&copy_of(bb)));
        assert_eq!(joined, a.value);
      });
      // `isReadOnly`: `as_byte_slices` yields `&[u8]`, shared borrows, which the
      // type keeps from being written.
      check("behave as expected when asByteBuffers (3)", |input| {
        let a = input.byte_string();
        let read_only: Option<&[u8]> = a.value.as_byte_slices().next();
        assert!(read_only.is_some());
      });
      check("behave as expected when asByteBuffers (4)", |input| {
        let a = input.byte_string();
        let as_byte_buffers: Vec<&[u8]> = a.value.as_byte_slices().collect();
        let get_byte_buffers: Vec<&[u8]> = a.value.as_byte_slices().collect();
        assert_eq!(as_byte_buffers, get_byte_buffers);
      });
    }

    // "asByteBuffersUnsafe" (L2280)
    #[test]
    fn as_byte_buffers_unsafe() {
      check("behave as expected when asByteBuffersUnsafe (1)", |input| {
        let a = input.byte_string();
        let joined = a.value.as_non_empty_byte_slices().fold(ByteString::empty(), |bs, bb| bs.concat(&copy_of(bb)));
        assert_eq!(joined, a.value);
      });
      check("behave as expected when asByteBuffersUnsafe (2)", |input| {
        let a = input.byte_string();
        assert_eq!(non_empty_slices(&a.value), a.model.addresses(), "backing slice identity");
        assert!(a.value.as_non_empty_byte_slices().all(|bb| !bb.is_empty()), "hasRemaining");
      });
      check("behave as expected when asByteBuffersUnsafe (3)", |input| {
        let a = input.byte_string();
        assert_eq!(
          a.value.as_non_empty_byte_slices().count(),
          a.value.as_byte_slices().filter(|bb| !bb.is_empty()).count(),
          "non-empty slice count",
        );
      });
    }

    // "asByteBuffersUnsafe wraps the backing arrays without copying" (L2294)
    #[test]
    fn as_byte_buffers_unsafe_wraps_the_backing_arrays_without_copying() {
      let array = shared(&[0, 1, 2, 3, 4, 5]);
      let base = base_of(&array);
      let compact = ByteString::from_shared(array.clone());
      assert_eq!(non_empty_slices(&compact), vec![(base, 6)]);

      let sliced = ByteString::from_shared_range(array.clone(), 1, 3);
      let sliced_buffer = sliced.as_non_empty_byte_slices().next().expect("one slice");
      // `theSameInstanceAs(array)` and `(position, limit) == (1, 4)`.
      assert_eq!(sliced_buffer.as_ptr() as usize, base + 1);
      assert_eq!(sliced_buffer.len(), 4 - 1);

      let other = shared(&[6, 7]);
      let fragmented =
        sliced.concat(&ByteString::from_shared(other.clone())).concat(&ByteString::from_shared_range(array, 4, 2));
      assert_eq!(non_empty_slices(&fragmented), vec![(base + 1, 3), (base_of(&other), 2), (base + 4, 2)]);
      assert_eq!(ByteString::empty().as_non_empty_byte_slices().count(), 0);
    }

    // "toString should start with ByteString(" (L2310)
    #[test]
    fn to_string_should_start_with_byte_string() {
      check("behave as expected when toString should start with ByteString(", |input| {
        let bs = input.byte_string();
        assert!(bs.value.to_string().starts_with("ByteString("));
      });
    }
  }

  // "behave like a Vector" when (L2316)
  //
  // Original: `likeVector(bs)(body)` (L183-L192) runs `body` on the byte string
  // and on `Vector(bs: _*)` and compares the results. The port runs it on the
  // byte string and on the generator's model of its bytes.
  mod behave_like_a_vector {
    use super::*;

    // "concatenating" (L2317)
    #[test]
    fn concatenating() {
      check("behave like a Vector when concatenating", |input| {
        let (a, b) = (input.byte_string(), input.byte_string());
        assert_eq!(content(&a.value.concat(&b.value)), [a.bytes(), b.bytes()].concat());
      });
    }

    // "calling apply" (L2323)
    #[test]
    fn calling_apply() {
      check("behave like a Vector when calling apply", |input| {
        let (xs, i1, i2) = input.byte_string_slice();
        let seq = xs.bytes();
        assert_eq!(
          (xs.value.get(i1), xs.value.get(i2)),
          (seq.get(i1).copied(), seq.get(i2).copied()),
          "i1={i1} i2={i2}"
        );
      });
    }

    // "calling head" (L2334)
    #[test]
    fn calling_head() {
      check("behave like a Vector when calling head", |input| {
        let a = input.byte_string();
        if !a.value.is_empty() {
          assert_eq!(a.value.head(), a.bytes().first().copied());
        }
      });
    }

    // "calling tail" (L2339)
    #[test]
    fn calling_tail() {
      check("behave like a Vector when calling tail", |input| {
        let a = input.byte_string();
        if !a.value.is_empty() {
          assert_eq!(content(&a.value.tail()), a.bytes()[1..]);
        }
      });
    }

    // "calling last" (L2344)
    #[test]
    fn calling_last() {
      check("behave like a Vector when calling last", |input| {
        let a = input.byte_string();
        if !a.value.is_empty() {
          assert_eq!(a.value.last(), a.bytes().last().copied());
        }
      });
    }

    // "calling init" (L2349)
    #[test]
    fn calling_init() {
      check("behave like a Vector when calling init", |input| {
        let a = input.byte_string();
        if !a.value.is_empty() {
          assert_eq!(content(&a.value.init()), a.bytes()[..a.len() - 1]);
        }
      });
    }

    // "calling length" (L2354)
    #[test]
    fn calling_length() {
      check("behave like a Vector when calling length", |input| {
        let a = input.byte_string();
        assert_eq!(a.value.len(), a.bytes().len());
      });
    }

    fn prefix_len(seq: &[u8], mut pred: impl FnMut(u8) -> bool) -> usize {
      seq.iter().take_while(|&&x| pred(x)).count()
    }

    // "calling span" (L2360)
    #[test]
    fn calling_span() {
      check("behave like a Vector when calling span", |input| {
        let (a, b) = (input.byte_string(), input.byte());
        let (left, right) = a.value.span(|x| x != b);
        let (seq_left, seq_right) = a.bytes().split_at(prefix_len(a.bytes(), |x| x != b));
        assert_eq!((content(&left), content(&right)), (seq_left.to_vec(), seq_right.to_vec()));
      });
    }

    // "calling takeWhile" (L2366)
    #[test]
    fn calling_take_while() {
      check("behave like a Vector when calling takeWhile", |input| {
        let (a, b) = (input.byte_string(), input.byte());
        assert_eq!(content(&a.value.take_while(|x| x != b)), a.bytes()[..prefix_len(a.bytes(), |x| x != b)]);
      });
    }

    // "calling dropWhile" (L2371)
    #[test]
    fn calling_drop_while() {
      check("behave like a Vector when calling dropWhile", |input| {
        let (a, b) = (input.byte_string(), input.byte());
        assert_eq!(content(&a.value.drop_while(|x| x != b)), a.bytes()[prefix_len(a.bytes(), |x| x != b)..]);
      });
    }

    fn index_from(seq: &[u8], from: usize, mut pred: impl FnMut(u8) -> bool) -> Option<usize> {
      seq.iter().enumerate().skip(from).find(|&(_, &x)| pred(x)).map(|(index, _)| index)
    }

    // "calling indexWhere" (L2376)
    #[test]
    fn calling_index_where() {
      check("behave like a Vector when calling indexWhere", |input| {
        let (a, b) = (input.byte_string(), input.byte());
        assert_eq!(a.value.index_where(|x| x == b), index_from(a.bytes(), 0, |x| x == b));
      });
    }

    // "calling indexWhere(p, idx)" (L2381)
    #[test]
    fn calling_index_where_p_idx() {
      check("behave like a Vector when calling indexWhere(p, idx)", |input| {
        let (a, b) = (input.byte_string(), input.byte());
        let idx = input.index(a.len());
        assert_eq!(a.value.index_where_from(|x| x == b, idx), index_from(a.bytes(), idx, |x| x == b), "idx={idx}");
      });
    }

    // "calling indexOf" (L2386)
    #[test]
    fn calling_index_of() {
      check("behave like a Vector when calling indexOf", |input| {
        let (a, b) = (input.byte_string(), input.byte());
        assert_eq!(a.value.index_of(b), index_from(a.bytes(), 0, |x| x == b));
      });
    }

    // "calling indexOf(elem, idx)" (L2393)
    #[test]
    fn calling_index_of_elem_idx() {
      check("behave like a Vector when calling indexOf(elem, idx)", |input| {
        let (a, b) = (input.byte_string(), input.byte());
        let idx = input.index(a.len());
        assert_eq!(a.value.index_of_from(b, idx), index_from(a.bytes(), idx, |x| x == b), "idx={idx}");
      });
    }

    // "calling foreach" (L2399)
    #[test]
    fn calling_foreach() {
      check("behave like a Vector when calling foreach", |input| {
        let a = input.byte_string();
        let mut acc = 0i32;
        a.value.iterator().for_each(|x| acc += i32::from(x as i8));
        let mut seq_acc = 0i32;
        a.bytes().iter().for_each(|&x| seq_acc += i32::from(x as i8));
        assert_eq!(acc, seq_acc);
      });
    }

    // "calling foldLeft" (L2406)
    #[test]
    fn calling_fold_left() {
      check("behave like a Vector when calling foldLeft", |input| {
        let a = input.byte_string();
        assert_eq!(
          a.value.iterator().fold(0i32, |acc, x| acc + i32::from(x as i8)),
          signed_sum(a.bytes().iter().copied())
        );
      });
    }

    // "calling toArray" (L2411)
    #[test]
    fn calling_to_array() {
      check("behave like a Vector when calling toArray", |input| {
        let a = input.byte_string();
        assert_eq!(a.value.to_vec(), a.bytes());
      });
    }

    // "calling slice" (L2417)
    #[test]
    fn calling_slice() {
      check("behave like a Vector when calling slice", |input| {
        let (xs, from, until) = input.byte_string_slice();
        assert_eq!(content(&xs.value.slice(from, until)), xs.bytes()[from..until], "from={from} until={until}");
      });
    }

    // "calling take and drop" (L2428)
    #[test]
    fn calling_take_and_drop() {
      check("behave like a Vector when calling take and drop", |input| {
        let (xs, from, until) = input.byte_string_slice();
        let seq = xs.bytes().iter().skip(from).take(until - from).copied().collect::<Vec<u8>>();
        assert_eq!(content(&xs.value.drop(from).take(until - from)), seq, "from={from} until={until}");
      });
    }

    // "calling grouped" (L2439)
    #[test]
    fn calling_grouped() {
      check("behave like a Vector when calling grouped", |input| {
        let (bs, size) = input.byte_string_grouped();
        let groups: Vec<Vec<u8>> = bs.value.grouped(size).map(|group| content(&group)).collect();
        let seq_groups: Vec<Vec<u8>> = bs.bytes().chunks(size.get()).map(<[u8]>::to_vec).collect();
        assert_eq!(groups, seq_groups, "size={size}");
      });
    }

    // "calling copyToArray" (L2447)
    //
    // Scala's `copyToArray(xs, start, len)` copies
    // `min(len, size, xs.length - start)` elements. The count it returns is
    // checked too.
    #[test]
    fn calling_copy_to_array() {
      check("behave like a Vector when calling copyToArray", |input| {
        let (xs, from, until) = input.byte_string_slice();
        let mut array = vec![0u8; xs.len()];
        let copied = xs.value.copy_to_array(&mut array, from, until);
        let mut seq_array = vec![0u8; xs.len()];
        let seq_copied = until.min(xs.len()).min(xs.len().saturating_sub(from));
        seq_array[from..from + seq_copied].copy_from_slice(&xs.bytes()[..seq_copied]);
        assert_eq!(array, seq_array, "from={from} until={until}");
        assert_eq!(copied, seq_copied, "from={from} until={until}");
      });
    }
  }
}

// ---------------------------------------------------------------------------
// Properties of group 1 (design section 4.3). These are not cases of the
// original and are not counted in the ledger.

mod group1_properties {
  use super::*;
  use fraktor_actor_kernel::kernel::bytes::byte_iterator::ByteOrder;

  // The generator draws each of the five shapes often enough.
  #[test]
  fn the_generator_draws_every_shape() {
    let mut counts = [0usize; 5];
    check("the generator draws every shape", |input| {
      let sample = input.byte_string();
      let shape = shape_of(&sample.model);
      counts[SHAPES.iter().position(|&known| known == shape).expect("a known shape")] += 1;
      assert_matches_model(&sample.value, &sample.model, "generated value");
    });
    for (shape, count) in SHAPES.iter().zip(counts) {
      assert!(count >= 50, "{shape:?} was drawn {count} times in {MIN_SUCCESSFUL}");
    }
  }

  // Properties 1 to 4: every cut gives the bytes of the same cut of a flat
  // array, shares the arrays without copying, holds no empty fragment, and
  // clamps every count and index, `usize::MAX` included, without a panic. The
  // value it is cut from does not change.
  #[test]
  fn cuts_match_the_flat_model_and_share_the_arrays() {
    check("cuts match the flat model and share the arrays", |input| {
      let a = input.byte_string();
      let before = non_empty_slices(&a.value);
      let (n, m) = (input.index(a.len()), input.index(a.len()));
      let v = &a.value;
      let model = &a.model;
      assert_matches_model(&v.take(n), &model.take(n), &format!("take({n})"));
      assert_matches_model(&v.drop(n), &model.drop(n), &format!("drop({n})"));
      assert_matches_model(&v.take_right(n), &model.take_right(n), &format!("take_right({n})"));
      assert_matches_model(&v.drop_right(n), &model.drop_right(n), &format!("drop_right({n})"));
      assert_matches_model(&v.slice(n, m), &model.slice(n, m), &format!("slice({n}, {m})"));
      assert_matches_model(&v.tail(), &model.drop(1), "tail");
      assert_matches_model(&v.init(), &model.drop_right(1), "init");
      let (left, right) = v.split_at(n);
      assert_matches_model(&left, &model.take(n), &format!("split_at({n}).0"));
      assert_matches_model(&right, &model.drop(n), &format!("split_at({n}).1"));
      assert_eq!(v.get(n), model.bytes.get(n).copied(), "get({n})");
      assert_eq!(v.head(), model.bytes.first().copied(), "head");
      assert_eq!(v.last(), model.bytes.last().copied(), "last");
      assert_matches_model(v, model, "the original value");
      assert_eq!(non_empty_slices(v), before, "the original value changed");
    });
  }

  // Property 3: a concatenation shares both sides, and joins two fragments
  // only when both sides are single fragments of adjacent ranges of one array.
  // Cutting a value of one fragment in two and joining the halves gives back
  // that fragment; a value of several fragments keeps the cut.
  #[test]
  fn concat_joins_only_adjacent_single_fragments() {
    check("concat joins only adjacent single fragments", |input| {
      let (a, b) = (input.byte_string(), input.byte_string());
      assert_matches_model(&a.value.concat(&b.value), &a.model.concat(&b.model), "a ++ b");
      let at = input.index(a.len());
      let (left, right) = a.value.split_at(at);
      let rejoined = left.concat(&right);
      assert_matches_model(&rejoined, &a.model.take(at).concat(&a.model.drop(at)), &format!("split_at({at}) rejoined"));
      if a.model.pieces.len() <= 1 {
        assert_eq!(non_empty_slices(&rejoined), non_empty_slices(&a.value), "split_at({at}) rejoined");
      }
    });
  }

  // Property 3: `compact` of a compact value shares it; of any other value it
  // copies the bytes into one new array.
  #[test]
  fn compact_copies_only_when_not_compact() {
    check("compact copies only when not compact", |input| {
      let a = input.byte_string();
      let compacted = a.value.compact();
      if a.model.is_compact() {
        assert_matches_model(&compacted, &a.model, "compact of a compact value");
      } else {
        assert_eq!(content(&compacted), a.model.bytes);
        assert!(compacted.is_compact());
        let slices = non_empty_slices(&compacted);
        assert_eq!(slices.len(), 1);
        let (address, len) = slices[0];
        assert_eq!(len, a.len());
        for piece in &a.model.pieces {
          let inside = address >= piece.base && address < piece.base + piece.array_len;
          assert!(!inside, "compact of a non-compact value did not copy");
        }
      }
      assert_eq!(non_empty_slices(&compacted.compact()), non_empty_slices(&compacted));
    });
  }

  // Property 4: `copy_to_array` copies `min(len, self.len(), dest.len() -
  // start)` bytes for every argument, and writes nothing else.
  #[test]
  fn copy_to_array_clamps_every_argument() {
    check("copy_to_array clamps every argument", |input| {
      let a = input.byte_string();
      let dest_len = input.choose(0, a.len() + 3);
      let start = input.index(dest_len);
      let len = input.index(a.len());
      let fill = input.byte();
      let mut dest = vec![fill; dest_len];
      let copied = a.value.copy_to_array(&mut dest, start, len);
      let expected_copied = len.min(a.len()).min(dest_len.saturating_sub(start));
      let mut expected = vec![fill; dest_len];
      if expected_copied > 0 {
        expected[start..start + expected_copied].copy_from_slice(&a.bytes()[..expected_copied]);
      }
      assert_eq!(copied, expected_copied, "dest_len={dest_len} start={start} len={len}");
      assert_eq!(dest, expected, "dest_len={dest_len} start={start} len={len}");
    });
  }

  // Pekko's `checkReadBounds` (ByteString.scala L2938-L2942): a read at any offset
  // gives the bytes of the flat array, or the error when too few bytes start there.
  #[test]
  fn numeric_reads_match_the_flat_model_at_any_offset() {
    fn window<const N: usize>(bytes: &[u8], offset: usize) -> Result<[u8; N], IndexOutOfBoundsError> {
      bytes.get(offset..).and_then(<[u8]>::first_chunk::<N>).copied().ok_or(IndexOutOfBoundsError)
    }
    check("numeric reads match the flat model at any offset", |input| {
      let a = input.byte_string();
      let offset = input.index(a.len());
      let (value, bytes) = (&a.value, a.bytes());
      assert_eq!(value.read_short_be(offset), window(bytes, offset).map(i16::from_be_bytes), "offset={offset}");
      assert_eq!(value.read_short_le(offset), window(bytes, offset).map(i16::from_le_bytes), "offset={offset}");
      assert_eq!(value.read_int_be(offset), window(bytes, offset).map(i32::from_be_bytes), "offset={offset}");
      assert_eq!(value.read_int_le(offset), window(bytes, offset).map(i32::from_le_bytes), "offset={offset}");
      assert_eq!(value.read_long_be(offset), window(bytes, offset).map(i64::from_be_bytes), "offset={offset}");
      assert_eq!(value.read_long_le(offset), window(bytes, offset).map(i64::from_le_bytes), "offset={offset}");
    });
  }

  // The negative control of the properties for `grouped`, the numeric reads and
  // `put_long_part`: on the same generators, each broken model below differs from
  // the byte string under test.
  #[test]
  fn broken_models_of_the_bounded_operations_are_told_apart() {
    let (mut short_group, mut loose_bound, mut cut_part) = (0, 0, 0);
    check("broken models of the bounded operations are told apart", |input| {
      let (bs, size) = input.byte_string_grouped();
      // Drops a last group that is shorter than `size`.
      short_group += usize::from(bs.value.grouped(size).count() != bs.bytes().chunks_exact(size.get()).len());
      // Accepts a read that passes the end by one byte.
      let offset = input.index(bs.len());
      let accepts = offset.checked_add(3).is_some_and(|end| end <= bs.len());
      loose_bound += usize::from(bs.value.read_int_be(offset).is_ok() != accepts);
      // Writes at most the eight bytes of the number once.
      let n = input.choose(0, 1024);
      let mut builder = ByteString::new_builder();
      builder.put_long_part(1, n, ByteOrder::BigEndian);
      cut_part += usize::from(builder.len() != n.min(8));
    });
    assert!(short_group > 0, "no input tells a dropped short group apart");
    assert!(loose_bound > 0, "no input tells a bound that is one byte too loose apart");
    assert!(cut_part > 0, "no input tells a long part cut at eight bytes apart");
  }

  // What Pekko's `SerializationProxy` writes for the fragments of a model
  // (`ByteString.scala:2151-2154`, `:555-558`, `:1216-1219`, `:1785-1788`).
  fn serialized_model(model: &Model) -> Vec<u8> {
    let mut out = match shape_of(model) {
      | Shape::Empty => vec![1, 0, 0, 0, 0],
      | Shape::WholeArray => vec![1],
      | Shape::PartOfArray => vec![0],
      | Shape::TwoFragments => vec![3],
      | Shape::ManyFragments => [&[2][..], &(model.pieces.len() as u32).to_be_bytes()].concat(),
    };
    let mut rest = model.bytes.as_slice();
    for piece in &model.pieces {
      let (part, after) = rest.split_at(piece.len);
      out.extend_from_slice(&(piece.len as u32).to_be_bytes());
      out.extend_from_slice(part);
      rest = after;
    }
    out
  }

  // The bytes written are those of Pekko's proxy for every shape, and reading
  // them gives the bytes and the lengths of the fragments back.
  #[test]
  fn serialized_bytes_match_the_model_of_the_proxy() {
    check("serialized bytes match the model of the proxy", |input| {
      let a = input.byte_string();
      let serialized = a.value.to_serialized_bytes().unwrap();
      assert_eq!(serialized, serialized_model(&a.model));
      let restored = ByteString::from_serialized_bytes(&serialized).unwrap();
      assert_eq!(content(&restored), a.bytes());
      assert_eq!(slice_lengths(&restored), slice_lengths(&a.value));
    });
  }

  // Damaged input is an error that names the damage, never a panic.
  #[test]
  fn damaged_serialized_bytes_are_rejected() {
    check("damaged serialized bytes are rejected", |input| {
      let serialized = serialized_model(&input.byte_string().model);
      let cut = input.below(serialized.len());
      let read = |bytes: &[u8]| ByteString::from_serialized_bytes(bytes).unwrap_err();
      assert_eq!(read(&serialized[..cut]), SerializationProxyError::EndOfStream, "cut={cut}");

      let mut unknown = serialized;
      unknown[0] = input.choose(4, 255) as u8;
      assert_eq!(read(&unknown), SerializationProxyError::InvalidIdentity(unknown[0]));

      let length = i32::MIN + input.below(i32::MAX as usize) as i32;
      let negative = [&[input.below(2) as u8][..], &length.to_be_bytes()].concat();
      assert_eq!(read(&negative), SerializationProxyError::NegativeLength(length));

      let parts = input.choose(3, 9);
      let empty_parts = [&[2][..], &(parts as u32).to_be_bytes(), &vec![0; 4 * parts]].concat();
      assert_eq!(read(&empty_parts), SerializationProxyError::EmptyFirstPart, "parts={parts}");
    });
  }

  // The negative control of the two properties above: on the same generator,
  // each broken model below differs from the bytes under test.
  #[test]
  fn broken_models_of_the_serialized_bytes_are_told_apart() {
    let (mut one_identity, mut contiguous, mut little_endian) = (0, 0, 0);
    check("broken models of the serialized bytes are told apart", |input| {
      let a = input.byte_string();
      let serialized = a.value.to_serialized_bytes().unwrap();
      let len = a.len() as u32;
      // Writes every representation as a whole array.
      let whole = [&[1][..], &len.to_be_bytes(), a.bytes()].concat();
      one_identity += usize::from(shape_of(&a.model) == Shape::PartOfArray && serialized != whole);
      // Joins the fragments of a concatenation.
      contiguous += usize::from(a.model.pieces.len() > 1 && serialized != whole);
      // Writes the length with the low byte first.
      let swapped = [&[1][..], &len.to_le_bytes(), a.bytes()].concat();
      little_endian += usize::from(shape_of(&a.model) == Shape::WholeArray && serialized != swapped);
    });
    assert!(one_identity > 0, "no input tells one identity for every representation apart");
    assert!(contiguous > 0, "no input tells joined fragments apart");
    assert!(little_endian > 0, "no input tells a little-endian length apart");
  }

  // Properties 1, 3 and 4: `grouped` gives the chunks of the flat array, each
  // sharing the arrays, for every positive size, `usize::MAX` included.
  #[test]
  fn grouped_matches_chunks_and_shares_the_arrays() {
    check("grouped matches chunks and shares the arrays", |input| {
      let a = input.byte_string();
      let size = input.index(a.len()).max(1);
      let groups: Vec<ByteString> = a.value.grouped(positive(size)).collect();
      let expected_count = a.len().div_ceil(size);
      assert_eq!(groups.len(), expected_count, "size={size}");
      for (index, group) in groups.iter().enumerate() {
        let from = index * size;
        assert_matches_model(
          group,
          &a.model.slice(from, from.saturating_add(size)),
          &format!("group {index} of {size}"),
        );
      }
    });
  }

  // Property 1: `from_iterator` keeps the bytes in one compact array.
  #[test]
  fn from_iterator_builds_one_compact_array() {
    check("from_iterator builds one compact array", |input| {
      let a = input.byte_string();
      let built = ByteString::from_iterator(a.bytes().iter().copied());
      assert_eq!(content(&built), a.model.bytes);
      assert!(built.is_compact());
      assert_eq!(non_empty_slices(&built).len(), usize::from(!a.model.bytes.is_empty()));
    });
  }

  // Property 5: a string round-trips through UTF-8, and malformed UTF-8
  // decodes according to the UTF-8 replacement contract.
  #[test]
  fn decode_string_round_trips_and_replaces_malformed_input() {
    check("decode_string round-trips and replaces malformed input", |input| {
      let s = input.string();
      let encoded = ByteString::from_string(&s);
      assert_eq!(content(&encoded), s.as_bytes());
      assert_eq!(encoded.decode_string(), s);
      let a = input.byte_string();
      assert_eq!(a.value.decode_string(), reference_decode_utf8(a.bytes()), "{:02X?}", a.bytes());
    });
  }

  // The reference encoder against outputs it does not compute: the RFC 4648
  // section 10 vectors, and the output of Python's `base64.b64encode` for the
  // other inputs.
  #[test]
  fn reference_base64_matches_known_vectors() {
    let ascending: Vec<u8> = (0..=255).collect();
    let descending: Vec<u8> = (0..=255).rev().collect();
    let vectors: [(&[u8], &str); 18] = [
      (b"", ""),
      (b"f", "Zg=="),
      (b"fo", "Zm8="),
      (b"foo", "Zm9v"),
      (b"foob", "Zm9vYg=="),
      (b"fooba", "Zm9vYmE="),
      (b"foobar", "Zm9vYmFy"),
      (&[0x00], "AA=="),
      (&[0x00, 0x00], "AAA="),
      (&[0x00, 0x00, 0x00], "AAAA"),
      (&[0xFF], "/w=="),
      (&[0xFF, 0xFF], "//8="),
      (&[0xFF, 0xFF, 0xFF], "////"),
      (&[0xFB, 0xFF], "+/8="),
      (&[0xFF, 0xEF], "/+8="),
      (&[0x14, 0xFB, 0x9C, 0x03, 0xD9, 0x7E], "FPucA9l+"),
      (
        &ascending,
        concat!(
          "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0+P0BBQkNERUZH",
          "SElKS0xNTk9QUVJTVFVWV1hZWltcXV5fYGFiY2RlZmdoaWprbG1ub3BxcnN0dXZ3eHl6e3x9fn+AgYKDhIWGh4iJiouMjY6P",
          "kJGSk5SVlpeYmZqbnJ2en6ChoqOkpaanqKmqq6ytrq+wsbKztLW2t7i5uru8vb6/wMHCw8TFxsfIycrLzM3Oz9DR0tPU1dbX",
          "2Nna29zd3t/g4eLj5OXm5+jp6uvs7e7v8PHy8/T19vf4+fr7/P3+/w==",
        ),
      ),
      (
        &descending,
        concat!(
          "//79/Pv6+fj39vX08/Lx8O/u7ezr6uno5+bl5OPi4eDf3t3c29rZ2NfW1dTT0tHQz87NzMvKycjHxsXEw8LBwL++vby7urm4",
          "t7a1tLOysbCvrq2sq6qpqKempaSjoqGgn56dnJuamZiXlpWUk5KRkI+OjYyLiomIh4aFhIOCgYB/fn18e3p5eHd2dXRzcnFw",
          "b25tbGtqaWhnZmVkY2JhYF9eXVxbWllYV1ZVVFNSUVBPTk1MS0pJSEdGRURDQkFAPz49PDs6OTg3NjU0MzIxMC8uLSwrKiko",
          "JyYlJCMiISAfHh0cGxoZGBcWFRQTEhEQDw4NDAsKCQgHBgUEAwIBAA==",
        ),
      ),
    ];
    for (plain, encoded) in vectors {
      assert_eq!(String::from_utf8(reference_base64(plain)).unwrap(), encoded, "{plain:02X?}");
    }
  }

  // The reference decoder against known UTF-8 contract outputs.
  #[test]
  fn reference_decode_utf8_matches_known_contract_outputs() {
    let vectors: [(&[u8], &str); 8] = [
      (&[0xED, 0xA0, 0x80], "\u{FFFD}"),
      (&[b'a', 0xED, 0xBF, 0xBF, b'b'], "a\u{FFFD}b"),
      (&[0xED, 0xA0], "\u{FFFD}"),
      (&[0xED, 0xA0, b'A'], "\u{FFFD}A"),
      (&[0xE1, 0x80, 0xED, 0xA0, 0x80, 0x80], "\u{FFFD}\u{FFFD}\u{FFFD}"),
      (&[0xE0, 0x80, 0x80], "\u{FFFD}\u{FFFD}\u{FFFD}"),
      (&[0xF0, 0x9F, 0x98, b'A'], "\u{FFFD}A"),
      (&[0xED, 0x9F, 0xBF, 0xF0, 0x9F, 0x98, 0x80], "\u{D7FF}\u{1F600}"),
    ];
    for (bytes, decoded) in vectors {
      assert_eq!(reference_decode_utf8(bytes), decoded, "{bytes:02X?}");
    }
  }

  // Property 5: Base64 matches the reference encoder, round-trips with and
  // without padding, gives compact values, and rejects any byte outside the
  // alphabet and anything after the padding.
  #[test]
  fn base64_matches_the_reference_and_round_trips() {
    check("base64 matches the reference and round-trips", |input| {
      let a = input.byte_string();
      let reference = reference_base64(a.bytes());
      let encoded = a.value.encode_base64();
      assert_eq!(content(&encoded), reference);
      assert!(encoded.is_compact());
      let decoded = encoded.decode_base64().expect("the encoding decodes");
      assert_eq!(content(&decoded), a.model.bytes);
      assert!(decoded.is_compact());

      let unpadded: Vec<u8> = reference.iter().copied().filter(|&byte| byte != b'=').collect();
      assert_eq!(copy_of(&unpadded).decode_base64().map(|value| content(&value)), Some(a.model.bytes));

      const OUTSIDE: [u8; 12] = [b' ', b'\t', b'\r', b'\n', b'-', b'_', 0, b'*', b'.', 0x80, 0xC3, 0xFF];
      let mut corrupted = reference.clone();
      let at = input.choose(0, corrupted.len());
      corrupted.insert(at, OUTSIDE[input.below(OUTSIDE.len())]);
      assert_eq!(copy_of(&corrupted).decode_base64(), None, "{corrupted:?}");

      if reference.last() == Some(&b'=') {
        let mut trailing = reference;
        trailing.push(b'A');
        assert_eq!(copy_of(&trailing).decode_base64(), None, "{trailing:?}");
      }
    });
  }

  // Property 6: `Display` prints `ByteString(` and each byte as a signed
  // decimal, separated by `, `, and cuts after 100 bytes with
  // `... and [<rest>] more` (ByteString.scala L2683-L2689).
  #[test]
  fn display_matches_the_reference_format() {
    check("display matches the reference format", |input| {
      let len = input.choose(0, 250);
      let a = input.byte_string_of_len(len);
      assert_eq!(a.value.to_string(), reference_display(a.bytes()), "len={len}");
    });
  }

  // Fixed expected values of `decode_string`: every RFC 3629 / surrogate
  // contract vector matches both the function under test and the reference
  // decoder.
  #[test]
  fn decode_string_matches_utf8_contract_vectors() {
    let rows = utf8_contract_vectors();
    assert!(!rows.is_empty(), "contract vector list is empty");
    for &(bytes, expected) in rows {
      assert_eq!(copy_of(bytes).decode_string(), expected, "{bytes:02X?}");
      assert_eq!(reference_decode_utf8(bytes), expected, "the reference, {bytes:02X?}");
    }
  }

  // The same contract vectors, through fragments: every split of every vector
  // into one or two fragments, and every vector cut to a range, decode alike,
  // because `decode_string` flattens the bytes first.
  #[test]
  fn decode_string_does_not_depend_on_fragment_boundaries() {
    for &(bytes, expected) in utf8_contract_vectors() {
      for at in 0..=bytes.len() {
        let (left, right) = bytes.split_at(at);
        let value = copy_of(left).concat(&copy_of(right));
        assert_eq!(value.decode_string(), expected, "{bytes:02X?} split at {at}");
      }
      // Three fragments, with a cut unit (`0xED`, `0xA0`) between the
      // second and the third: the boundaries fall inside a character, and
      // beside a cut unit; the bytes are the same, so the string must be too.
      let (first, rest) = bytes.split_at(bytes.len() / 2);
      let value = copy_of(first).concat(&copy_of(b"\x41\xED\xA0")).concat(&copy_of(rest));
      let mut joined = bytes[..bytes.len() / 2].to_vec();
      joined.extend_from_slice(b"\x41\xED\xA0");
      joined.extend_from_slice(rest);
      assert_eq!(
        value.decode_string(),
        reference_decode_utf8(&joined),
        "{bytes:02X?} in three fragments, with a cut unit between them"
      );
      for from in 0..=bytes.len() {
        for until in from..=bytes.len() {
          let sliced = copy_of(bytes).slice(from, until);
          assert_eq!(
            sliced.decode_string(),
            copy_of(&bytes[from..until]).decode_string(),
            "{bytes:02X?} [{from}, {until})"
          );
        }
      }
    }
  }

  // Property 5, on inputs made of malformed UTF-8 units: the function under
  // test and the reference decoder agree across single-fragment and
  // multi-fragment representations.
  #[test]
  fn decode_string_replaces_generated_malformed_units_per_contract() {
    check_sized("decode_string replaces malformed units", 0x1905_ED5A_7C6A_1101, 4000, 400, |input| {
      let a = input.malformed_byte_string();
      assert_eq!(content(&a.value), a.bytes(), "the bytes of the sample");
      assert_eq!(a.value.decode_string(), reference_decode_utf8(a.bytes()), "{:02X?}", a.bytes());
      assert_eq!(copy_of(a.bytes()).decode_string(), a.value.decode_string(), "{:02X?} in one fragment", a.bytes());
    });
  }

  // The three-byte units of the surrogate exception, every second and third
  // byte: one U+FFFD for `0xED,0xA0..=0xBF` plus an optional continuation byte.
  #[test]
  fn decode_string_takes_the_ed_unit_of_every_second_and_third_byte() {
    for second in 0xA0_u8..=0xBF {
      for third in 0x00_u8..=0xFF {
        let unit = [0xED, second, third];
        // The bytes the rule says the unit takes: the two of the cut, or the
        // three of the surrogate, and one U+FFFD for them.
        let taken = if (0x80..=0xBF).contains(&third) { 3 } else { 2 };
        let mut expected = String::from("\u{FFFD}");
        expected.push_str(&reference_decode_utf8(&unit[taken..]));
        assert_eq!(copy_of(&unit).decode_string(), expected, "{unit:02X?}");
        // A fourth continuation byte is a unit of its own after the third.
        let four = [0xED, second, third, 0x80];
        assert_eq!(copy_of(&four).decode_string(), reference_decode_utf8(&four), "{four:02X?}");
      }
    }
  }

  // The scalars next to the surrogates are not malformed: `0xED,0x80..=0x9F`
  // is U+D000..=U+D7FF, and `0xEE,0x80,0x80` is U+E000, so the condition of
  // the exception (`0xA0..=0xBF`) is exactly the surrogates and no scalar.
  #[test]
  fn decode_string_keeps_the_scalars_next_to_the_surrogates() {
    for second in 0x80_u8..0xA0 {
      for third in 0x80_u8..=0xBF {
        let unit = [0xED, second, third];
        let code = 0xD000 + (u32::from(second - 0x80) << 6) + u32::from(third - 0x80);
        let expected = char::from_u32(code).expect("below U+D800");
        assert_eq!(copy_of(&unit).decode_string(), expected.to_string(), "{unit:02X?}");
      }
    }
    assert_eq!(copy_of(&[0xED, 0x9F, 0xBF]).decode_string(), "\u{D7FF}");
    assert_eq!(copy_of(&[0xEE, 0x80, 0x80]).decode_string(), "\u{E000}");
  }

  // Property 5, through fragments: strings cut at random places. Every
  // character that spans a boundary still decodes, and, since the bytes are
  // well formed, the result is the string the bytes encode.
  #[test]
  fn decode_string_restores_characters_cut_across_fragments() {
    check_with("decode_string restores characters cut across fragments", 0xC0DE_0190_5F5A_1101, |input| {
      let a = input.cut_string_byte_string();
      let decoded = a.value.decode_string();
      assert_eq!(decoded.as_bytes(), a.bytes(), "{:02X?}", a.bytes());
      assert_eq!(decoded, String::from_utf8(a.bytes().to_vec()).expect("well formed"), "{:02X?}", a.bytes());
    });
  }

  // Property 5, the empty value: `decode_string` of no bytes is `""`, as
  // Pekko returns before it reaches the decoder (`ByteString.scala` L208).
  #[test]
  fn decode_string_of_an_empty_value_is_empty() {
    for empty in [
      ByteString::from_string("").take(0),
      ByteString::from_string("abc").slice(1, 1),
      ByteString::from_string("abc").drop(3),
    ] {
      assert_eq!(empty.decode_string(), "");
    }
    assert_eq!(copy_of(&[]).decode_string(), "");
  }
}

mod fixed_cases {
  use std::hash::{DefaultHasher, Hash, Hasher};

  use super::{copy_of, shared, ByteString};

  fn sliced(bytes: &[u8]) -> ByteString {
    let mut padded = vec![0x7f; bytes.len() + 3];
    padded[2..2 + bytes.len()].copy_from_slice(bytes);
    ByteString::from_shared_range(padded.into(), 2, bytes.len())
  }

  fn whole(bytes: &[u8]) -> ByteString {
    ByteString::from_shared(shared(bytes))
  }

  fn join(parts: impl IntoIterator<Item = ByteString>) -> ByteString {
    parts.into_iter().fold(ByteString::empty(), |joined, part| joined.concat(&part))
  }

  fn join_slices<const N: usize>(parts: [&[u8]; N]) -> ByteString {
    join(parts.map(sliced))
  }

  // Negative counts and bounds in the original clamp to zero.
  fn check_counts(input: &ByteString, operation: fn(&ByteString, usize) -> ByteString, cases: &[(usize, &[u8])]) {
    for &(count, expected) in cases {
      assert_eq!(operation(input, count).to_vec(), expected, "input={input}, count={count}");
    }
  }

  fn check_drop(make: fn(&[u8]) -> ByteString) {
    check_counts(&make(b""), ByteString::drop, &[(0, b""), (1, b"")]);
    check_counts(&make(b"a"), ByteString::drop, &[(0, b"a"), (1, b""), (2, b"")]);
    check_counts(&make(b"abc"), ByteString::drop, &[(0, b"abc"), (1, b"bc"), (2, b"c"), (3, b""), (4, b"")]);
    let digits = make(b"0123456789");
    assert_eq!(digits.drop(1).take(2).to_vec(), b"12");
    assert_eq!(digits.drop(5).take(4).drop(1).take(2).to_vec(), b"67");
  }

  fn check_drop_right(make: fn(&[u8]) -> ByteString) {
    check_counts(&make(b""), ByteString::drop_right, &[(0, b""), (1, b"")]);
    check_counts(&make(b"a"), ByteString::drop_right, &[(0, b"a"), (1, b""), (2, b"")]);
    check_counts(&make(b"abc"), ByteString::drop_right, &[(0, b"abc"), (1, b"ab"), (2, b"a"), (3, b""), (4, b"")]);
    let digits = make(b"0123456789");
    assert_eq!(digits.drop_right(1).take(2).to_vec(), b"01");
    assert_eq!(digits.drop_right(5).take(4).drop(1).take(2).to_vec(), b"12");
  }

  fn check_copy_to_array(input: &ByteString, [a, b, c]: [u8; 3]) {
    for (start, len, expected) in [
      (0, 1, [a, 0, 0]),
      (1, 1, [0, a, 0]),
      (2, 1, [0, 0, a]),
      (3, 1, [0, 0, 0]),
      (0, 2, [a, b, 0]),
      (1, 2, [0, a, b]),
      (2, 2, [0, 0, a]),
      (3, 2, [0, 0, 0]),
      (0, 3, [a, b, c]),
      (1, 3, [0, a, b]),
      (2, 3, [0, 0, a]),
      (3, 3, [0, 0, 0]),
    ] {
      let mut dest = [0; 3];
      input.copy_to_array(&mut dest, start, len);
      assert_eq!(dest, expected, "start={start}, len={len}");
    }
  }

  // "ByteString1" must (L372)
  mod byte_string1 {
    use super::{check_copy_to_array, check_counts, check_drop, check_drop_right, shared, sliced, ByteString};

    // "drop" (L373)
    #[test]
    fn drops() {
      check_drop(sliced);
    }

    // "dropRight" (L390)
    #[test]
    fn drops_from_right() {
      check_drop_right(sliced);
    }

    // "take" (L407)
    #[test]
    fn takes() {
      check_counts(&sliced(b""), ByteString::take, &[(0, b""), (1, b"")]);
      assert_eq!(sliced(b"a").take(1).to_vec(), b"a");
      check_counts(&sliced(b"ab"), ByteString::take, &[(0, b""), (1, b"a"), (2, b"ab"), (3, b"ab")]);
      let digits = sliced(b"0123456789");
      assert_eq!(digits.take(3).drop(1).to_vec(), b"12");
      assert_eq!(digits.take(10).take(8).drop(3).take(5).to_vec(), b"34567");
    }

    // "copyToArray" (L420)
    #[test]
    fn copies_to_array() {
      let input = ByteString::from_shared_range(shared(&[1, 2, 3, 4, 5]), 1, 3);
      check_copy_to_array(&input, [2, 3, 4]);
    }
  }

  // "ByteString1C" must (L442)
  mod byte_string1c {
    use super::{check_copy_to_array, check_drop, check_drop_right, sliced, whole};

    // "drop" (L443)
    #[test]
    fn drops() {
      check_drop(whole);
    }

    // "dropRight" (L460)
    #[test]
    fn drops_from_right() {
      check_drop_right(whole);
    }

    // "take" (L477) uses ByteString1.fromString in the original.
    #[test]
    fn takes_after_dropping_from_a_slice() {
      let input = sliced(b"abcdefg");
      assert!(input.drop(1).take(0).is_empty());
      assert_eq!(input.drop(2).to_vec(), b"cdefg");
      assert_eq!(input.drop(2).take(1).to_vec(), b"c");
    }

    // "copyToArray" (L484)
    #[test]
    fn copies_to_array() {
      check_copy_to_array(&whole(&[1, 2, 3]), [1, 2, 3]);
    }
  }

  // "CompactByteString.apply(IterableOnce[Byte])" must (L506)
  mod compact_from_iterator {
    use std::{cell::Cell, collections::LinkedList, iter, slice};

    use super::ByteString;

    struct CountingBytes<'a> {
      bytes: &'a [u8],
      traversals: Cell<usize>,
    }

    impl<'a> IntoIterator for &CountingBytes<'a> {
      type Item = u8;
      type IntoIter = iter::Copied<slice::Iter<'a, u8>>;

      fn into_iter(self) -> Self::IntoIter {
        self.traversals.set(self.traversals.get() + 1);
        self.bytes.iter().copied()
      }
    }

    fn assert_empty(value: ByteString) {
      assert_eq!(value, ByteString::empty());
      assert!(value.is_empty());
      assert!(value.is_compact());
      assert_eq!(value.as_non_empty_byte_slices().count(), 0);
    }

    // "return empty for an empty collection" (L507)
    #[test]
    fn returns_empty_for_an_empty_collection() {
      assert_empty(ByteString::from_iterator([]));
      assert_empty(ByteString::from_iterator(LinkedList::new()));
      assert_empty(ByteString::from_iterator(iter::empty()));
    }

    // "return the correct bytes for a non-empty collection" (L512)
    #[test]
    fn returns_bytes_from_a_non_empty_collection() {
      assert_eq!(ByteString::from_iterator([1, 2, 3]).to_vec(), [1, 2, 3]);
      assert_eq!(ByteString::from_iterator(LinkedList::from([10, 20])).to_vec(), [10, 20]);
      assert_eq!(ByteString::from_iterator(iter::once(42)).to_vec(), [42]);
    }

    // "return a CompactByteString" (L517)
    #[test]
    fn returns_a_compact_value() {
      assert!(ByteString::from_iterator([1, 2]).is_compact());
    }

    // "traverse the iterator only once" (L520)
    #[test]
    fn obtains_the_iterator_once() {
      let input = CountingBytes { bytes: &[1, 2, 3], traversals: Cell::new(0) };
      let value = ByteString::from_iterator(&input);
      assert_eq!(input.traversals.get(), 1);
      assert_eq!(value.to_vec(), [1, 2, 3]);
    }

    // "traverse an empty single-use IterableOnce only once" (L532)
    #[test]
    fn obtains_the_empty_iterator_once() {
      let input = CountingBytes { bytes: &[], traversals: Cell::new(0) };
      let value = ByteString::from_iterator(&input);
      assert_eq!(input.traversals.get(), 1);
      assert_empty(value);
    }
  }

  // "ByteStrings" must (L545)
  mod byte_strings {
    use super::{check_copy_to_array, check_counts, copy_of, join, join_slices, sliced, whole, ByteString};

    // "drop" (L546)
    #[test]
    fn drops() {
      check_counts(&join_slices([b"", b""]), ByteString::drop, &[(0, b""), (1, b""), (usize::MAX, b"")]);
      for singleton in [join_slices([b"a", b""]), join_slices([b"", b"a"])] {
        check_counts(&singleton, ByteString::drop, &[(0, b"a"), (1, b""), (2, b""), (usize::MAX, b"")]);
      }
      check_counts(
        &join_slices([b"a", b"bc", b"def"]),
        ByteString::drop,
        &[
          (0, b"abcdef"),
          (1, b"bcdef"),
          (2, b"cdef"),
          (3, b"def"),
          (4, b"ef"),
          (5, b"f"),
          (6, b""),
          (7, b""),
          (usize::MAX, b""),
        ],
      );
      let digits = copy_of(b"0123456789");
      assert_eq!(digits.drop(5).take(2).to_vec(), b"56");
      assert_eq!(digits.drop(5).drop(3).take(1).to_vec(), b"8");
      assert_eq!(whole(b"a").concat(&sliced(b"bc")).drop(2).to_vec(), b"c");
    }

    // "dropRight" (L588)
    #[test]
    fn drops_from_right() {
      check_counts(&join_slices([b"", b""]), ByteString::drop_right, &[(0, b""), (1, b""), (usize::MAX, b"")]);
      for singleton in [join_slices([b"a", b""]), join_slices([b"", b"a"])] {
        check_counts(&singleton, ByteString::drop_right, &[(0, b"a"), (1, b""), (2, b""), (usize::MAX, b"")]);
      }
      check_counts(
        &join_slices([b"a", b"bc", b"def"]),
        ByteString::drop_right,
        &[
          (0, b"abcdef"),
          (1, b"abcde"),
          (2, b"abcd"),
          (3, b"abc"),
          (4, b"ab"),
          (5, b"a"),
          (6, b""),
          (7, b""),
          (usize::MAX, b""),
        ],
      );
      let digits = copy_of(b"0123456789");
      assert_eq!(digits.drop_right(5).take(2).to_vec(), b"01");
      assert_eq!(digits.drop_right(5).drop(3).take(1).to_vec(), b"3");
      assert_eq!(whole(b"a").concat(&sliced(b"bc")).drop_right(2).to_vec(), b"a");
    }

    fn check_slices(input: &ByteString, cases: &[(usize, usize, &[u8])]) {
      for &(from, until, expected) in cases {
        assert_eq!(input.slice(from, until).to_vec(), expected, "input={input}, from={from}, until={until}");
      }
    }

    // "slice" (L634)
    #[test]
    fn slices() {
      assert!(join_slices([b"", b"a"]).slice(1, 1).is_empty());
      check_slices(&join_slices([b"a", b""]), &[(0, 10, b"a"), (0, 0, b""), (0, 1, b"a"), (1, 10, b""), (1, 0, b"")]);
      check_slices(
        &join_slices([b"ab", b"cd"]),
        &[
          (2, 2, b""),
          (2, 3, b"c"),
          (2, 4, b"cd"),
          (3, 4, b"d"),
          (0, 10, b"abcd"),
          (0, 0, b""),
          (0, 4, b"abcd"),
          (1, 0, b""),
          (4, 0, b""),
        ],
      );
      check_slices(&sliced(b"cd"), &[(100, 10, b""), (100, 1000, b""), (0, 0, b""), (0, 1, b"c")]);
      assert!(sliced(b"abcd").slice(1, 0).is_empty());
    }

    // "take" (L683)
    #[test]
    fn takes() {
      check_counts(&ByteString::empty(), ByteString::take, &[(0, b""), (1, b"")]);
      let input = join_slices([b"a", b"bc"]);
      assert!(input.drop(1).take(0).is_empty());
      assert_eq!(input.concat(&sliced(b"defg")).drop(2).to_vec(), b"cdefg");
      assert_eq!(input.drop(2).take(1).to_vec(), b"c");
      assert_eq!(input.take(100).to_vec(), b"abc");
      assert_eq!(input.drop(1).take(100).to_vec(), b"bc");
    }

    // "copyToArray" (L1216)
    #[test]
    fn copies_to_array() {
      let input = join([copy_of(&[1, 2]), copy_of(&[3]), copy_of(&[4])]);
      check_copy_to_array(&input, [1, 2, 3]);
    }
  }

  // "ByteString equality" must (L1926)
  mod equality {
    use std::collections::HashSet;

    use super::{copy_of, hash_of, hash_of_bytes, join, sliced, whole, ByteString};

    const SIZES: [usize; 17] = [0, 1, 2, 3, 7, 8, 9, 15, 16, 17, 31, 32, 33, 64, 127, 128, 1000];

    fn sample(size: usize) -> Vec<u8> {
      (0..size).map(|index| ((index * 31 + 7) % 251) as u8).collect()
    }

    fn representations(bytes: &[u8]) -> Vec<(&'static str, ByteString)> {
      let full = whole(bytes);
      let mut values = vec![("compact", full.compact()), ("whole", full)];
      if !bytes.is_empty() {
        values.push(("sliced", sliced(bytes)));
        values.push(("per-byte rope", join(bytes.chunks(1).map(copy_of))));
      }
      if bytes.len() >= 2 {
        values.push(("two fragments", join([copy_of(&bytes[..1]), copy_of(&bytes[1..])])));
      }
      if bytes.len() >= 4 {
        let quarter = bytes.len() / 4;
        let quarters =
          [&bytes[..quarter], &bytes[quarter..2 * quarter], &bytes[2 * quarter..3 * quarter], &bytes[3 * quarter..]];
        values.push(("four fragments", join(quarters.map(copy_of))));
        values.push(("uneven fragments", join([copy_of(&bytes[..1]), copy_of(&bytes[1..3]), copy_of(&bytes[3..])])));
      }
      values
    }

    fn check_equality(left: &[(&str, ByteString)], right: &[(&str, ByteString)], expected: bool) {
      for (left_name, left) in left {
        for (right_name, right) in right {
          assert_eq!(
            (left == right, right == left),
            (expected, expected),
            "size {} {left_name} vs size {} {right_name}",
            left.len(),
            right.len(),
          );
        }
      }
    }

    // "hold between all internal representations of the same content" (L1954)
    #[test]
    fn holds_between_all_representations_of_the_same_content() {
      for size in SIZES {
        let bytes = sample(size);
        check_equality(&representations(&bytes), &representations(&bytes), true);
      }
    }

    fn check_changed_byte(index: fn(usize) -> usize) {
      for size in SIZES.into_iter().filter(|&size| size > 0) {
        let bytes = sample(size);
        let mut changed = bytes.clone();
        changed[index(size)] ^= 0xff;
        check_equality(&representations(&bytes), &representations(&changed), false);
      }
    }

    // "distinguish content that differs in the first byte" (L1977)
    #[test]
    fn distinguishes_content_that_differs_in_the_first_byte() {
      check_changed_byte(|_| 0);
    }

    // "distinguish content that differs in the last byte" (L1992)
    #[test]
    fn distinguishes_content_that_differs_in_the_last_byte() {
      check_changed_byte(|size| size - 1);
    }

    // "distinguish content of different lengths" (L2006)
    #[test]
    fn distinguishes_content_of_different_lengths() {
      for size in SIZES {
        let bytes = sample(size);
        let mut longer = bytes.clone();
        longer.push(1);
        check_equality(&representations(&bytes), &[("whole", whole(&longer))], false);
      }
    }

    // "not consider a ByteString equal to a non-Seq value" (L2030). Equality
    // only takes another `ByteString`, so the original's `String` and `Int`
    // have no counterpart; its `null` is `None`.
    #[test]
    fn does_not_consider_a_byte_string_equal_to_a_non_seq_value() {
      let bs = copy_of(&sample(8));
      assert_ne!(Some(bs.clone()), None);
      assert_ne!(None, Some(bs));
    }

    // "hold against other Seq[Byte] implementations" (L2017). `Vector` is
    // `Vec<u8>` and `List` is `[u8]`. Pekko's hash code agrees with the
    // `Vector`'s; here the `Hash` value agrees with the `Vec<u8>`'s.
    #[test]
    fn holds_against_other_seq_byte_implementations() {
      for size in SIZES {
        let bytes = sample(size);
        for (name, bs) in representations(&bytes) {
          assert!(bs == bytes, "size {size}, {name}");
          assert!(bytes == bs, "size {size}, {name}");
          assert!(bs == bytes[..], "size {size}, {name}");
          assert!(bytes[..] == bs, "size {size}, {name}");
          assert_eq!(hash_of(&bs), hash_of_bytes(&bytes), "size {size}, {name}");
        }
      }
    }

    // "agree with hashCode for all internal representations" (L1966)
    #[test]
    fn agrees_with_hash_code_for_all_internal_representations() {
      for size in SIZES {
        let bytes = sample(size);
        for (left_name, left) in representations(&bytes) {
          for (right_name, right) in representations(&bytes) {
            assert_eq!(hash_of(&left), hash_of(&right), "size {size}, {left_name} vs {right_name}");
          }
        }
      }
    }

    // "let equal ByteStrings of different representations share a Set entry" (L2037)
    #[test]
    fn lets_equal_byte_strings_of_different_representations_share_a_set_entry() {
      for size in SIZES.into_iter().filter(|&size| size > 0) {
        let set: HashSet<ByteString> = representations(&sample(size)).into_iter().map(|(_, value)| value).collect();
        assert_eq!(set.len(), 1, "size {size}");
      }
    }
  }

  // Original: `hashCode`, here the value of `Hash` under `DefaultHasher`.
  fn hash_of(value: &ByteString) -> u64 {
    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
  }

  fn hash_of_bytes(value: &Vec<u8>) -> u64 {
    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
  }

  // ByteString1(array): the range over the whole array.
  fn ranged(bytes: &[u8]) -> ByteString {
    ByteString::from_shared_range(shared(bytes), 0, bytes.len())
  }

  // Original: `makeMultiByteStringsSample()` (L3915).
  fn multi_byte_strings_sample() -> ByteString {
    join([&[0xff][..], &[0, 1, 2, 3], &[4, 5], &[6, 7, 8, 9], &[10], &[11, 12, 13, 14, 15, 16], &[0xff]].map(ranged))
  }

  // Original: `makeMultiByteStringsWithEmptyComponents()` (L3928).
  fn multi_byte_strings_with_empty_components() -> ByteString {
    join([ranged(&[]), multi_byte_strings_sample(), ranged(&[])])
  }

  // Each `(elem, from, expected)` is `index_of_from(elem, from)`. The
  // original's `from` of `-1` is `0`: a negative start searches from the
  // beginning.
  fn check_index_of_from(input: &ByteString, cases: &[(u8, usize, Option<usize>)]) {
    for &(elem, from, expected) in cases {
      assert_eq!(input.index_of_from(elem, from), expected, "input={input}, elem={elem}, from={from}");
    }
  }

  fn check_index_of(input: &ByteString, cases: &[(u8, Option<usize>)]) {
    for &(elem, expected) in cases {
      assert_eq!(input.index_of(elem), expected, "input={input}, elem={elem}");
    }
  }

  // "ByteStrings" must (L545), the searches of the public API.
  mod byte_strings_search {
    use std::thread;
    use std::{sync::mpsc, time::Duration};

    use fraktor_testkit::test_kit_extension::TestTimeFactor;

    use super::{
      check_index_of, check_index_of_from, copy_of, hash_of, join, multi_byte_strings_sample,
      multi_byte_strings_with_empty_components, ranged, shared, sliced, whole, ByteString,
    };

    fn abc_efg() -> ByteString {
      join([sliced(b"abc"), sliced(b"efg")])
    }

    fn check_abc_efg_index_of(input: &ByteString) {
      check_index_of(
        input,
        &[(b'a', Some(0)), (b'c', Some(2)), (b'd', None), (b'e', Some(3)), (b'f', Some(4)), (b'g', Some(5))],
      );
    }

    // "indexOf" (L697)
    #[test]
    fn index_of() {
      check_index_of(&ByteString::empty(), &[(5, None)]);
      check_index_of(&sliced(b"abc"), &[(b'a', Some(0)), (b'b', Some(1)), (b'c', Some(2)), (b'd', None)]);
      let byte_strings = abc_efg();
      check_abc_efg_index_of(&byte_strings);
      check_abc_efg_index_of(&byte_strings.compact());
      check_index_of(&sliced(b"abcdefghijklmnopqrstuvwxyz"), &[(b'm', Some(12)), (b'z', Some(25)), (b'a', Some(0))]);
    }

    fn check_index_of_from_common(byte_string2: &ByteString) {
      check_index_of_from(&ByteString::empty(), &[(5, 0, None), (5, 0, None), (5, 1, None)]);
      check_index_of_from(
        &sliced(b"abc"),
        &[
          (b'd', 0, None),
          (b'd', 0, None),
          (b'd', 1, None),
          (b'd', 4, None),
          (b'a', 0, Some(0)),
          (b'a', 0, Some(0)),
          (b'a', 1, None),
        ],
      );
      check_index_of_from(
        byte_string2,
        &[
          (b'x', 0, None),
          (b'x', 0, None),
          (b'x', 1, None),
          (b'x', 4, None),
          (b'a', 0, Some(0)),
          (b'a', 0, Some(0)),
          (b'a', 1, None),
        ],
      );
      let byte_strings = abc_efg();
      let expected = [
        (b'c', 0, Some(2)),
        (b'c', 0, Some(2)),
        (b'c', 2, Some(2)),
        (b'c', 3, None),
        (b'e', 0, Some(3)),
        (b'e', 0, Some(3)),
        (b'e', 1, Some(3)),
        (b'e', 4, None),
        (b'e', 6, None),
        (b'g', 0, Some(5)),
        (b'g', 0, Some(5)),
        (b'g', 1, Some(5)),
        (b'g', 4, Some(5)),
        (b'g', 5, Some(5)),
        (b'g', 6, None),
      ];
      check_index_of_from(&byte_strings, &expected);
      check_index_of_from(&byte_strings.compact(), &expected);
      check_index_of_from(
        &sliced(b"abcdefghijklmnopqrstuvwxyz"),
        &[(b'm', 2, Some(12)), (b'z', 2, Some(25)), (b'a', 2, None)],
      );
    }

    // "indexOf from offset" (L754)
    #[test]
    fn index_of_from_offset() {
      check_index_of_from_common(&ByteString::from_shared_range(shared(b"xyzabc"), 3, 3));
    }

    // "indexOf (specialized)" (L1002)
    #[test]
    fn index_of_specialized() {
      check_index_of(&ByteString::empty(), &[(5, None)]);
      check_index_of(&sliced(b"abc"), &[(b'a', Some(0)), (b'b', Some(1)), (b'c', Some(2)), (b'd', None)]);
      let byte_string2 = ByteString::from_shared_range(shared(b"xyzabc"), 3, 2);
      check_index_of(&byte_string2, &[(b'x', None), (b'a', Some(0)), (b'b', Some(1)), (b'c', None), (b'd', None)]);
      let byte_strings = abc_efg();
      check_abc_efg_index_of(&byte_strings);
      check_abc_efg_index_of(&byte_strings.compact());
      let concat_expected = [(0xff, Some(0)), (16, Some(17)), (0xfe, None)];
      check_index_of(&multi_byte_strings_sample(), &concat_expected);
      check_index_of(&multi_byte_strings_with_empty_components(), &concat_expected);
    }

    // "indexOf (specialized) from offset" (L1044)
    #[test]
    fn index_of_specialized_from_offset() {
      check_index_of_from_common(&ByteString::from_shared_range(shared(b"xyzabc"), 3, 2));
      check_index_of_from(&multi_byte_strings_sample(), &[(0xff, 0, Some(0)), (0xff, 17, Some(18)), (0xfe, 17, None)]);
    }

    fn check_contains() {
      assert!(!ByteString::empty().contains(5));
      let byte_string1 = sliced(b"abc");
      assert!(byte_string1.contains(b'a'));
      assert!(byte_string1.contains(b'c'));
      assert!(!byte_string1.contains(b'd'));
      let byte_string2 = byte_string1.concat(&sliced(b"def"));
      for elem in *b"acdf" {
        assert!(byte_string2.contains(elem), "{elem}");
      }
      assert!(!byte_string1.contains(b'z'));
    }

    // "contains" (L1115)
    #[test]
    fn contains() {
      check_contains();
    }

    // "contains (specialized)" (L1128)
    #[test]
    fn contains_specialized() {
      check_contains();
    }

    fn abb_efg() -> ByteString {
      join([sliced(b"abb"), sliced(b"efg")])
    }

    // "lastIndexOf" (L726)
    #[test]
    fn last_index_of() {
      assert_eq!(ByteString::empty().index_of(5), None);
      let byte_string1 = sliced(b"abb");
      assert_eq!(byte_string1.last_index_of(b'a'), Some(0));
      assert_eq!(byte_string1.last_index_of(b'b'), Some(2));
      assert_eq!(byte_string1.last_index_of(b'd'), None);
      let byte_strings = abb_efg();
      for input in [&byte_strings, &byte_strings.compact()] {
        for (elem, expected) in
          [(b'a', Some(0)), (b'b', Some(2)), (b'd', None), (b'e', Some(3)), (b'f', Some(4)), (b'g', Some(5))]
        {
          assert_eq!(input.last_index_of(elem), expected, "{input} {elem}");
        }
      }
      let long = sliced(b"abcdefghijklmnopqrstuvwxyz");
      assert_eq!(long.last_index_of(b'm'), Some(12));
      assert_eq!(long.last_index_of(b'z'), Some(25));
      assert_eq!(long.last_index_of(b'a'), Some(0));
    }

    // "lastIndexOf from offset" (L820). The original's `end` of `-1` has no
    // `usize`; the `compile_fail` example on `last_index_of_from` stands in for it.
    #[test]
    fn last_index_of_from_offset() {
      for end in [0, 1] {
        assert_eq!(ByteString::empty().last_index_of_from(5, end), None);
      }
      let byte_string1 = sliced(b"abb");
      let byte_string2 = ByteString::from_shared_range(shared(b"xyzabb"), 3, 3);
      for (input, absent) in [(&byte_string1, b'd'), (&byte_string2, b'x')] {
        for end in [4, 3, 1, 0] {
          assert_eq!(input.last_index_of_from(absent, end), None);
        }
        assert_eq!(input.last_index_of_from(b'a', 0), Some(0));
        assert_eq!(input.last_index_of_from(b'a', 1), Some(0));
        assert_eq!(input.last_index_of_from(b'b', 2), Some(2));
        assert_eq!(input.last_index_of_from(b'b', 1), Some(1));
        assert_eq!(input.last_index_of_from(b'b', 0), None);
      }
      let byte_strings = abb_efg();
      for input in [&byte_strings, &byte_strings.compact()] {
        for (elem, end, expected) in [
          (b'e', 6, Some(3)),
          (b'e', 4, Some(3)),
          (b'e', 1, None),
          (b'e', 0, None),
          (b'b', 6, Some(2)),
          (b'b', 4, Some(2)),
          (b'b', 1, Some(1)),
          (b'b', 0, None),
        ] {
          assert_eq!(input.last_index_of_from(elem, end), expected, "{input} {elem} {end}");
        }
      }
      let concat0 = join([sliced(b"ab"), sliced(b"dd")]);
      assert_eq!(concat0.last_index_of_from(b'd', 2), Some(2));
      assert_eq!(concat0.last_index_of_from(b'd', 3), Some(3));
      // end larger than length - 1 should be clamped to the last valid index
      let bs5 = sliced(b"abcde");
      assert_eq!(bs5.last_index_of_from(b'e', 100), Some(4));
      assert_eq!(bs5.last_index_of_from(b'a', 100), Some(0));
      assert_eq!(bs5.last_index_of_from(b'z', 100), None);
    }

    // "lastIndexOf (specialized)" (L885). The original's `end` of `-1` has no
    // `usize`; the `compile_fail` example on `last_index_of_from` stands in for it.
    #[test]
    fn last_index_of_specialized() {
      assert_eq!(ByteString::empty().last_index_of(5), None);
      assert_eq!(ByteString::empty().last_index_of_from(5, 0), None);
      assert_eq!(ByteString::empty().last_index_of_from(5, 1), None);
      let byte_string1 = sliced(b"abb");
      assert_eq!(byte_string1.last_index_of(b'd'), None);
      for end in [4, 1, 0] {
        assert_eq!(byte_string1.last_index_of_from(b'd', end), None);
      }
      assert_eq!(byte_string1.last_index_of(b'a'), Some(0));
      assert_eq!(byte_string1.last_index_of_from(b'a', 0), Some(0));
      assert_eq!(byte_string1.last_index_of_from(b'a', 1), Some(0));
      assert_eq!(byte_string1.last_index_of(b'b'), Some(2));
      assert_eq!(byte_string1.last_index_of_from(b'b', 2), Some(2));
      assert_eq!(byte_string1.last_index_of_from(b'b', 1), Some(1));
      assert_eq!(byte_string1.last_index_of_from(b'b', 0), None);
      let byte_strings = abb_efg();
      for input in [&byte_strings, &byte_strings.compact()] {
        assert_eq!(input.last_index_of(b'e'), Some(3));
        assert_eq!(input.last_index_of(b'b'), Some(2));
        for (elem, end, expected) in [
          (b'e', 6, Some(3)),
          (b'e', 4, Some(3)),
          (b'e', 1, None),
          (b'e', 0, None),
          (b'b', 6, Some(2)),
          (b'b', 4, Some(2)),
          (b'b', 1, Some(1)),
          (b'b', 0, None),
        ] {
          assert_eq!(input.last_index_of_from(elem, end), expected, "{input} {elem} {end}");
        }
      }
      assert_eq!(sliced(b"xxabcdefghijk").drop(2).last_index_of(b'k'), Some(10));
      assert_eq!(copy_of(&[0, 1, 0, 1]).last_index_of(0), Some(2));
      assert_eq!(copy_of(&[0xff, 0, 0xff]).last_index_of(0xff), Some(2));
      let concat0 = multi_byte_strings_sample();
      assert_eq!(concat0.last_index_of(0xff), Some(18));
      assert_eq!(concat0.last_index_of_from(0xff, 18), Some(18));
      assert_eq!(concat0.last_index_of_from(0xff, 17), Some(0));
      assert_eq!(concat0.last_index_of(0xfe), None);
      let single = ranged(b"x");
      assert_eq!(single.last_index_of(b'x'), Some(0));
      assert_eq!(single.last_index_of(b'y'), None);
      let len7 = sliced(b"abcdefg");
      for (elem, expected) in [(b'g', Some(6)), (b'a', Some(0)), (b'd', Some(3)), (b'z', None)] {
        assert_eq!(len7.last_index_of(elem), expected);
      }
      let len8 = sliced(b"abcdefgh");
      for (elem, expected) in [(b'h', Some(7)), (b'a', Some(0)), (b'd', Some(3)), (b'z', None)] {
        assert_eq!(len8.last_index_of(elem), expected);
      }
      let len9 = sliced(b"abcdefghi");
      for (elem, expected) in [(b'i', Some(8)), (b'a', Some(0)), (b'h', Some(7)), (b'z', None)] {
        assert_eq!(len9.last_index_of(elem), expected);
      }
      let len16 = sliced(b"abcdefghijklmnop");
      for (elem, expected) in [(b'p', Some(15)), (b'a', Some(0)), (b'h', Some(7)), (b'i', Some(8))] {
        assert_eq!(len16.last_index_of(elem), expected);
      }
      let all_same = copy_of(&[7; 9]);
      assert_eq!(all_same.last_index_of(7), Some(8));
      assert_eq!(all_same.last_index_of_from(7, 5), Some(5));
      assert_eq!(all_same.last_index_of_from(7, 0), Some(0));
      let sliced_long = sliced(b"xxabcdefghijk").drop(2);
      assert_eq!(sliced_long.last_index_of(b'a'), Some(0));
      assert_eq!(sliced_long.last_index_of(b'h'), Some(7));
      let long1 = sliced(b"abcdefghijklmnop");
      assert_eq!(long1.last_index_of(b'a'), Some(0));
      assert_eq!(long1.last_index_of(b'p'), Some(15));
      assert_eq!(long1.last_index_of_from(b'h', 7), Some(7));
      assert_eq!(long1.last_index_of_from(b'h', 6), None);
      assert_eq!(multi_byte_strings_with_empty_components().last_index_of(16), Some(17));
    }

    // "indexOf from/to" (L1141). A `from` or `to` of `-1` is `0`.
    #[test]
    fn index_of_from_to() {
      assert_eq!(ByteString::empty().index_of_range(5, 0, 10), None);
      assert_eq!(ByteString::empty().index_of_range(5, 0, 1), None);
      assert_eq!(ByteString::empty().index_of_range(5, 1, 0), None);
      let byte_string1 = sliced(b"abc");
      assert_eq!(byte_string1.index_of_range(b'd', 0, 1), None);
      assert_eq!(byte_string1.index_of_range(b'a', 0, 1), Some(0));
      assert_eq!(byte_string1.index_of_range(b'a', 0, 0), None);
      assert_eq!(byte_string1.index_of_range(b'a', 1, 2), None);
      let byte_string2 = ByteString::from_shared_range(shared(b"xyzabc"), 3, 2);
      assert_eq!(byte_string2.index_of_range(b'x', 0, 3), None);
      assert_eq!(byte_string2.index_of_range(b'a', 0, 1), Some(0));
      assert_eq!(byte_string2.index_of_range(b'a', 0, 0), None);
      assert_eq!(byte_string2.index_of_range(b'a', 1, 2), None);
      let byte_strings = join([sliced(b"abc"), sliced(b"efg")]);
      for input in [&byte_strings, &byte_strings.compact()] {
        for (elem, from, to, expected) in [
          (b'c', 0, 6, Some(2)),
          (b'c', 2, 3, Some(2)),
          (b'c', 2, 2, None),
          (b'c', 3, 4, None),
          (b'e', 0, 6, Some(3)),
          (b'e', 0, 4, Some(3)),
          (b'e', 1, 4, Some(3)),
          (b'e', 4, 5, None),
          (b'g', 0, 6, Some(5)),
          (b'g', 0, 5, None),
        ] {
          assert_eq!(input.index_of_range(elem, from, to), expected, "{input} {elem} {from} {to}");
        }
      }
      let long = sliced(b"abcdefghijklmnopqrstuvwxyz");
      assert_eq!(long.index_of_range(b'm', 2, 24), Some(12));
      assert_eq!(long.index_of_range(b'z', 2, 26), Some(25));
      assert_eq!(long.index_of_range(b'z', 2, 24), None);
      assert_eq!(long.index_of_range(b'a', 2, 24), None);
      let bs_compact = sliced(b"abcdefghijklmnopqrstuvwxyz").compact();
      let bs1 = ByteString::from_shared_range(shared(b"xyzabcdefghijklmnopqrstuvwxyz"), 3, 26);
      for input in [&bs_compact, &bs1] {
        for (elem, from, to, expected) in [
          (b'a', 0, 5, Some(0)),
          (b'e', 0, 5, Some(4)),
          (b'f', 0, 5, None),
          (b'z', 0, 5, None),
          (b'c', 2, 5, Some(2)),
          (b'a', 2, 5, None),
        ] {
          assert_eq!(input.index_of_range(elem, from, to), expected, "{input} {elem} {from} {to}");
        }
      }
    }

    // "containsSlice" (L1238)
    #[test]
    fn contains_slice() {
      let long = sliced(b"abcdefghijklmnopqrstuvwxyz");
      let byte_strings = join([long.clone(), long.clone()]);
      assert!(long.contains_slice(b"xyz"));
      assert!(!long.contains_slice(b"xyzabc"));
      assert!(!long.contains_slice(b"12345"));
      assert!(byte_strings.contains_slice(b"xyz"));
      assert!(byte_strings.contains_slice(b"xyzabc"));
      assert!(!byte_strings.contains_slice(b"12345"));
    }

    // The part that "indexOfSlice" (L1252) and "indexOfSlice (specialized)" (L1301)
    // share. A `from` of `-1` is `0`.
    fn check_index_of_slice_common() {
      let long = sliced(b"abcdefghijklmnopqrstuvwxyz");
      let byte_strings = join([long.clone(), long.clone()]);
      assert_eq!(long.index_of_slice(b"xyz"), Some(23));
      assert_eq!(long.index_of_slice(b"xyzabc"), None);
      assert_eq!(long.index_of_slice(b"12345"), None);
      assert_eq!(long.index_of_slice(b"p"), Some(15));
      assert_eq!(byte_strings.index_of_slice(b"xyz"), Some(23));
      assert_eq!(byte_strings.index_of_slice(b"xyzabc"), Some(23));
      assert_eq!(byte_strings.index_of_slice(b"12345"), None);
      assert_eq!(byte_strings.index_of_slice(b"p"), Some(15));
      assert_eq!(byte_strings.index_of_slice_from(b"p", 16), Some(41));
      let xxyz = sliced(b"xxyz");
      assert_eq!(xxyz.index_of_slice(b"xyz"), Some(1));
      assert_eq!(xxyz.index_of_slice_from(b"xyz", 0), Some(1));
      assert_eq!(xxyz.index_of_slice_from(b"xyz", 2), None);
      assert_eq!(xxyz.index_of_slice(b""), Some(0));
      assert_eq!(xxyz.index_of_slice_from(b"", 0), Some(0));
      assert_eq!(xxyz.index_of_slice_from(b"", 1), Some(1));
      // empty slice at from == length: should return length
      assert_eq!(xxyz.index_of_slice_from(b"", 4), Some(4));
      // empty slice at from > length: should return -1
      assert_eq!(xxyz.index_of_slice_from(b"", 5), None);
      assert_eq!(ByteString::empty().index_of_slice(b""), Some(0));
      assert_eq!(ByteString::empty().index_of_slice(b"a"), None);
      assert_eq!(sliced(b"abc").index_of_slice(b"abc"), Some(0));
      assert_eq!(sliced(b"ab").index_of_slice(b"abc"), None);
      assert_eq!(join([sliced(b"ab"), sliced(b"cd")]).index_of_slice(b"bc"), Some(1));
      assert_eq!(sliced(b"aabc").index_of_slice(b"ab"), Some(1));
    }

    // "indexOfSlice" (L1252)
    #[test]
    fn index_of_slice() {
      check_index_of_slice_common();
    }

    // "indexOfSlice (specialized)" (L1301)
    #[test]
    fn index_of_slice_specialized() {
      check_index_of_slice_common();
      let with_offset = ByteString::from_shared_range(shared(b"abcdefghijklmnopqrstuvwxyz"), 2, 24);
      assert_eq!(with_offset.index_of_slice(b"xyz"), Some(21));
      let concat0 = multi_byte_strings_with_empty_components();
      assert_eq!(concat0.index_of_slice(&[15, 16]), Some(16));
      assert_eq!(concat0.index_of_slice(&[16, 15]), None);
    }

    // The part that "lastIndexOfSlice" (L1357) and "lastIndexOfSlice (specialized)"
    // (L1409) share.
    fn check_last_index_of_slice_common() {
      let long = sliced(b"abcdefghijklmnopqrstuvwxyz");
      let byte_strings = join([long.clone(), long.clone()]);
      assert_eq!(long.last_index_of_slice(b"xyz"), Some(23));
      assert_eq!(long.last_index_of_slice(b"xyzabc"), None);
      assert_eq!(long.last_index_of_slice(b"12345"), None);
      assert_eq!(long.last_index_of_slice(b"p"), Some(15));
      assert_eq!(byte_strings.last_index_of_slice(b"xyz"), Some(49));
      assert_eq!(byte_strings.last_index_of_slice(b"xyzabc"), Some(23));
      assert_eq!(byte_strings.last_index_of_slice(b"12345"), None);
      assert_eq!(byte_strings.last_index_of_slice(b"p"), Some(41));
      assert_eq!(byte_strings.last_index_of_slice_from(b"p", 40), Some(15));
      let xxyz = sliced(b"xxyz");
      assert_eq!(xxyz.last_index_of_slice(b"xyz"), Some(1));
      assert_eq!(xxyz.last_index_of_slice_from(b"xyz", 10), Some(1));
      assert_eq!(xxyz.last_index_of_slice_from(b"xyz", 0), None);
      assert_eq!(xxyz.last_index_of_slice_from(b"xyz", 2), Some(1));
      assert_eq!(xxyz.last_index_of_slice(b""), Some(4));
      assert_eq!(xxyz.last_index_of_slice_from(b"", 2), Some(2));
      assert_eq!(sliced(b"xyzx").last_index_of_slice(b"xyz"), Some(0));
      assert_eq!(ByteString::empty().last_index_of_slice(b""), Some(0));
      assert_eq!(ByteString::empty().last_index_of_slice(b"a"), None);
      assert_eq!(sliced(b"abc").last_index_of_slice(b"abc"), Some(0));
      assert_eq!(sliced(b"ab").last_index_of_slice(b"abc"), None);
      // The original's `end` of `-1` has no `usize`; the `compile_fail` example
      // on `last_index_of_slice_from` stands in for it.
      assert_eq!(sliced(b"abb").last_index_of_slice(b"ab"), Some(0));
      assert_eq!(sliced(b"aaaa").last_index_of_slice(b"aa"), Some(2));
      assert_eq!(join([sliced(b"ab"), sliced(b"cd")]).last_index_of_slice(b"bc"), Some(1));
    }

    // "lastIndexOfSlice" (L1357)
    #[test]
    fn last_index_of_slice() {
      check_last_index_of_slice_common();
    }

    // "lastIndexOfSlice (specialized)" (L1409)
    #[test]
    fn last_index_of_slice_specialized() {
      check_last_index_of_slice_common();
      let with_offset = ByteString::from_shared_range(shared(b"abcdefghijklmnopqrstuvwxyz"), 2, 24);
      assert_eq!(with_offset.last_index_of_slice(b"xyz"), Some(21));
      let concat0 = multi_byte_strings_sample();
      assert_eq!(concat0.last_index_of_slice(&[16, 0xff]), Some(17));
      assert_eq!(concat0.last_index_of_slice(&[16, 0xfe]), None);
      let concat1 = multi_byte_strings_with_empty_components();
      assert_eq!(concat1.last_index_of_slice(&[15, 16]), Some(16));
      assert_eq!(concat1.last_index_of_slice(&[16, 15]), None);
    }

    fn check_starts_with_common() {
      let long = sliced(b"abcdefghijklmnopqrstuvwxyz");
      let byte_strings = join([long.clone(), long.clone()]);
      assert!(long.starts_with(b"abcdefghijk"));
      assert!(long.starts_with_at(b"xyz", 23));
      assert!(!long.starts_with(b"12345"));
      assert!(byte_strings.starts_with(b"abcdefghijk"));
      assert!(byte_strings.starts_with_at(b"xyz", 23));
      assert!(byte_strings.starts_with_at(b"zabcdefghijk", 25));
      assert!(!byte_strings.starts_with(b"12345"));
      let with_offset = ByteString::from_shared_range(shared(b"abcdefghijklmnopqrstuvwxyz"), 2, 20);
      assert!(with_offset.starts_with(b"cdefghijklmn"));
      assert!(long.starts_with(b""));
      assert!(byte_strings.starts_with(b""));
      assert!(long.starts_with(b"abcdefghijklmnopqrstuvwxyz"));
      assert!(!long.starts_with(b"abcdefghijklmnopqrstuvwxyz1"));
      let byte_string1c = whole(b"abcdefghijklmnopqrstuvwxyz");
      assert!(byte_string1c.starts_with(b"abcdefghijk"));
      assert!(!byte_string1c.starts_with(b"12345"));
      assert!(byte_string1c.starts_with(b""));
      assert!(ByteString::empty().starts_with(b""));
      assert!(!ByteString::empty().starts_with(b"a"));
    }

    // "startsWith" (L1473)
    #[test]
    fn starts_with() {
      check_starts_with_common();
    }

    // "startsWith (specialized)" (L1519)
    #[test]
    fn starts_with_specialized() {
      check_starts_with_common();
      let concat0 = multi_byte_strings_with_empty_components();
      assert!(concat0.starts_with(&[0xff, 0, 1]));
      assert!(!concat0.starts_with(&[0xff, 1]));
      let long = sliced(b"abcdefghijklmnopqrstuvwxyz");
      assert!(long.starts_with(b"abcdefgh"));
      assert!(!long.starts_with(b"12345678"));
      assert!(long.starts_with(b"abcdefghijklmnop"));
      assert!(!long.starts_with(b"ponmlkjihgfedcba"));
      assert!(long.starts_with(b"abcdefghi"));
      assert!(!long.starts_with(b"abcdefghijklmno_"));
      let bs1_with_offset = ByteString::from_shared_range(shared(b"abcdefghijklmnopqrstuvwxyz"), 0, 26);
      assert!(bs1_with_offset.starts_with_at(b"ijklmnop", 8));
      assert!(!bs1_with_offset.starts_with_at(b"12345678", 8));
      let bs1c = whole(b"abcdefghijklmnopqrstuvwxyz");
      assert!(bs1c.starts_with(b"abcdefgh"));
      assert!(bs1c.starts_with(b"abcdefghijklmnop"));
      assert!(bs1c.starts_with(b"abcdefghi"));
      assert!(!bs1c.starts_with(b"12345678"));
      assert!(bs1c.starts_with_at(b"abcdefghi", 0));
      assert!(bs1c.starts_with_at(b"bcdefghi", 1));
      assert!(!bs1c.starts_with_at(b"12345678", 1));
    }

    fn check_ends_with_common() {
      let long = sliced(b"abcdefghijklmnopqrstuvwxyz");
      let byte_strings = join([long.clone(), long.clone()]);
      assert!(long.ends_with(b"uvwxyz"));
      assert!(!long.ends_with(b"12345"));
      assert!(long.ends_with(b"abcdefghijklmnopqrstuvwxyz"));
      assert!(!long.ends_with(b"0abcdefghijklmnopqrstuvwxyz"));
      assert!(long.ends_with(b""));
      assert!(byte_strings.ends_with(b"uvwxyz"));
      assert!(!byte_strings.ends_with(b"12345"));
      assert!(byte_strings.ends_with(b""));
      assert!(byte_strings.ends_with(b"xyzabcdefghijklmnopqrstuvwxyz"));
      let byte_string1c = whole(b"abcdefghijklmnopqrstuvwxyz");
      assert!(byte_string1c.ends_with(b"uvwxyz"));
      assert!(!byte_string1c.ends_with(b"12345"));
      assert!(byte_string1c.ends_with(b""));
      // ByteString1(bytes, 2, 20) represents "cdefghijklmnopqrstuv"
      let with_offset = ByteString::from_shared_range(shared(b"abcdefghijklmnopqrstuvwxyz"), 2, 20);
      assert!(with_offset.ends_with(b"rstuv"));
      assert!(!with_offset.ends_with(b"12345"));
      assert!(ByteString::empty().ends_with(b""));
      assert!(!ByteString::empty().ends_with(b"a"));
    }

    // "endsWith" (L1595)
    #[test]
    fn ends_with() {
      check_ends_with_common();
    }

    // "endsWith (specialized)" (L1646)
    #[test]
    fn ends_with_specialized() {
      check_ends_with_common();
      let concat1 = multi_byte_strings_with_empty_components();
      assert!(concat1.ends_with(&[16, 0xff]));
      assert!(!concat1.ends_with(&[15, 0xff]));
      let long2 = sliced(b"abcdefghijklmnopqrstuvwxyz");
      assert!(long2.ends_with(b"stuvwxyz"));
      assert!(!long2.ends_with(b"12345678"));
      assert!(long2.ends_with(b"klmnopqrstuvwxyz"));
      assert!(!long2.ends_with(b"klmnopqrstuvwxy_"));
      assert!(long2.ends_with(b"rstuvwxyz"));
      assert!(!long2.ends_with(b"_lmnopqrstuvwxyz"));
      let bs1_with_offset2 = ByteString::from_shared_range(shared(b"abcdefghijklmnopqrstuvwxyz"), 2, 20);
      assert!(bs1_with_offset2.ends_with(b"mnopqrstuv"));
      assert!(!bs1_with_offset2.ends_with(b"12345678"));
      let bs1c2 = whole(b"abcdefghijklmnopqrstuvwxyz");
      assert!(bs1c2.ends_with(b"stuvwxyz"));
      assert!(bs1c2.ends_with(b"klmnopqrstuvwxyz"));
      assert!(bs1c2.ends_with(b"rstuvwxyz"));
      assert!(!bs1c2.ends_with(b"12345678"));
      assert!(!bs1c2.ends_with(b"_lmnopqrstuvwxyz"));
    }

    // "indexOfSlice handles non-Byte typed Seq safely" (L2811). A `Seq[Int]` cannot
    // be passed, so the port keeps the comparison by value.
    #[test]
    fn index_of_slice_handles_non_byte_typed_seq_safely() {
      let bs = ByteString::from_string("abc");
      assert_eq!(bs.index_of_slice(&[97, 98]), Some(0));
      assert_eq!(bs.index_of_slice(&[99]), Some(2));
      assert_eq!(bs.index_of_slice(&[100]), None);
    }

    // "lastIndexOfSlice handles non-Byte typed Seq safely" (L2821)
    #[test]
    fn last_index_of_slice_handles_non_byte_typed_seq_safely() {
      let bs = ByteString::from_string("aabb");
      assert_eq!(bs.last_index_of_slice(&[97, 97]), Some(0));
      assert_eq!(bs.last_index_of_slice(&[98]), Some(3));
      assert_eq!(bs.last_index_of_slice(&[100]), None);
    }

    // Not a case of the original: a slice search over 1 MiB must not read
    // the bytes again for each candidate. Reading from the start for every
    // candidate takes about 5.5 * 10^11 steps here and never ends within the
    // limit; one pass ends within milliseconds.
    #[test]
    fn slice_searches_do_not_reread_the_bytes_for_each_candidate() {
      const MIB: usize = 1 << 20;
      const LIMIT: Duration = Duration::from_secs(20);
      let zeros = vec![0_u8; MIB];
      let whole_value = whole(&zeros);
      let fragmented = join(zeros.chunks(4096).map(copy_of));
      let (sender, receiver) = mpsc::channel();
      thread::spawn(move || {
        for value in [whole_value, fragmented] {
          assert!(!value.contains_slice(&[1]));
          assert_eq!(value.index_of_slice(&[0, 1]), None);
          assert_eq!(value.index_of_slice_from(&[1], 1), None);
          assert_eq!(value.last_index_of_slice(&[1, 0]), None);
          assert_eq!(value.last_index_of_slice_from(&[1], MIB), None);
        }
        match sender.send(()) {
          | Ok(()) | Err(_) => {},
        }
      });
      assert!(
        receiver.recv_timeout(TestTimeFactor::from_env().dilated(LIMIT)).is_ok(),
        "slice searches over 1 MiB did not end within {LIMIT:?}"
      );
    }

    // "return same hashCode" (L1727). `hashCode` is the `Hash` value.
    #[test]
    fn returns_same_hash_code() {
      let slice0 = sliced(b"xyz");
      let slice1 = sliced(b"xyzabc");
      let slice2 = sliced(b"12345");
      let long = sliced(b"abcdefghijklmnopqrstuvwxyz");
      let long2 = sliced(b"abcdefghijklmnopqrstuvwxyz");
      let byte_strings = join([long.clone(), long.clone()]);
      let byte_strings2 = join([long.clone(), long.clone()]);
      for value in [&slice0, &slice1, &slice2, &long, &byte_strings] {
        assert_eq!(hash_of(value), hash_of(value), "{value}");
      }
      assert_eq!(hash_of(&long), hash_of(&long2));
      assert_eq!(long2, long);
      assert_eq!(hash_of(&byte_strings), hash_of(&byte_strings2));
      assert_eq!(byte_strings2, byte_strings);
    }
  }

  // "ByteString.copyToArray with a source offset" must (L1747)
  mod copy_to_array_with_a_source_offset {
    use super::{copy_of, join, ByteString};

    fn sample(n: usize) -> Vec<u8> {
      (0..n).map(|i| ((i * 31 + 7) % 251) as u8).collect()
    }

    fn representations(bytes: &[u8]) -> Vec<(&'static str, ByteString)> {
      let full = copy_of(bytes);
      let mut values = vec![("compact", full.compact()), ("whole", full.clone())];
      if !bytes.is_empty() {
        values.push(("sliced", join([copy_of(&[0x7f, 0x7f]), full, copy_of(&[0x7f])]).drop(2).drop_right(1)));
        values.push(("per-byte rope", join(bytes.chunks(1).map(copy_of))));
      }
      if bytes.len() >= 2 {
        values.push(("two fragments", join([copy_of(&bytes[..1]), copy_of(&bytes[1..])])));
      }
      if bytes.len() >= 4 {
        let q = bytes.len() / 4;
        values.push((
          "four fragments",
          join([&bytes[..q], &bytes[q..2 * q], &bytes[2 * q..3 * q], &bytes[3 * q..]].map(copy_of)),
        ));
      }
      values
    }

    // "copy the same bytes as slice(...).copyToArray, for every offset and length" (L1770).
    // The original's `srcOffset` of `-1` has no `usize`; the `compile_fail`
    // examples on `copy_to_array_from` stand in for it.
    #[test]
    fn copies_the_same_bytes_as_slice_copy_to_array_for_every_offset_and_length() {
      for n in [0, 1, 2, 3, 8, 16, 17, 64] {
        let bytes = sample(n);
        for (name, bs) in representations(&bytes) {
          for src_offset in 0..=n {
            for dest_offset in [0, 1, 3] {
              for len in [0, 1, 3, n, n + 5] {
                let dest_size = n + 8;
                let mut actual = vec![0x7f; dest_size];
                let mut expected = vec![0x7f; dest_size];
                let expected_copied =
                  if len == 0 || src_offset >= n { 0 } else { len.min(n - src_offset).min(dest_size - dest_offset) };
                expected[dest_offset..dest_offset + expected_copied]
                  .copy_from_slice(&bytes[src_offset..src_offset + expected_copied]);
                let clue = format!("size {n}, {name}, srcOffset {src_offset}, destOffset {dest_offset}, len {len}");
                assert_eq!(bs.copy_to_array_from(src_offset, &mut actual, dest_offset, len), expected_copied, "{clue}");
                assert_eq!(actual, expected, "{clue}");
              }
            }
          }
        }
      }
    }

    // "clamp out of range arguments instead of throwing" (L1793). The original's
    // negative `srcOffset`, `destOffset` and `len` have no `usize`; the
    // `compile_fail` examples on `copy_to_array_from` stand in for them.
    #[test]
    fn clamps_out_of_range_arguments_instead_of_throwing() {
      let bs = copy_of(&sample(8));
      let mut dest = [0u8; 8];
      assert_eq!(bs.copy_to_array_from(8, &mut dest, 0, 4), 0);
      assert_eq!(bs.copy_to_array_from(100, &mut dest, 0, 4), 0);
      assert_eq!(bs.copy_to_array_from(0, &mut dest, 0, 0), 0);
      assert_eq!(bs.copy_to_array_from(0, &mut dest, 8, 4), 0);
    }

    // "not write past the end of the destination" (L1805)
    #[test]
    fn does_not_write_past_the_end_of_the_destination() {
      let bs = copy_of(&sample(64));
      let mut dest = [0x7f_u8; 10];
      assert_eq!(bs.copy_to_array_from(0, &mut dest, 6, 64), 4);
      assert_eq!(dest[..6], [0x7f; 6]);
    }

    // "leave an empty ByteString as a no-op" (L1812)
    #[test]
    fn leaves_an_empty_byte_string_as_a_no_op() {
      let mut dest = [0x7f_u8; 4];
      assert_eq!(ByteString::empty().copy_to_array_from(0, &mut dest, 0, 4), 0);
      assert_eq!(dest, [0x7f; 4]);
    }

    // "copy correctly under repeated access on a fragmented ByteString" (L1822)
    #[test]
    fn copies_correctly_under_repeated_access_on_a_fragmented_byte_string() {
      let bytes = sample(200);
      let rope = join(bytes.chunks(7).map(copy_of));
      let forwards: Vec<usize> = (0..200).step_by(3).collect();
      let backwards: Vec<usize> = forwards.iter().rev().copied().collect();
      let mut scattered = forwards.clone();
      scattered.sort_by_key(|&i| (i * 71) % 97);
      for (order_name, offsets) in [("forwards", forwards), ("backwards", backwards), ("scattered", scattered)] {
        for len in [1, 5, 20] {
          for &src_offset in &offsets {
            let mut actual = vec![0x7f; len];
            let mut expected = vec![0x7f; len];
            let copied = len.min(200 - src_offset);
            expected[..copied].copy_from_slice(&bytes[src_offset..src_offset + copied]);
            let clue = format!("{order_name}, srcOffset {src_offset}, len {len}");
            assert_eq!(rope.copy_to_array_from(src_offset, &mut actual, 0, len), copied, "{clue}");
            assert_eq!(actual, expected, "{clue}");
          }
        }
      }
    }
  }

  // "ByteString.decodeString over a range" must (L1845). A negative `from` or
  // `until` of the original clamps to `0`, the same as `usize`'s `0`. The
  // expected strings come from `reference_decode_utf8`, the UTF-8 replacement contract.
  mod decode_string_over_a_range {
    use super::super::reference_decode_utf8;
    use super::{copy_of, join, ByteString};

    fn representations(bytes: &[u8]) -> Vec<(&'static str, ByteString)> {
      let full = copy_of(bytes);
      let mut values = vec![("compact", full.compact()), ("whole", full.clone())];
      if !bytes.is_empty() {
        values.push(("sliced", join([copy_of(&[0x7f, 0x7f]), full, copy_of(&[0x7f])]).drop(2).drop_right(1)));
        values.push(("per-byte rope", join(bytes.chunks(1).map(copy_of))));
      }
      if bytes.len() >= 2 {
        values.push(("two fragments", join([copy_of(&bytes[..1]), copy_of(&bytes[1..])])));
      }
      values
    }

    const TEXTS: [&str; 6] =
      ["", "a", "hello world", "Content-Type: application/json", "héllo wörld", "\u{e9}\u{e8}\u{ea}"];

    // "decode the same string as slice(...).decodeString" (L1861)
    #[test]
    fn decodes_the_same_string_as_slice_decode_string() {
      for text in TEXTS {
        let bytes = text.as_bytes();
        let n = bytes.len();
        for (name, bs) in representations(bytes) {
          for from in 0..=n {
            for until in 0..=n + 1 {
              let (start, end) = (from, until.min(n));
              let expected = if start >= end { String::new() } else { reference_decode_utf8(&bytes[start..end]) };
              let clue = format!("[{text}], {name}, from {from}, until {until}");
              assert_eq!(bs.decode_string_range(from, until), expected, "{clue}");
              let sliced_decoded = if start >= end { String::new() } else { bs.slice(start, end).decode_string() };
              assert_eq!(bs.decode_string_range(from, until), sliced_decoded, "{clue}");
            }
          }
        }
      }
    }

    // "return the empty string for an empty or inverted range" (L1880). The
    // original's `(-5, -1)` is `(0, 0)`.
    #[test]
    fn returns_the_empty_string_for_an_empty_or_inverted_range() {
      let bs = copy_of(b"hello");
      assert_eq!(bs.decode_string_range(2, 2), "");
      assert_eq!(bs.decode_string_range(3, 1), "");
      assert_eq!(bs.decode_string_range(10, 20), "");
      assert_eq!(bs.decode_string_range(0, 0), "");
      assert_eq!(ByteString::empty().decode_string_range(0, 1), "");
    }

    // "clamp a range that runs past the end" (L1889). The original's `(-3, 2)` is
    // `(0, 2)`.
    #[test]
    fn clamps_a_range_that_runs_past_the_end() {
      let bs = copy_of(b"hello");
      assert_eq!(bs.decode_string_range(3, 99), "lo");
      assert_eq!(bs.decode_string_range(0, 2), "he");
    }

    // "decode a multi-byte character that spans two fragments" (L1895)
    #[test]
    fn decodes_a_multi_byte_character_that_spans_two_fragments() {
      let bytes = "aéb".as_bytes();
      let split = join([copy_of(&bytes[..2]), copy_of(&bytes[2..])]);
      assert_eq!(split.decode_string_range(0, bytes.len()), "aéb");
      assert_eq!(split.decode_string_range(1, 3), "é");
    }

    // "decode every range of a fragmented ByteString, within and across fragments" (L1907)
    #[test]
    fn decodes_every_range_of_a_fragmented_byte_string_within_and_across_fragments() {
      let text = "Content-Type: application/json; charset=utf-8 \u{e9}\u{e8}\u{ea} \u{4f60}\u{597d}";
      let bytes = text.as_bytes();
      let n = bytes.len();
      for frag_size in [1, 2, 3, 5, 16] {
        let rope = join(bytes.chunks(frag_size).map(copy_of));
        for from in 0..=n {
          for until in from..=n {
            assert_eq!(
              rope.decode_string_range(from, until),
              reference_decode_utf8(&bytes[from..until]),
              "fragSize {frag_size}, from {from}, until {until}"
            );
          }
        }
      }
    }
  }

  // "ByteStrings.byteAtUnchecked" must (L2045). The original reads with
  // `rope(i)`, which is `apply` and here `get(i)`.
  mod byte_strings_byte_at_unchecked {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;

    use super::super::SplitMix64;
    use super::{copy_of, join, ByteString};

    const FRAGMENT_LENGTHS: [usize; 7] = [1, 5, 2, 8, 1, 16, 3];

    fn expected() -> Vec<u8> {
      (0..FRAGMENT_LENGTHS.iter().sum::<usize>()).map(|index| index as u8).collect()
    }

    fn rope() -> ByteString {
      let bytes = expected();
      let mut offset = 0;
      join(FRAGMENT_LENGTHS.map(|len| {
        let part = copy_of(&bytes[offset..offset + len]);
        offset += len;
        part
      }))
    }

    fn check_read(rope: &ByteString, expected: &[u8], index: usize) {
      assert_eq!(rope.get(index), Some(expected[index]), "index {index}");
    }

    // "return the right byte when read forwards" (L2063)
    #[test]
    fn returns_the_right_byte_when_read_forwards() {
      let (rope, expected) = (rope(), expected());
      for index in 0..expected.len() {
        check_read(&rope, &expected, index);
      }
    }

    // "return the right byte when read backwards" (L2067)
    #[test]
    fn returns_the_right_byte_when_read_backwards() {
      let (rope, expected) = (rope(), expected());
      for index in (0..expected.len()).rev() {
        check_read(&rope, &expected, index);
      }
    }

    // "return the right byte for repeated reads of the same index" (L2071)
    #[test]
    fn returns_the_right_byte_for_repeated_reads_of_the_same_index() {
      let (rope, expected) = (rope(), expected());
      for index in 0..expected.len() {
        check_read(&rope, &expected, index);
        check_read(&rope, &expected, index);
      }
    }

    // "return the right byte when alternating between the ends" (L2078)
    #[test]
    fn returns_the_right_byte_when_alternating_between_the_ends() {
      let (rope, expected) = (rope(), expected());
      let last = expected.len() - 1;
      for index in 0..=last / 2 {
        check_read(&rope, &expected, index);
        check_read(&rope, &expected, last - index);
      }
    }

    // "produce the same bytes as toArray and the iterator" (L2086)
    #[test]
    fn produces_the_same_bytes_as_to_array_and_the_iterator() {
      let (rope, expected) = (rope(), expected());
      assert_eq!(rope.to_vec(), expected);
      assert_eq!(rope.iterator().collect::<Vec<u8>>(), expected);
    }

    // "return the right byte when stepping backward onto fragment boundaries" (L2091)
    #[test]
    fn returns_the_right_byte_when_stepping_backward_onto_fragment_boundaries() {
      let (fresh_rope, expected) = (rope(), expected());
      let mut starts = Vec::new();
      let mut lasts = Vec::new();
      let mut offset = 0;
      for len in FRAGMENT_LENGTHS {
        starts.push(offset);
        offset += len;
        lasts.push(offset - 1);
      }
      check_read(&fresh_rope, &expected, expected.len() - 1);
      for &start in starts.iter().rev() {
        check_read(&fresh_rope, &expected, start);
      }
      check_read(&fresh_rope, &expected, expected.len() - 1);
      for &last in lasts.iter().rev() {
        check_read(&fresh_rope, &expected, last);
      }
    }

    // "still reject out of range indices" (L2107). The original's index `-1`
    // has no `usize`; `usize::MAX` has the same bits.
    #[test]
    fn still_rejects_out_of_range_indices() {
      let (rope, expected) = (rope(), expected());
      assert_eq!(rope.get(usize::MAX), None);
      assert_eq!(rope.get(expected.len()), None);
    }

    // "return the right byte when read concurrently from several threads" (L2112)
    #[test]
    fn returns_the_right_byte_when_read_concurrently_from_several_threads() {
      const THREADS: usize = 8;
      const READS_PER_THREAD: usize = 20_000;
      let (rope, expected) = (rope(), expected());
      let mismatches = AtomicUsize::new(0);
      thread::scope(|scope| {
        for thread in 0..THREADS {
          let (rope, expected, mismatches) = (&rope, &expected, &mismatches);
          scope.spawn(move || {
            let mut random = SplitMix64::new(thread as u64);
            for read in 0..READS_PER_THREAD {
              let index = match thread % 3 {
                | 0 => (random.next_u64() % expected.len() as u64) as usize,
                | 1 => read % expected.len(),
                | _ => expected.len() - 1 - (read % expected.len()),
              };
              if rope.get(index) != Some(expected[index]) {
                mismatches.fetch_add(1, Ordering::Relaxed);
              }
            }
          });
        }
      });
      assert_eq!(mismatches.load(Ordering::Relaxed), 0);
    }
  }

  // "A ByteString" must (L2140): reading numbers at an offset. Pekko's
  // `IndexOutOfBoundsException` is `Err(IndexOutOfBoundsError)`; the offset `-1` is `usize::MAX`.
  mod read_primitive_values {
    use super::super::{expect_byte_string2, IndexOutOfBoundsError};
    use super::{join, shared, sliced, whole, ByteString};

    fn bs1(bytes: &[u8], offset: usize, len: usize) -> ByteString {
      ByteString::from_shared_range(shared(bytes), offset, len)
    }

    // "read short values" (L2541)
    #[test]
    fn reads_short_values() {
      let byte_string1c = whole(&[1, 2, 3, 4]);
      assert_eq!(byte_string1c.read_short_be(0), Ok(0x0102));
      assert_eq!(byte_string1c.read_short_le(0), Ok(0x0201));
      assert_eq!(byte_string1c.read_short_be(2), Ok(0x0304));
      assert_eq!(byte_string1c.read_short_le(2), Ok(0x0403));
      let byte_string1 = bs1(&[0, 1, 2, 3, 4, 5], 2, 4);
      assert_eq!(byte_string1.read_short_be(0), Ok(0x0203));
      assert_eq!(byte_string1.read_short_le(0), Ok(0x0302));
      assert_eq!(byte_string1.read_short_be(2), Ok(0x0405));
      assert_eq!(byte_string1.read_short_le(2), Ok(0x0504));
      let byte_strings = join([sliced(b"ab"), sliced(b"cd")]);
      assert_eq!(byte_strings.read_short_be(0), Ok(0x6162));
      assert_eq!(byte_strings.read_short_le(0), Ok(0x6261));
      assert_eq!(byte_strings.read_short_be(2), Ok(0x6364));
      assert_eq!(byte_strings.read_short_le(2), Ok(0x6463));
    }

    // "read int values" (L2563)
    #[test]
    fn reads_int_values() {
      let byte_string1c = whole(&[1, 2, 3, 4, 5, 6, 7, 8]);
      let byte_string1 = bs1(&[0, 1, 2, 3, 4, 5, 6, 7, 8, 9], 1, 8);
      let byte_strings = join([bs1(&[1, 2], 0, 2), bs1(&[3, 4, 5, 6, 7, 8], 0, 6)]);
      for input in [&byte_string1c, &byte_string1, &byte_strings] {
        assert_eq!(input.read_int_be(0), Ok(0x01020304), "{input}");
        assert_eq!(input.read_int_le(0), Ok(0x04030201), "{input}");
        assert_eq!(input.read_int_be(4), Ok(0x05060708), "{input}");
        assert_eq!(input.read_int_le(4), Ok(0x08070605), "{input}");
      }
    }

    // "read long values" (L2587)
    #[test]
    fn reads_long_values() {
      let data: Vec<u8> = (1..=16).collect();
      let arr: Vec<u8> = (0..=17).collect();
      let byte_string1c = whole(&data);
      let byte_string1 = bs1(&arr, 1, 16);
      let byte_strings = join([bs1(&[1, 2, 3, 4], 0, 4), bs1(&(5..=16).collect::<Vec<u8>>(), 0, 12)]);
      for input in [&byte_string1c, &byte_string1, &byte_strings] {
        assert_eq!(input.read_long_be(0), Ok(0x0102030405060708), "{input}");
        assert_eq!(input.read_long_le(0), Ok(0x0807060504030201), "{input}");
        assert_eq!(input.read_long_be(8), Ok(0x090A0B0C0D0E0F10), "{input}");
        assert_eq!(input.read_long_le(8), Ok(0x100F0E0D0C0B0A09), "{input}");
      }
    }

    // "read primitive values across ByteString2 fragment boundaries" (L2611)
    #[test]
    fn reads_primitive_values_across_byte_string2_fragment_boundaries() {
      let byte_string2 = whole(&[1, 2, 3]).concat(&whole(&[4, 5, 6, 7, 8]));
      expect_byte_string2(&byte_string2);
      assert_eq!(byte_string2.read_short_be(2), Ok(0x0304));
      assert_eq!(byte_string2.read_short_le(2), Ok(0x0403));
      assert_eq!(byte_string2.read_int_be(1), Ok(0x02030405));
      assert_eq!(byte_string2.read_int_le(1), Ok(0x05040302));
      assert_eq!(byte_string2.read_long_be(0), Ok(0x0102030405060708));
      assert_eq!(byte_string2.read_long_le(0), Ok(0x0807060504030201));
    }

    // "throw IndexOutOfBoundsException for readShortBE/LE with insufficient data" (L2623)
    #[test]
    fn rejects_read_short_with_insufficient_data() {
      let bs1c = whole(&[1]);
      let bs1_ = bs1(&[0, 1, 2], 1, 1);
      let bss = join([sliced(b"a"), sliced(b"b")]);
      for (input, offset) in [(&bs1c, 0), (&bs1_, 0), (&bss, 1)] {
        for offset in [offset, usize::MAX] {
          assert_eq!(input.read_short_be(offset), Err(IndexOutOfBoundsError), "{input} at {offset}");
          assert_eq!(input.read_short_le(offset), Err(IndexOutOfBoundsError), "{input} at {offset}");
        }
      }
    }

    // "throw IndexOutOfBoundsException for readIntBE/LE with insufficient data" (L2643)
    #[test]
    fn rejects_read_int_with_insufficient_data() {
      let bs1c = whole(&[1, 2, 3]);
      let bs1_ = bs1(&[0, 1, 2, 3, 4], 1, 3);
      let bss = join([sliced(b"abc"), sliced(b"d")]);
      for (input, offset) in [(&bs1c, 0), (&bs1_, 0), (&bss, 1)] {
        for offset in [offset, usize::MAX] {
          assert_eq!(input.read_int_be(offset), Err(IndexOutOfBoundsError), "{input} at {offset}");
          assert_eq!(input.read_int_le(offset), Err(IndexOutOfBoundsError), "{input} at {offset}");
        }
      }
    }

    // "throw IndexOutOfBoundsException for readLongBE/LE with insufficient data" (L2663)
    #[test]
    fn rejects_read_long_with_insufficient_data() {
      let bs1c = whole(&[1, 2, 3, 4, 5, 6, 7]);
      let bs1_ = bs1(&[0, 1, 2, 3, 4, 5, 6, 7, 8], 1, 7);
      let bss = join([sliced(b"abcdef"), sliced(b"g")]);
      for input in [&bs1c, &bs1_, &bss] {
        for offset in [0, usize::MAX] {
          assert_eq!(input.read_long_be(offset), Err(IndexOutOfBoundsError), "{input} at {offset}");
          assert_eq!(input.read_long_le(offset), Err(IndexOutOfBoundsError), "{input} at {offset}");
        }
      }
    }
  }

  // "A ByteStringIterator" must (L3028), "function as expected" when (L3152):
  // `copyToBuffer`. The length of the destination slice stands for the
  // remaining capacity of the original's `ByteBuffer`; `flip` and `get` read
  // the copied part.
  mod copy_to_buffer {
    use super::{join, ranged, shared, sliced, whole, ByteString};

    // "copyToBuffer returns the number of bytes written and respects buffer capacity" (L3222)
    #[test]
    fn copy_to_buffer_returns_the_number_of_bytes_written_and_respects_buffer_capacity() {
      let bs1c = whole(&[1, 2, 3, 4, 5]);
      let mut buf1 = [0u8; 5];
      assert_eq!(bs1c.copy_to_buffer(&mut buf1), 5);
      assert_eq!(buf1[0], 1);
      let mut buf2 = [0u8; 3];
      assert_eq!(bs1c.copy_to_buffer(&mut buf2), 3);
      assert_eq!(buf2, [1, 2, 3]);
      let mut buf3 = [0u8; 0];
      assert_eq!(bs1c.copy_to_buffer(&mut buf3), 0);
      let bs1 = ByteString::from_shared_range(shared(&[0, 10, 20, 30, 40, 50]), 1, 4);
      let mut buf4 = [0u8; 4];
      assert_eq!(bs1.copy_to_buffer(&mut buf4), 4);
      assert_eq!(buf4[0], 10);
      let mut buf5 = [0u8; 2];
      assert_eq!(bs1.copy_to_buffer(&mut buf5), 2);
      assert_eq!(buf5, [10, 20]);
      let bss = join([sliced(b"abc"), sliced(b"def")]);
      let mut buf6 = [0u8; 6];
      assert_eq!(bss.copy_to_buffer(&mut buf6), 6);
      assert_eq!(&buf6, b"abcdef");
      let mut buf7 = [0u8; 4];
      assert_eq!(bss.copy_to_buffer(&mut buf7), 4);
      assert_eq!(&buf7, b"abcd");
      let bss2 = join([ranged(&[1, 2, 3]), ranged(&[4, 5, 6])]);
      let mut buf8 = [0u8; 3];
      assert_eq!(bss2.copy_to_buffer(&mut buf8), 3);
      assert_eq!(buf8, [1, 2, 3]);
      assert_eq!(ByteString::empty().copy_to_buffer(&mut [0u8; 10]), 0);
    }

    // "copyToBuffer(buffer, offset) copies from the given offset for different ByteString types" (L3287)
    #[test]
    fn copy_to_buffer_with_offset_copies_from_the_given_offset_for_different_byte_string_types() {
      let bs1c = whole(&[1, 2, 3, 4, 5]);
      let mut buf1 = [0u8; 5];
      assert_eq!(bs1c.copy_to_buffer_from(&mut buf1, 2), 3);
      assert_eq!(buf1[..3], [3, 4, 5]);
      assert_eq!(bs1c.copy_to_buffer_from(&mut [0u8; 5], 10), 0);
      assert_eq!(bs1c.copy_to_buffer_from(&mut [0u8; 5], 0), 5);
      let bs1 = ByteString::from_shared_range(shared(&[0, 10, 20, 30, 40, 50]), 1, 4);
      let mut buf4 = [0u8; 4];
      assert_eq!(bs1.copy_to_buffer_from(&mut buf4, 1), 3);
      assert_eq!(buf4[..3], [20, 30, 40]);
      let mut buf5 = [0u8; 4];
      assert_eq!(bs1.copy_to_buffer_from(&mut buf5, 0), 4);
      assert_eq!(buf5[0], 10);
      let bss = join([sliced(b"abc"), sliced(b"def")]);
      let mut buf6 = [0u8; 10];
      assert_eq!(bss.copy_to_buffer_from(&mut buf6, 3), 3);
      assert_eq!(&buf6[..3], b"def");
      let mut buf7 = [0u8; 10];
      assert_eq!(bss.copy_to_buffer_from(&mut buf7, 1), 5);
      assert_eq!(&buf7[..5], b"bcdef");
      assert_eq!(bss.copy_to_buffer_from(&mut [0u8; 6], 0), 6);
      assert_eq!(ByteString::empty().copy_to_buffer_from(&mut [0u8; 10], 0), 0);
      assert_eq!(ByteString::empty().copy_to_buffer_from(&mut [0u8; 10], 5), 0);
    }
  }

  // "A ByteString" must (L2140): the two-fragment value against the whole
  // array, for every read and transform.
  mod byte_string2_like_byte_string1c {
    use fraktor_actor_kernel::kernel::bytes::byte_iterator::{ByteIterator, ByteOrder};

    use super::super::expect_byte_string2;
    use super::{hash_of, whole, ByteString};

    // Original: `bs.iterator.drop(off)`.
    fn iterator_from(bs: &ByteString, off: usize) -> ByteIterator {
      let mut iterator = bs.iterator();
      for _ in 0..off {
        iterator.next();
      }
      iterator
    }

    // "ByteString2 must behave exactly like ByteString1C across every read/transform op" (L2901)
    #[test]
    fn byte_string2_behaves_exactly_like_byte_string1c_across_every_read_and_transform_op() {
      const TOTAL: usize = 23;
      let bytes: Vec<u8> = (0..TOTAL).map(|i| ((i * 31 + 7) & 0xff) as u8).collect();
      let reference = whole(&bytes);
      for split in 1..TOTAL {
        let bs2 = whole(&bytes[..split]).concat(&whole(&bytes[split..]));
        expect_byte_string2(&bs2);
        let clue = format!("split={split}");
        assert_eq!(bs2.len(), reference.len(), "{clue}");
        assert_eq!(bs2, reference, "{clue}");
        assert_eq!(hash_of(&bs2), hash_of(&reference), "{clue}");
        assert_eq!(bs2.as_byte_slices().map(<[u8]>::len).collect::<Vec<_>>(), [split, TOTAL - split], "{clue}");
        for i in 0..TOTAL {
          assert_eq!(bs2.get(i), reference.get(i), "{clue} apply({i})");
        }
        assert!(bs2.iterator().eq(reference.iterator()), "{clue} iterator");
        for order in [ByteOrder::BigEndian, ByteOrder::LittleEndian] {
          for off in 0..=TOTAL - 2 {
            assert_eq!(iterator_from(&reference, off).get_short(order), iterator_from(&bs2, off).get_short(order));
          }
          for off in 0..=TOTAL - 4 {
            assert_eq!(iterator_from(&reference, off).get_int(order), iterator_from(&bs2, off).get_int(order));
          }
          for off in 0..=TOTAL - 8 {
            assert_eq!(iterator_from(&reference, off).get_long(order), iterator_from(&bs2, off).get_long(order));
          }
        }
        for off in 0..=TOTAL - 2 {
          assert_eq!(bs2.read_short_be(off), reference.read_short_be(off), "{clue} {off}");
          assert_eq!(bs2.read_short_le(off), reference.read_short_le(off), "{clue} {off}");
        }
        for off in 0..=TOTAL - 4 {
          assert_eq!(bs2.read_int_be(off), reference.read_int_be(off), "{clue} {off}");
          assert_eq!(bs2.read_int_le(off), reference.read_int_le(off), "{clue} {off}");
        }
        for off in 0..=TOTAL - 8 {
          assert_eq!(bs2.read_long_be(off), reference.read_long_be(off), "{clue} {off}");
          assert_eq!(bs2.read_long_le(off), reference.read_long_le(off), "{clue} {off}");
        }
        for n in 0..=TOTAL {
          assert_eq!(bs2.take(n), reference.take(n), "{clue} take({n})");
          assert_eq!(bs2.drop(n), reference.drop(n), "{clue} drop({n})");
          assert_eq!(bs2.take_right(n), reference.take_right(n), "{clue} takeRight({n})");
          assert_eq!(bs2.drop_right(n), reference.drop_right(n), "{clue} dropRight({n})");
        }
        for from in 0..=TOTAL {
          for until in from..=TOTAL {
            assert_eq!(bs2.slice(from, until), reference.slice(from, until), "{clue} slice({from}, {until})");
          }
        }
        let (mut ref_buf, mut bs2_buf) = ([0u8; TOTAL], [0u8; TOTAL]);
        assert_eq!(bs2.copy_to_buffer(&mut bs2_buf), reference.copy_to_buffer(&mut ref_buf), "{clue}");
        assert_eq!(bs2_buf, ref_buf, "{clue}");
        for start in 0..=TOTAL {
          for len in 0..=TOTAL - start {
            let (mut ref_arr, mut bs2_arr) = ([0u8; TOTAL], [0u8; TOTAL]);
            let n_ref = reference.copy_to_array(&mut ref_arr, start, len);
            let n_bs2 = bs2.copy_to_array(&mut bs2_arr, start, len);
            assert_eq!(n_bs2, n_ref, "{clue} copyToArray({start}, {len})");
            assert_eq!(bs2_arr, ref_arr, "{clue} copyToArray({start}, {len})");
          }
        }
        let mut candidates: Vec<u8> = bytes.clone();
        candidates.extend([0x80, 0, 0x7f]);
        for b in candidates {
          assert_eq!(bs2.index_of(b), reference.index_of(b), "{clue} indexOf({b})");
          for from in 0..=TOTAL {
            assert_eq!(bs2.index_of_from(b, from), reference.index_of_from(b, from), "{clue} indexOf({b}, {from})");
          }
        }
        assert_eq!(bs2.compact(), reference, "{clue}");
        assert!(bs2.compact().is_compact(), "{clue}");
      }
    }
  }

  // "A ByteString" must "serialize correctly" when (L2461).
  //
  // The original's `serialize` and `deserialize` (L92-L103) run an object
  // through `ObjectOutputStream` and `ObjectInputStream`, where every
  // representation replaces itself with a `SerializationProxy`
  // (`ByteString.scala:2150-2163`). The port calls the counterpart of that
  // proxy: `to_serialized_bytes` and `from_serialized_bytes`.
  mod serialize_correctly {
    use super::super::{check, expect_byte_string2, slice_lengths};
    use super::{copy_of, join, ranged, shared, whole, ByteString};

    fn serialize(value: &ByteString) -> Vec<u8> {
      value.to_serialized_bytes().expect("every part fits the length field")
    }

    fn deserialize(bytes: &[u8]) -> ByteString {
      ByteString::from_serialized_bytes(bytes).expect("the bytes come from `serialize`")
    }

    // "given all types of ByteString" (L2462)
    #[test]
    fn given_all_types_of_byte_string() {
      check("A ByteString serialize correctly given all types of ByteString", |input| {
        let bs = input.byte_string().value;
        assert_eq!(deserialize(&serialize(&bs)), bs);
      });
    }

    // "with a large concatenated bytestring" (L2468)
    #[test]
    fn with_a_large_concatenated_byte_string() {
      let original = copy_of(&[1; 1000]).concat(&copy_of(&[2; 1000]));
      assert_eq!(deserialize(&serialize(&original)), original);
    }

    // "ByteString1C serializes via SerializationProxy not directly" (L2475).
    // The original looks for the class name in the stream, because a value
    // written directly would carry its class descriptor. The port compares the
    // whole output with what the proxy writes: the identity of `ByteString1C`,
    // the length, and the bytes. That leaves no room for a class name.
    #[test]
    fn byte_string1c_serializes_via_serialization_proxy_not_directly() {
      let bs1c = whole(&[1, 2, 3]);
      let serialized = serialize(&bs1c);
      assert_eq!(serialized, [1, 0, 0, 0, 3, 1, 2, 3]);
      let restored = deserialize(&serialized);
      assert_eq!(restored, bs1c);
      assert!(restored.is_compact());
    }

    // "CompactByteString instances serialize via SerializationProxy" (L2486),
    // with the same comparison as the case above.
    #[test]
    fn compact_byte_string_instances_serialize_via_serialization_proxy() {
      let via_apply = copy_of(&[10, 20, 30]);
      let via_string = ByteString::from_string("hello");
      let serialized_apply = serialize(&via_apply);
      let serialized_string = serialize(&via_string);
      assert_eq!(serialized_apply, [1, 0, 0, 0, 3, 10, 20, 30]);
      assert_eq!(serialized_string, *b"\x01\0\0\0\x05hello");
      assert_eq!(deserialize(&serialized_apply), via_apply);
      assert_eq!(deserialize(&serialized_string), via_string);
    }

    // "each ByteString concrete type round-trips via serialization" (L2497)
    #[test]
    fn each_byte_string_concrete_type_round_trips_via_serialization() {
      let bs1c = whole(&[1, 2, 3]);
      let bs1 = ranged(&[1, 2, 3]);
      let bss = bs1.concat(&whole(&[4, 5, 6]));
      for value in [&bs1c, &bs1, &bss] {
        assert_eq!(&deserialize(&serialize(value)), value);
      }
    }

    // "given ByteString2" (L2506)
    #[test]
    fn given_byte_string2() {
      let original = whole(&[1, 2, 3]).concat(&whole(&[4, 5]));
      expect_byte_string2(&original);

      let deserialized = deserialize(&serialize(&original));
      expect_byte_string2(&deserialized);
      assert_eq!(deserialized, original);
    }

    // "given ByteString2 with sliced fragments" (L2515)
    #[test]
    fn given_byte_string2_with_sliced_fragments() {
      let left = ByteString::from_shared_range(shared(&[0, 1, 2, 3]), 1, 2);
      let right = ByteString::from_shared_range(shared(&[4, 5, 6, 0]), 0, 3);
      let original = join([left, right]);
      expect_byte_string2(&original);

      let deserialized = deserialize(&serialize(&original));
      expect_byte_string2(&deserialized);
      assert_eq!(deserialized, copy_of(&[1, 2, 4, 5, 6]));
      assert_eq!(slice_lengths(&deserialized), [2, 3]);
    }
  }

  // "A ByteString" must (L2140), the fixed cases after the properties.
  mod a_byte_string_boundaries {
    use super::super::{assert_same_instance, non_empty_slices, positive};
    use super::{join, ranged, shared, sliced, whole, ByteString};

    fn ab_cd() -> ByteString {
      join([sliced(b"ab"), sliced(b"cd")])
    }

    // "have correct takeRight behaviour for boundary values" (L2683). The
    // original's count `-1` is `0`.
    #[test]
    fn has_correct_take_right_behaviour_for_boundary_values() {
      let empty = ByteString::empty();
      for n in [0, 0, 1] {
        assert_eq!(empty.take_right(n), empty, "empty, n={n}");
      }
      let bss_tr = ab_cd();
      for input in [sliced(b"abc"), whole(b"abc"), bss_tr.clone()] {
        assert_eq!(input.take_right(0), empty, "{input}");
      }
      for input in [sliced(b"abc"), whole(b"abc")] {
        assert_eq!(input.take_right(3), ByteString::from_string("abc"), "{input}");
        assert_eq!(input.take_right(100), ByteString::from_string("abc"), "{input}");
      }
      assert_eq!(bss_tr.take_right(4), ByteString::from_string("abcd"));
      assert_eq!(bss_tr.take_right(100), ByteString::from_string("abcd"));
      assert_eq!(sliced(b"abcde").take_right(2), ByteString::from_string("de"));
      assert_eq!(whole(b"abcde").take_right(2), ByteString::from_string("de"));
      assert_eq!(bss_tr.take_right(3), ByteString::from_string("bcd"));
    }

    // "throw IndexOutOfBoundsException when apply is called with an out-of-bounds index" (L2709).
    // `get` answers `None` where `apply` throws; the index `-1` is `usize::MAX`.
    #[test]
    fn rejects_apply_with_an_out_of_bounds_index() {
      let bs1c = whole(&[1, 2, 3]);
      let bs1 = ByteString::from_shared_range(shared(&[0, 1, 2, 3, 4]), 1, 3);
      let bss = ab_cd();
      for (input, len) in [(&bs1c, 3), (&bs1, 3), (&bss, 4)] {
        assert_eq!(input.get(usize::MAX), None, "{input}");
        assert_eq!(input.get(len), None, "{input}");
      }
      assert_eq!(ByteString::empty().get(0), None);
    }

    // "return 0 from copyToArray when start >= destination length" (L2722)
    #[test]
    fn returns_0_from_copy_to_array_when_start_reaches_the_destination_length() {
      let bs1c = whole(&[1, 2, 3]);
      let bs1 = ByteString::from_shared_range(shared(&[0, 1, 2, 3, 4]), 1, 3);
      let bss = ab_cd();
      for (input, dest_len) in [(&bs1c, 3), (&bs1, 3), (&bss, 4)] {
        let mut dest = vec![0; dest_len];
        assert_eq!(input.copy_to_array(&mut dest, dest_len, 2), 0, "{input}");
        assert_eq!(input.copy_to_array(&mut dest, dest_len + 2, 2), 0, "{input}");
        assert_eq!(dest, vec![0; dest_len], "{input}");
      }
    }

    // "correctly handle grouped with size larger than length" (L2747)
    #[test]
    fn handles_grouped_with_size_larger_than_length() {
      let bs = sliced(b"abc");
      assert_eq!(bs.grouped(positive(10)).collect::<Vec<_>>(), vec![ByteString::from_string("abc")]);
      assert_eq!(bs.grouped(positive(3)).collect::<Vec<_>>(), vec![ByteString::from_string("abc")]);
      assert_eq!(ByteString::empty().grouped(positive(5)).collect::<Vec<_>>(), Vec::<ByteString>::new());
      assert_eq!(ab_cd().grouped(positive(100)).collect::<Vec<_>>(), vec![ByteString::from_string("abcd")]);
    }

    // "foreach visits each byte in order on each concrete type" (L2773).
    // `foreach` is the `for_each` of `iterator()`.
    #[test]
    fn foreach_visits_each_byte_in_order_on_each_concrete_type() {
      fn collect(bs: &ByteString) -> Vec<u8> {
        let mut buf = Vec::new();
        bs.iterator().for_each(|byte| buf.push(byte));
        buf
      }
      assert_eq!(collect(&whole(&[10, 20, 30])), [10, 20, 30]);
      assert_eq!(collect(&ByteString::from_shared_range(shared(&[0, 10, 20, 30, 40]), 1, 3)), [10, 20, 30]);
      assert_eq!(collect(&ab_cd()), b"abcd");
      let bss3 = join([ranged(&[0xff, 0x80]), ranged(&[0]), ranged(&[0x7f])]);
      assert_eq!(collect(&bss3), [0xff, 0x80, 0, 0x7f]);
      assert_eq!(collect(&ByteString::empty()), Vec::<u8>::new());
    }

    // "map bytes correctly on each concrete type" (L2756)
    #[test]
    fn maps_bytes_correctly_on_each_concrete_type() {
      let inc = |b: u8| b.wrapping_add(1);
      assert_eq!(whole(&[1, 2, 3]).map(inc).to_vec(), [2, 3, 4]);
      assert_eq!(ByteString::from_shared_range(shared(&[0, 1, 2, 3, 4]), 1, 3).map(inc).to_vec(), [2, 3, 4]);
      assert_eq!(ab_cd().map(inc), ByteString::from_string("bcde"));
      let bss3 = join([ranged(&[0xff, 0xfe]), ranged(&[0, 1]), ranged(&[126, 127])]);
      assert_eq!(bss3.map(inc).to_vec(), [0, 0xff, 1, 2, 127, 0x80]);
      assert_eq!(ByteString::empty().map(inc), ByteString::empty());
    }

    // "slice returns correct result on ByteString1 with all boundary combinations" (L2793).
    // Negative bounds are `0`; `eq` compares the shared slices.
    #[test]
    fn slice_returns_correct_result_on_byte_string1_with_all_boundary_combinations() {
      let bs = sliced(b"abcde");
      assert_eq!(bs.slice(0, 5), ByteString::from_string("abcde"));
      assert_same_instance(&bs.slice(0, 5), &bs, "slice(0, 5)");
      assert_eq!(bs.slice(1, 4), ByteString::from_string("bcd"));
      assert_eq!(bs.slice(0, 0), ByteString::empty());
      assert_eq!(bs.slice(0, 3), ByteString::from_string("abc"));
      assert_eq!(bs.slice(3, 100), ByteString::from_string("de"));
      assert_eq!(bs.slice(0, 0), ByteString::empty());
      assert_eq!(bs.slice(4, 2), ByteString::empty());
      let bs2 = ByteString::from_shared_range(shared(&[0, 1, 2, 3, 4, 5, 6]), 2, 4);
      assert_eq!(bs2.slice(1, 3).to_vec(), [3, 4]);
      assert_eq!(bs2.slice(0, 4).to_vec(), [2, 3, 4, 5]);
      assert_same_instance(&bs2.slice(0, 4), &bs2, "slice(0, 4)");
      assert_eq!(bs2.slice(0, 2).to_vec(), [2, 3]);
    }

    // "unsafely wrap and unwrap bytes" (L2529). `fromArrayUnsafe` is
    // `from_shared`; `theSameInstanceAs` is the same array (pointer and length).
    #[test]
    fn unsafely_wraps_and_unwraps_bytes() {
      let bytes = shared(&[7; 100]);
      let bs = ByteString::from_shared(bytes.clone());
      let bytes2 = bs.to_array_unsafe();
      assert_eq!((bytes2.as_ptr(), bytes2.len()), (bytes.as_ptr(), bytes.len()));
      let combined = bs.concat(&bs);
      assert_eq!(combined.to_array_unsafe().to_vec(), [&bytes[..], &bytes[..]].concat());
    }

    // "ByteString1.apply factory returns canonical empty for non-positive length" (L2829).
    // A length of `-1` or `Int.MinValue` is `0`. `theSameInstanceAs(ByteString1.empty)`
    // is equality with the empty value, the same compactness, and no non-empty slice.
    #[test]
    fn byte_string1_apply_factory_returns_canonical_empty_for_non_positive_length() {
      let empty = ByteString::empty();
      let value = ByteString::from_shared_range(shared(&[1, 2, 3]), 0, 0);
      assert_eq!(value, empty);
      assert_eq!(value.is_compact(), empty.is_compact());
      assert_eq!(non_empty_slices(&value), Vec::new());
    }
  }
}

// ---------------------------------------------------------------------------
// "A ByteStringIterator" must (original L3028)
//
// `likeVecIt` (L210-L216) runs the same body on `bs.iterator` and on an
// iterator over the bytes of a `Vector`, and with `strict` also compares what
// both iterators have left. The port's `Vector` is the model's bytes. Scala's
// iterator methods map to `Iterator`'s: `toSeq` and `toArray` are `collect`,
// `length` is `count`, `duplicate` is `clone`, `indexWhere` is `position`,
// `takeWhile` and `dropWhile` are `take_while` and `skip_while`, and
// `slice(from, until)` and `drop(from).take(until - from)` are
// `skip(from).take(until - from)`.

mod a_byte_string_iterator {
  use std::fmt::Debug;

  use super::*;

  fn like_vec_it<R: PartialEq + Debug>(
    sample: &Sample,
    strict: bool,
    body: impl Fn(&mut dyn Iterator<Item = u8>) -> R,
  ) {
    let mut bs_iterator = sample.value.iterator();
    let mut vec_iterator = sample.bytes().to_vec().into_iter();
    assert_eq!(body(&mut bs_iterator), body(&mut vec_iterator), "bytes={:?}", sample.bytes());
    if strict {
      assert_eq!(
        bs_iterator.collect::<Vec<u8>>(),
        vec_iterator.collect::<Vec<u8>>(),
        "rest, bytes={:?}",
        sample.bytes()
      );
    }
  }

  // "behave like a buffered Vector Iterator" when (L3029)
  mod behave_like_a_buffered_vector_iterator {
    use super::*;

    // "concatenating" (L3030). `likeVecIts` (L218-L226).
    #[test]
    fn concatenating() {
      check("ByteStringIterator behave like a buffered Vector Iterator when concatenating", |input| {
        let (a, b) = (input.byte_string(), input.byte_string());
        let (mut bs_a, mut bs_b) = (a.value.iterator(), b.value.iterator());
        let (mut vec_a, mut vec_b) = (a.bytes().to_vec().into_iter(), b.bytes().to_vec().into_iter());
        let bs: Vec<u8> = bs_a.by_ref().chain(bs_b.by_ref()).collect();
        let vec: Vec<u8> = vec_a.by_ref().chain(vec_b.by_ref()).collect();
        assert_eq!(bs, vec);
        assert_eq!((bs_a.count(), bs_b.count()), (vec_a.count(), vec_b.count()));
      });
    }

    // "calling next" (L3043)
    #[test]
    fn calling_next() {
      check("ByteStringIterator behave like a buffered Vector Iterator when calling next", |input| {
        let a = input.byte_string();
        if !a.bytes().is_empty() {
          like_vec_it(&a, true, |it| it.next());
        }
      });
    }

    // "calling length" (L3053)
    #[test]
    fn calling_length() {
      check("ByteStringIterator behave like a buffered Vector Iterator when calling length", |input| {
        let a = input.byte_string();
        like_vec_it(&a, false, |it| it.count());
      });
    }

    // "calling duplicate" (L3058)
    #[test]
    fn calling_duplicate() {
      check("ByteStringIterator behave like a buffered Vector Iterator when calling duplicate", |input| {
        let a = input.byte_string();
        let bs_iterator = a.value.iterator();
        let bs_duplicate = bs_iterator.clone();
        let vec_iterator = a.bytes().to_vec().into_iter();
        let vec_duplicate = vec_iterator.clone();
        assert_eq!(
          (bs_iterator.collect::<Vec<u8>>(), bs_duplicate.collect::<Vec<u8>>()),
          (vec_iterator.collect::<Vec<u8>>(), vec_duplicate.collect::<Vec<u8>>())
        );
      });
    }

    // "calling takeWhile" (L3073)
    #[test]
    fn calling_take_while() {
      check("ByteStringIterator behave like a buffered Vector Iterator when calling takeWhile", |input| {
        let (a, b) = (input.byte_string(), input.byte());
        like_vec_it(&a, false, |it| it.take_while(|&x| x != b).collect::<Vec<u8>>());
      });
    }

    // "calling dropWhile" (L3078)
    #[test]
    fn calling_drop_while() {
      check("ByteStringIterator behave like a buffered Vector Iterator when calling dropWhile", |input| {
        let (a, b) = (input.byte_string(), input.byte());
        like_vec_it(&a, true, |it| it.skip_while(|&x| x != b).collect::<Vec<u8>>());
      });
    }

    // "calling indexWhere" (L3083)
    #[test]
    fn calling_index_where() {
      check("ByteStringIterator behave like a buffered Vector Iterator when calling indexWhere", |input| {
        let (a, b) = (input.byte_string(), input.byte());
        like_vec_it(&a, true, |mut it| Iterator::position(&mut it, |x| x == b));
      });
    }

    // "calling indexOf" (L3088). `ByteIterator::index_of` against the
    // `Vector` iterator's `indexOf`, which is `position`.
    #[test]
    fn calling_index_of() {
      check("ByteStringIterator behave like a buffered Vector Iterator when calling indexOf", |input| {
        let (a, b) = (input.byte_string(), input.byte());
        let mut bs_iterator = a.value.iterator();
        let mut vec_iterator = a.bytes().to_vec().into_iter();
        assert_eq!(bs_iterator.index_of(b), vec_iterator.position(|x| x == b), "bytes={:?}, b={b}", a.bytes());
        assert_eq!(bs_iterator.collect::<Vec<u8>>(), vec_iterator.collect::<Vec<u8>>(), "rest, bytes={:?}", a.bytes());
      });
    }

    // "calling toSeq" (L3093)
    #[test]
    fn calling_to_seq() {
      check("ByteStringIterator behave like a buffered Vector Iterator when calling toSeq", |input| {
        let a = input.byte_string();
        like_vec_it(&a, true, |it| it.collect::<Vec<u8>>());
      });
    }

    // "calling foreach" (L3098). The sum adds the bytes as signed `Byte`s.
    #[test]
    fn calling_foreach() {
      check("ByteStringIterator behave like a buffered Vector Iterator when calling foreach", |input| {
        let a = input.byte_string();
        like_vec_it(&a, true, |it| {
          let mut acc = 0i32;
          it.for_each(|x| acc += i32::from(x as i8));
          acc
        });
      });
    }

    // "calling foldLeft" (L3105)
    #[test]
    fn calling_fold_left() {
      check("ByteStringIterator behave like a buffered Vector Iterator when calling foldLeft", |input| {
        let a = input.byte_string();
        like_vec_it(&a, true, |it| it.fold(0i32, |acc, x| acc + i32::from(x as i8)));
      });
    }

    // "calling toArray" (L3110)
    #[test]
    fn calling_to_array() {
      check("ByteStringIterator behave like a buffered Vector Iterator when calling toArray", |input| {
        let a = input.byte_string();
        like_vec_it(&a, true, |it| it.collect::<Vec<u8>>());
      });
    }

    // "calling slice" (L3116)
    #[test]
    fn calling_slice() {
      check("ByteStringIterator behave like a buffered Vector Iterator when calling slice", |input| {
        let (xs, from, until) = input.byte_string_slice();
        like_vec_it(&xs, false, |it| it.skip(from).take(until - from).collect::<Vec<u8>>());
      });
    }

    // "calling head" (L3038). `head` consumes nothing.
    #[test]
    fn calling_head() {
      check("ByteStringIterator behave like a buffered Vector Iterator when calling head", |input| {
        let a = input.byte_string();
        if a.bytes().is_empty() {
          return;
        }
        let iterator = a.value.iterator();
        assert_eq!(iterator.head(), a.bytes().first().copied());
        assert_eq!(iterator.collect::<Vec<u8>>(), a.bytes());
      });
    }

    // "calling hasNext" (L3048)
    #[test]
    fn calling_has_next() {
      check("ByteStringIterator behave like a buffered Vector Iterator when calling hasNext", |input| {
        let a = input.byte_string();
        let iterator = a.value.iterator();
        assert_eq!(iterator.has_next(), !a.bytes().is_empty());
        assert_eq!(iterator.collect::<Vec<u8>>(), a.bytes());
      });
    }

    // "calling span" (L3067)
    #[test]
    fn calling_span() {
      check("ByteStringIterator behave like a buffered Vector Iterator when calling span", |input| {
        let (a, b) = (input.byte_string(), input.byte());
        let (prefix, rest) = a.value.iterator().span(|x| x != b);
        let split = a.bytes().iter().position(|&x| x == b).unwrap_or(a.len());
        assert_eq!(
          (prefix.collect::<Vec<u8>>(), rest.collect::<Vec<u8>>()),
          (a.bytes()[..split].to_vec(), a.bytes()[split..].to_vec())
        );
      });
    }

    // Scala's `copyToArray(xs, start, len)`: copies `min(len, left, xs.length - start)`.
    fn vec_copy_to_array(source: &[u8], array: &mut [u8], start: usize, len: usize) {
      let n = len.min(source.len()).min(array.len().saturating_sub(start));
      array[start..start + n].copy_from_slice(&source[..n]);
    }

    // "calling copyToArray" (L3138)
    #[test]
    fn calling_copy_to_array() {
      check("ByteStringIterator behave like a buffered Vector Iterator when calling copyToArray", |input| {
        let (xs, from, until) = input.byte_string_slice();
        let mut array = vec![0u8; xs.len()];
        xs.value.iterator().slice(from, until).copy_to_array(&mut array, from, until);
        let mut expected = vec![0u8; xs.len()];
        vec_copy_to_array(&xs.bytes()[from..until], &mut expected, from, until);
        assert_eq!(array, expected);
      });
    }

    // "calling take and drop" (L3127)
    #[test]
    fn calling_take_and_drop() {
      check("ByteStringIterator behave like a buffered Vector Iterator when calling take and drop", |input| {
        let (xs, from, until) = input.byte_string_slice();
        like_vec_it(&xs, false, |it| it.skip(from).take(until - from).collect::<Vec<u8>>());
      });
    }
  }

  // "function as expected" when (L3152)
  mod function_as_expected {
    use super::*;

    // "getting Bytes, using getByte and getBytes" (L3153)
    #[test]
    fn getting_bytes_using_get_byte_and_get_bytes() {
      check("ByteStringIterator function as expected when getting Bytes, using getByte and getBytes", |input| {
        let (bytes, from, to) = input.byte_string_slice();
        let mut iterator = bytes.value.iterator();
        let mut output = vec![0u8; bytes.len()];
        for slot in &mut output[..from] {
          *slot = iterator.next().expect("getByte");
        }
        iterator.get_bytes_into(&mut output[from..to]).expect("getBytes");
        for slot in &mut output[to..] {
          *slot = iterator.next().expect("getByte");
        }
        assert_eq!(output, bytes.bytes());
        assert!(!iterator.has_next());
      });
    }

    // "getting Bytes with a given length" (L3166)
    #[test]
    fn getting_bytes_with_a_given_length() {
      check("ByteStringIterator function as expected when getting Bytes with a given length", |input| {
        let (bytes, _, _) = input.byte_string_slice();
        let mut iterator = bytes.value.iterator();
        assert_eq!(iterator.get_bytes(bytes.len()), Some(bytes.bytes().to_vec()));
        assert!(!iterator.has_next());
      });
    }

    // "getting ByteString with a given length" (L3174)
    #[test]
    fn getting_byte_string_with_a_given_length() {
      check("ByteStringIterator function as expected when getting ByteString with a given length", |input| {
        let (bytes, _, _) = input.byte_string_slice();
        let mut iterator = bytes.value.iterator();
        assert_eq!(iterator.get_byte_string(bytes.len()), Some(bytes.value));
        assert!(!iterator.has_next());
      });
    }

    // "getting Bytes, using the InputStream wrapper" (L3182). The original makes a
    // new stream from the same iterator each time; the streams share its position.
    // `read`'s `-1` is `None`.
    #[test]
    fn getting_bytes_using_the_input_stream_wrapper() {
      check("ByteStringIterator function as expected when getting Bytes, using the InputStream wrapper", |input| {
        let (bytes, from, to) = input.byte_string_slice();
        let n = bytes.len();
        let a = from.min(n);
        let b = a.max(to).min(n);
        let mut iterator = bytes.value.iterator();
        let mut output = vec![0u8; n];
        iterator.as_input_stream().skip(a);
        let to_read = b - a;
        let mut n_read = 0;
        while n_read < to_read {
          match iterator.as_input_stream().read_range(&mut output, a + n_read, to_read - n_read).expect("range") {
            | Some(count) => n_read += count,
            | None => panic!("Unexpected EOF"),
          }
        }
        for slot in &mut output[b..] {
          *slot = iterator.as_input_stream().read().expect("read");
        }
        assert_eq!(output[a..], bytes.bytes()[a..]);
        assert_eq!(iterator.as_input_stream().read(), None);
        if !output.is_empty() {
          assert_eq!(iterator.as_input_stream().read_range(&mut output, 0, 1), Ok(None));
        }
      });
    }

    // "copying chunks to an array" (L3348)
    #[test]
    fn copying_chunks_to_an_array() {
      let mut iterator = copy_of(b"123").concat(&copy_of(b"456")).iterator();
      let mut array = [0u8; 6];
      iterator.copy_to_array(&mut array, 0, 2);
      iterator.copy_to_array(&mut array, 2, 2);
      iterator.copy_to_array(&mut array, 4, 2);
      assert_eq!(&array, b"123456");
    }

    // "calling copyToArray with length passing end of destination" (L3357)
    #[test]
    fn calling_copy_to_array_with_length_passing_end_of_destination() {
      let mut iterator = copy_of(&[1, 2]).concat(&copy_of(&[3])).concat(&copy_of(&[4])).iterator();
      let mut array = [0u8; 3];
      iterator.copy_to_array(&mut array, 2, 2);
      assert_eq!(array, [0, 0, 1]);
    }

    // "calling copyToBuffer" (L3210)
    #[test]
    fn calling_copy_to_buffer() {
      check("ByteStringIterator function as expected when calling copyToBuffer", |input| {
        let bytes = input.byte_string();
        let mut buffer = vec![0u8; bytes.len()];
        assert_eq!(bytes.value.copy_to_buffer(&mut buffer), bytes.len());
        assert_eq!(buffer, bytes.bytes());
      });
    }
  }

  // "decode data correctly" when (L3366)
  mod decode_data_correctly {
    use fraktor_actor_kernel::kernel::bytes::byte_iterator::ByteOrder;

    use super::*;

    // `testShortDecoding` (L238-L251) and the others. The original's reference
    // comes from `ByteBuffer`; here from `from_be_bytes` and `from_le_bytes`.
    // Floating point numbers compare by their bits.
    macro_rules! decoding_test {
      ($case:literal, $ty:ty, $size:literal, $get:ident, $gets:ident, $order:expr, $bits:expr) => {
        check(concat!("ByteStringIterator decode data correctly when ", $case), |input| {
          let (bytes, from, until) = input.byte_string_slice();
          let order = $order;
          let data = bytes.bytes();
          let (n, a, b) = (data.len() / $size, from / $size, until / $size);
          let reference: Vec<$ty> = data
            .chunks_exact($size)
            .map(|chunk| {
              let raw = chunk.try_into().expect("size");
              match order {
                | ByteOrder::BigEndian => <$ty>::from_be_bytes(raw),
                | ByteOrder::LittleEndian => <$ty>::from_le_bytes(raw),
              }
            })
            .collect();
          let mut iterator = bytes.value.iterator();
          let mut decoded: Vec<$ty> = vec![Default::default(); n];
          for slot in &mut decoded[..a] {
            *slot = iterator.$get(order).expect("get");
          }
          iterator.$gets(&mut decoded[a..b], order).expect("bulk get");
          for slot in &mut decoded[b..] {
            *slot = iterator.$get(order).expect("get");
          }
          let bits = $bits;
          assert_eq!(decoded.iter().map(bits).collect::<Vec<_>>(), reference.iter().map(bits).collect::<Vec<_>>());
          assert_eq!(iterator.collect::<Vec<u8>>(), data[n * $size..]);
        });
      };
    }

    // "decoding Short in big-endian" (L3367)
    #[test]
    fn decoding_short_in_big_endian() {
      decoding_test!("decoding Short in big-endian", i16, 2, get_short, get_shorts, ByteOrder::BigEndian, |v: &i16| *v);
    }
    // "decoding Short in little-endian" (L3372)
    #[test]
    fn decoding_short_in_little_endian() {
      decoding_test!(
        "decoding Short in little-endian",
        i16,
        2,
        get_short,
        get_shorts,
        ByteOrder::LittleEndian,
        |v: &i16| *v
      );
    }
    // "decoding Int in big-endian" (L3377)
    #[test]
    fn decoding_int_in_big_endian() {
      decoding_test!("decoding Int in big-endian", i32, 4, get_int, get_ints, ByteOrder::BigEndian, |v: &i32| *v);
    }
    // "decoding Int in little-endian" (L3382)
    #[test]
    fn decoding_int_in_little_endian() {
      decoding_test!("decoding Int in little-endian", i32, 4, get_int, get_ints, ByteOrder::LittleEndian, |v: &i32| *v);
    }
    // "decoding Long in big-endian" (L3387)
    #[test]
    fn decoding_long_in_big_endian() {
      decoding_test!("decoding Long in big-endian", i64, 8, get_long, get_longs, ByteOrder::BigEndian, |v: &i64| *v);
    }
    // "decoding Long in little-endian" (L3392)
    #[test]
    fn decoding_long_in_little_endian() {
      decoding_test!(
        "decoding Long in little-endian",
        i64,
        8,
        get_long,
        get_longs,
        ByteOrder::LittleEndian,
        |v: &i64| *v
      );
    }
    // "decoding Float in big-endian" (L3397)
    #[test]
    fn decoding_float_in_big_endian() {
      decoding_test!("decoding Float in big-endian", f32, 4, get_float, get_floats, ByteOrder::BigEndian, |v: &f32| v
        .to_bits());
    }
    // "decoding Float in little-endian" (L3402)
    #[test]
    fn decoding_float_in_little_endian() {
      decoding_test!(
        "decoding Float in little-endian",
        f32,
        4,
        get_float,
        get_floats,
        ByteOrder::LittleEndian,
        |v: &f32| v.to_bits()
      );
    }
    // "decoding Double in big-endian" (L3407)
    #[test]
    fn decoding_double_in_big_endian() {
      decoding_test!(
        "decoding Double in big-endian",
        f64,
        8,
        get_double,
        get_doubles,
        ByteOrder::BigEndian,
        |v: &f64| v.to_bits()
      );
    }
    // "decoding Double in little-endian" (L3412)
    #[test]
    fn decoding_double_in_little_endian() {
      decoding_test!(
        "decoding Double in little-endian",
        f64,
        8,
        get_double,
        get_doubles,
        ByteOrder::LittleEndian,
        |v: &f64| v.to_bits()
      );
    }
  }
}

// ---------------------------------------------------------------------------
// "A ByteStringBuilder" must (original L3420)

mod a_byte_string_builder {
  use super::*;

  // "function like a VectorBuilder" when (L3421)
  mod function_like_a_vector_builder {
    use super::*;

    // "adding various contents using ++= and +=" (L3422). `likeVecBld`
    // (L228-L236) runs the same additions on a `Vec`. `++=` of bytes is
    // `add_all`, `++=` of a byte string is `append`, and `+=` of one byte is
    // `add_all` of that byte.
    #[test]
    fn adding_various_contents_using_add_all_and_add_one() {
      check("ByteStringBuilder function like a VectorBuilder when adding various contents", |input| {
        // `arbitraryByteArray` (L130-L134): an array of the current size.
        let size = input.size;
        let array1 = input.bytes(size);
        let array2 = input.bytes(size);
        let (bs1, bs2, bs3) = (input.byte_string(), input.byte_string(), input.byte_string());
        let mut builder = ByteString::new_builder();
        builder.add_all(array1.iter().copied());
        bs1.value.iterator().for_each(|b| {
          builder.add_all([b]);
        });
        builder.append(&bs2.value);
        bs3.value.iterator().for_each(|b| {
          builder.add_all([b]);
        });
        builder.add_all(array2.iter().copied());
        let expected = [&array1[..], bs1.bytes(), bs2.bytes(), bs3.bytes(), &array2[..]].concat();
        assert_eq!(builder.result().to_vec(), expected);
      });
    }
  }

  // The cases of the builder that write numbers and bytes, and those of "A
  // ByteString" must (L2140) about the builder's temporary buffer.
  mod writing {
    use fraktor_actor_kernel::kernel::{bytes::byte_iterator::ByteOrder, bytes::byte_string::ByteStringBuilder};

    use super::*;

    fn order_bytes<const N: usize>(be: [u8; N], le: [u8; N], order: ByteOrder) -> [u8; N] {
      match order {
        | ByteOrder::BigEndian => be,
        | ByteOrder::LittleEndian => le,
      }
    }

    // `arbSlice` (L84-L90): an array of the current size, and `from` and `to` in it.
    fn array_slice<T>(input: &mut Gen, mut element: impl FnMut(&mut Gen) -> T) -> (Vec<T>, usize, usize) {
      let size = input.size;
      let data: Vec<T> = (0..size).map(|_| element(input)).collect();
      let from = input.choose(0, data.len());
      let to = input.choose(from, data.len());
      (data, from, to)
    }

    // "correctly handle sizeHint with value smaller than already committed bytes" (L2737).
    // The original's `sizeHint(-1)` has no `usize`; the `compile_fail` example on
    // `size_hint` stands in for it.
    #[test]
    fn handles_size_hint_with_value_smaller_than_already_committed_bytes() {
      let mut builder = ByteString::new_builder();
      builder.put_bytes(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
      builder.size_hint(3);
      builder.size_hint(0);
      assert_eq!(builder.result().len(), 10);
    }

    // "ByteStringBuilder.result hands over a mostly used temp buffer without copying" (L2835)
    #[test]
    fn result_hands_over_a_mostly_used_temp_buffer_without_copying() {
      let mut builder = ByteString::new_builder();
      builder.size_hint(64);
      let data: Vec<u8> = (0..40).collect();
      builder.put_bytes(&data);
      let result = builder.result();
      assert_eq!(result.to_vec(), data);
      assert!(!result.is_compact());
    }

    // "ByteStringBuilder.result hands over an exactly filled temp buffer without copying" (L2846)
    #[test]
    fn result_hands_over_an_exactly_filled_temp_buffer_without_copying() {
      let mut builder = ByteString::new_builder();
      builder.size_hint(64);
      let data: Vec<u8> = (0..64).collect();
      builder.put_bytes(&data);
      let result = builder.result();
      assert_eq!(result.to_vec(), data);
      assert!(result.is_compact());
    }

    // "ByteStringBuilder.result copies when only a small part of the temp buffer is used" (L2856)
    #[test]
    fn result_copies_when_only_a_small_part_of_the_temp_buffer_is_used() {
      let mut builder = ByteString::new_builder();
      builder.size_hint(64);
      let data: Vec<u8> = (0..10).collect();
      builder.put_bytes(&data);
      let result = builder.result();
      assert_eq!(result.to_vec(), data);
      assert!(result.is_compact());
      assert_eq!(result.to_array_unsafe().len(), 10);
    }

    // "ByteStringBuilder.result is not affected by later writes to the builder" (L2868)
    #[test]
    fn result_is_not_affected_by_later_writes_to_the_builder() {
      let mut builder = ByteString::new_builder();
      builder.size_hint(64);
      builder.put_bytes(&[1; 40]);
      let first = builder.result();
      builder.clear();
      builder.put_bytes(&[2; 40]);
      let second = builder.result();
      assert_eq!(first.to_vec(), [1; 40]);
      assert_eq!(second.to_vec(), [2; 40]);
    }

    // "ByteStringBuilder.result returns the written bytes for any fill level of the temp buffer" (L2881)
    #[test]
    fn result_returns_the_written_bytes_for_any_fill_level_of_the_temp_buffer() {
      for n in 0..=200usize {
        let mut builder = ByteString::new_builder();
        builder.size_hint(128);
        let data: Vec<u8> = (0..n).map(|i| (i % 128) as u8).collect();
        builder.put_bytes(&data);
        assert_eq!(builder.result().to_vec(), data, "n={n}");
      }
    }

    // "ByteStringBuilder.sizeHint does not shrink existing capacity" (L2891)
    #[test]
    fn size_hint_does_not_shrink_existing_capacity() {
      let mut builder = ByteString::new_builder();
      builder.size_hint(100);
      builder.put_byte(42);
      builder.size_hint(10);
      builder.size_hint(0);
      assert_eq!(builder.result().to_vec(), [42]);
    }

    // "putting Bytes, using putByte and putBytes" (L3439)
    #[test]
    fn putting_bytes_using_put_byte_and_put_bytes() {
      check("ByteStringBuilder function as expected when putting Bytes, using putByte and putBytes", |input| {
        let (data, from, to) = array_slice(input, Gen::byte);
        let mut builder = ByteString::new_builder();
        for &b in &data[..from] {
          builder.put_byte(b);
        }
        builder.put_bytes(&data[from..to]);
        for &b in &data[to..] {
          builder.put_byte(b);
        }
        assert_eq!(builder.result().to_vec(), data);
      });
    }

    // "putting Bytes, using the OutputStream wrapper" (L3451)
    #[test]
    fn putting_bytes_using_the_output_stream_wrapper() {
      check("ByteStringBuilder function as expected when putting Bytes, using the OutputStream wrapper", |input| {
        let (data, from, to) = array_slice(input, Gen::byte);
        let mut builder = ByteString::new_builder();
        for &b in &data[..from] {
          builder.as_output_stream().write(i32::from(b as i8));
        }
        builder.as_output_stream().write_range(&data, from, to - from);
        for &b in &data[to..] {
          builder.as_output_stream().write(i32::from(b as i8));
        }
        assert_eq!(builder.result().to_vec(), data);
      });
    }

    // `testShortEncoding` (L290-L301) and the others. The reference comes from
    // `to_be_bytes` and `to_le_bytes` where the original uses `ByteBuffer`.
    macro_rules! encoding_test {
      ($case:literal, $ty:ty, $element:expr, $put:ident, $puts:ident, $order:expr) => {
        check(concat!("ByteStringBuilder encode data correctly when ", $case), |input| {
          let order = $order;
          let (data, from, to) = array_slice(input, $element);
          let reference: Vec<u8> =
            data.iter().flat_map(|v: &$ty| order_bytes(v.to_be_bytes(), v.to_le_bytes(), order)).collect();
          let mut builder = ByteString::new_builder();
          for &v in &data[..from] {
            builder.$put(v, order);
          }
          builder.$puts(&data[from..to], order);
          for &v in &data[to..] {
            builder.$put(v, order);
          }
          assert_eq!(builder.result().to_vec(), reference);
        });
      };
    }

    // "encoding Short in big-endian" (L3465)
    #[test]
    fn encoding_short_in_big_endian() {
      encoding_test!(
        "encoding Short in big-endian",
        i16,
        |g: &mut Gen| g.random.next_u64() as i16,
        put_short,
        put_shorts,
        ByteOrder::BigEndian
      );
    }
    // "encoding Short in little-endian" (L3470)
    #[test]
    fn encoding_short_in_little_endian() {
      encoding_test!(
        "encoding Short in little-endian",
        i16,
        |g: &mut Gen| g.random.next_u64() as i16,
        put_short,
        put_shorts,
        ByteOrder::LittleEndian
      );
    }
    // "encoding Int in big-endian" (L3475)
    #[test]
    fn encoding_int_in_big_endian() {
      encoding_test!(
        "encoding Int in big-endian",
        i32,
        |g: &mut Gen| g.random.next_u64() as i32,
        put_int,
        put_ints,
        ByteOrder::BigEndian
      );
    }
    // "encoding Int in little-endian" (L3480)
    #[test]
    fn encoding_int_in_little_endian() {
      encoding_test!(
        "encoding Int in little-endian",
        i32,
        |g: &mut Gen| g.random.next_u64() as i32,
        put_int,
        put_ints,
        ByteOrder::LittleEndian
      );
    }
    // "encoding Long in big-endian" (L3485)
    #[test]
    fn encoding_long_in_big_endian() {
      encoding_test!(
        "encoding Long in big-endian",
        i64,
        |g: &mut Gen| g.random.next_u64() as i64,
        put_long,
        put_longs,
        ByteOrder::BigEndian
      );
    }
    // "encoding Long in little-endian" (L3490)
    #[test]
    fn encoding_long_in_little_endian() {
      encoding_test!(
        "encoding Long in little-endian",
        i64,
        |g: &mut Gen| g.random.next_u64() as i64,
        put_long,
        put_longs,
        ByteOrder::LittleEndian
      );
    }
    // "encoding Float in big-endian" (L3505)
    #[test]
    fn encoding_float_in_big_endian() {
      encoding_test!(
        "encoding Float in big-endian",
        f32,
        |g: &mut Gen| f32::from_bits(g.random.next_u64() as u32),
        put_float,
        put_floats,
        ByteOrder::BigEndian
      );
    }
    // "encoding Float in little-endian" (L3510)
    #[test]
    fn encoding_float_in_little_endian() {
      encoding_test!(
        "encoding Float in little-endian",
        f32,
        |g: &mut Gen| f32::from_bits(g.random.next_u64() as u32),
        put_float,
        put_floats,
        ByteOrder::LittleEndian
      );
    }
    // "encoding Double in big-endian" (L3515)
    #[test]
    fn encoding_double_in_big_endian() {
      encoding_test!(
        "encoding Double in big-endian",
        f64,
        |g: &mut Gen| f64::from_bits(g.random.next_u64()),
        put_double,
        put_doubles,
        ByteOrder::BigEndian
      );
    }
    // "encoding Double in little-endian" (L3520)
    #[test]
    fn encoding_double_in_little_endian() {
      encoding_test!(
        "encoding Double in little-endian",
        f64,
        |g: &mut Gen| f64::from_bits(g.random.next_u64()),
        put_double,
        put_doubles,
        ByteOrder::LittleEndian
      );
    }

    // `testLongPartEncoding` (L329-L344) on `arbitraryLongArrayNumBytes` (L173-L181).
    fn check_long_part_encoding(input: &mut Gen, order: ByteOrder) {
      let (data, from, until) = array_slice(input, |g: &mut Gen| g.random.next_u64() as i64);
      let data = &data[from..until];
      let n_bytes = input.choose(0, 8);
      let reference: Vec<u8> = data
        .iter()
        .flat_map(|v| {
          let bytes = order_bytes(v.to_be_bytes(), v.to_le_bytes(), order);
          match order {
            | ByteOrder::LittleEndian => bytes[..n_bytes].to_vec(),
            | ByteOrder::BigEndian => bytes[8 - n_bytes..].to_vec(),
          }
        })
        .collect();
      let mut builder = ByteString::new_builder();
      for &v in data {
        builder.put_long_part(v, n_bytes, order);
      }
      assert_eq!(builder.result().to_vec(), reference);
    }

    // "encoding LongPart in big-endian" (L3495)
    #[test]
    fn encoding_long_part_in_big_endian() {
      check("ByteStringBuilder encode data correctly when encoding LongPart in big-endian", |input| {
        check_long_part_encoding(input, ByteOrder::BigEndian);
      });
    }

    // "encoding LongPart in little-endian" (L3500)
    #[test]
    fn encoding_long_part_in_little_endian() {
      check("ByteStringBuilder encode data correctly when encoding LongPart in little-endian", |input| {
        check_long_part_encoding(input, ByteOrder::LittleEndian);
      });
    }

    // Not a case of the original spec: `putLongPart` (ByteString.scala L3402-L3415)
    // checks no upper bound on `n`. The JVM takes a `Long` shift distance modulo
    // 64, so past 8 bytes the bytes of `x` repeat. The expected bytes are those of
    // Pekko 2.0.0's own `putLongPart`.
    #[test]
    fn long_part_of_more_than_eight_bytes_repeats_the_bytes() {
      let x = 0x0102_0304_0506_0708;
      check_put(
        |b| {
          b.put_long_part(x, 9, ByteOrder::BigEndian);
        },
        &[8, 1, 2, 3, 4, 5, 6, 7, 8],
      );
      check_put(
        |b| {
          b.put_long_part(x, 9, ByteOrder::LittleEndian);
        },
        &[8, 7, 6, 5, 4, 3, 2, 1, 8],
      );
      check_put(
        |b| {
          b.put_long_part(x, 10, ByteOrder::BigEndian);
        },
        &[7, 8, 1, 2, 3, 4, 5, 6, 7, 8],
      );
      check_put(
        |b| {
          b.put_long_part(x, 10, ByteOrder::LittleEndian);
        },
        &[8, 7, 6, 5, 4, 3, 2, 1, 8, 7],
      );
    }

    // The same for every length, after bytes already added. The model is the
    // shift arithmetic of the original.
    #[test]
    fn long_part_of_any_length_matches_the_shifts_of_pekko() {
      check("putLongPart of any length matches the shifts of Pekko", |input| {
        let x = input.random.next_u64() as i64;
        let n = input.choose(0, 1024);
        let len = u32::try_from(n).expect("a length up to 1024");
        for order in [ByteOrder::BigEndian, ByteOrder::LittleEndian] {
          let shifts = (0..len).map(|i| match order {
            | ByteOrder::BigEndian => len * 8 - 8 - 8 * i,
            | ByteOrder::LittleEndian => 8 * i,
          });
          let expected: Vec<u8> = [0xAA].into_iter().chain(shifts.map(|shift| x.wrapping_shr(shift) as u8)).collect();
          let mut builder = ByteString::new_builder();
          builder.put_byte(0xAA).put_long_part(x, n, order);
          assert_eq!(builder.result().to_vec(), expected, "x={x:#x} n={n} order={order:?}");
        }
      });
    }

    // The largest length ends in the capacity check of `Vec` before anything is
    // allocated, not in an endless doubling of the buffer.
    #[test]
    #[should_panic(expected = "capacity overflow")]
    fn long_part_of_the_largest_length_ends_in_a_capacity_overflow() {
      let mut builder = ByteString::new_builder();
      builder.put_byte(0xAA).put_long_part(1, usize::MAX, ByteOrder::BigEndian);
    }

    // "have correct empty info" when (L3527), "is nonEmpty" (L3533)
    #[test]
    fn is_non_empty() {
      check("ByteStringBuilder have correct empty info when is nonEmpty", |_| {
        let mut builder = ByteString::new_builder();
        builder.put_byte(1);
        assert!(!builder.is_empty());
      });
    }

    // The fixed cases of `putInt`, `putLong`, `putFloat`, `putDouble` and `putShort`.
    // `expected` is the original's `Seq[Byte]`.
    fn check_put(put: impl FnOnce(&mut ByteStringBuilder), expected: &[u8]) {
      let mut builder = ByteString::new_builder();
      put(&mut builder);
      assert_eq!(builder.result().to_vec(), expected);
    }

    fn check_put_length(put: impl FnOnce(&mut ByteStringBuilder), len: usize) {
      let mut builder = ByteString::new_builder();
      put(&mut builder);
      assert_eq!(builder.len(), len);
      assert_eq!(builder.result().len(), len);
    }

    use ByteOrder::{BigEndian as BE, LittleEndian as LE};

    // "putInt" when (L3541)
    mod put_int {
      use super::*;

      // "big-endian" (L3542)
      #[test]
      fn big_endian() {
        check_put(
          |b| {
            b.put_int(0x01020304, BE);
          },
          &[1, 2, 3, 4],
        );
      }
      // "little-endian" (L3547)
      #[test]
      fn little_endian() {
        check_put(
          |b| {
            b.put_int(0x01020304, LE);
          },
          &[4, 3, 2, 1],
        );
      }
      // "max value big-endian" (L3552)
      #[test]
      fn max_value_big_endian() {
        check_put(
          |b| {
            b.put_int(i32::MAX, BE);
          },
          &[0x7f, 0xff, 0xff, 0xff],
        );
      }
      // "min value big-endian" (L3557)
      #[test]
      fn min_value_big_endian() {
        check_put(
          |b| {
            b.put_int(i32::MIN, BE);
          },
          &[0x80, 0, 0, 0],
        );
      }
      // "max value little-endian" (L3562)
      #[test]
      fn max_value_little_endian() {
        check_put(
          |b| {
            b.put_int(i32::MAX, LE);
          },
          &[0xff, 0xff, 0xff, 0x7f],
        );
      }
      // "min value little-endian" (L3567)
      #[test]
      fn min_value_little_endian() {
        check_put(
          |b| {
            b.put_int(i32::MIN, LE);
          },
          &[0, 0, 0, 0x80],
        );
      }
      // "result has length 4" (L3572)
      #[test]
      fn result_has_length_4() {
        check_put_length(
          |b| {
            b.put_int(42, BE);
          },
          4,
        );
      }
      // "multiple puts accumulate correctly" (L3578)
      #[test]
      fn multiple_puts_accumulate_correctly() {
        check_put(
          |b| {
            b.put_int(0x01020304, BE);
            b.put_int(0x05060708, BE);
          },
          &[1, 2, 3, 4, 5, 6, 7, 8],
        );
      }
      // "round-trips with ByteBuffer big-endian" (L3584)
      #[test]
      fn round_trips_with_byte_buffer_big_endian() {
        check("putInt round-trips with ByteBuffer big-endian", |input| {
          let value = input.random.next_u64() as i32;
          check_put(
            |b| {
              b.put_int(value, BE);
            },
            &value.to_be_bytes(),
          );
        });
      }
      // "round-trips with ByteBuffer little-endian" (L3593)
      #[test]
      fn round_trips_with_byte_buffer_little_endian() {
        check("putInt round-trips with ByteBuffer little-endian", |input| {
          let value = input.random.next_u64() as i32;
          check_put(
            |b| {
              b.put_int(value, LE);
            },
            &value.to_le_bytes(),
          );
        });
      }
    }

    // "putLong" when (L3604)
    mod put_long {
      use super::*;

      // "big-endian" (L3605)
      #[test]
      fn big_endian() {
        check_put(
          |b| {
            b.put_long(0x0102030405060708, BE);
          },
          &[1, 2, 3, 4, 5, 6, 7, 8],
        );
      }
      // "little-endian" (L3611)
      #[test]
      fn little_endian() {
        check_put(
          |b| {
            b.put_long(0x0102030405060708, LE);
          },
          &[8, 7, 6, 5, 4, 3, 2, 1],
        );
      }
      // "max value big-endian" (L3617)
      #[test]
      fn max_value_big_endian() {
        check_put(
          |b| {
            b.put_long(i64::MAX, BE);
          },
          &[0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff],
        );
      }
      // "min value big-endian" (L3623)
      #[test]
      fn min_value_big_endian() {
        check_put(
          |b| {
            b.put_long(i64::MIN, BE);
          },
          &[0x80, 0, 0, 0, 0, 0, 0, 0],
        );
      }
      // "max value little-endian" (L3629)
      #[test]
      fn max_value_little_endian() {
        check_put(
          |b| {
            b.put_long(i64::MAX, LE);
          },
          &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f],
        );
      }
      // "min value little-endian" (L3635)
      #[test]
      fn min_value_little_endian() {
        check_put(
          |b| {
            b.put_long(i64::MIN, LE);
          },
          &[0, 0, 0, 0, 0, 0, 0, 0x80],
        );
      }
      // "result has length 8" (L3641)
      #[test]
      fn result_has_length_8() {
        check_put_length(
          |b| {
            b.put_long(42, BE);
          },
          8,
        );
      }
      // "multiple puts accumulate correctly" (L3647)
      #[test]
      fn multiple_puts_accumulate_correctly() {
        check_put(
          |b| {
            b.put_long(0x0102030405060708, BE);
            b.put_long(0x090A0B0C0D0E0F10, BE);
          },
          &(1..=16).collect::<Vec<u8>>(),
        );
      }
      // "round-trips with ByteBuffer big-endian" (L3655)
      #[test]
      fn round_trips_with_byte_buffer_big_endian() {
        check("putLong round-trips with ByteBuffer big-endian", |input| {
          let value = input.random.next_u64() as i64;
          check_put(
            |b| {
              b.put_long(value, BE);
            },
            &value.to_be_bytes(),
          );
        });
      }
      // "round-trips with ByteBuffer little-endian" (L3664)
      #[test]
      fn round_trips_with_byte_buffer_little_endian() {
        check("putLong round-trips with ByteBuffer little-endian", |input| {
          let value = input.random.next_u64() as i64;
          check_put(
            |b| {
              b.put_long(value, LE);
            },
            &value.to_le_bytes(),
          );
        });
      }
    }

    // `putFloat` and `putDouble`: the original builds the reference with `ByteBuffer`,
    // here with `to_be_bytes` and `to_le_bytes`. Each `mod` holds the 11 cases of
    // its `when` block in the original's order.
    // "putFloat" when (L3675): L3676, L3683, L3690, L3697, L3704, L3711, L3718,
    // L3725, L3731, L3742, L3751
    mod put_float {
      use super::*;

      // "big-endian"
      #[test]
      fn big_endian() {
        check_put(
          |b| {
            b.put_float(1.0f32, BE);
          },
          &<f32>::to_be_bytes(1.0f32),
        );
      }
      // "little-endian"
      #[test]
      fn little_endian() {
        check_put(
          |b| {
            b.put_float(1.0f32, LE);
          },
          &<f32>::to_le_bytes(1.0f32),
        );
      }
      // "max value big-endian"
      #[test]
      fn max_value_big_endian() {
        check_put(
          |b| {
            b.put_float(<f32>::MAX, BE);
          },
          &<f32>::MAX.to_be_bytes(),
        );
      }
      // "min value big-endian"
      #[test]
      fn min_value_big_endian() {
        check_put(
          |b| {
            b.put_float(<f32>::MIN, BE);
          },
          &<f32>::MIN.to_be_bytes(),
        );
      }
      // "max value little-endian"
      #[test]
      fn max_value_little_endian() {
        check_put(
          |b| {
            b.put_float(<f32>::MAX, LE);
          },
          &<f32>::MAX.to_le_bytes(),
        );
      }
      // "min value little-endian"
      #[test]
      fn min_value_little_endian() {
        check_put(
          |b| {
            b.put_float(<f32>::MIN, LE);
          },
          &<f32>::MIN.to_le_bytes(),
        );
      }
      // "NaN big-endian": the raw bits of NaN, most significant first
      #[test]
      fn nan_big_endian() {
        check_put(
          |b| {
            b.put_float(<f32>::NAN, BE);
          },
          &<f32>::NAN.to_bits().to_be_bytes(),
        );
      }
      // "result has length N"
      #[test]
      fn result_has_length() {
        check_put_length(
          |b| {
            b.put_float(42.0, BE);
          },
          4,
        );
      }
      // "multiple puts accumulate correctly"
      #[test]
      fn multiple_puts_accumulate_correctly() {
        let mut builder = ByteString::new_builder();
        builder.put_float(1.0f32, BE);
        builder.put_float(2.0f32, BE);
        assert_eq!(builder.len(), 2 * 4);
        assert_eq!(builder.result().to_vec(), [<f32>::to_be_bytes(1.0f32), <f32>::to_be_bytes(2.0f32)].concat());
      }
      // "round-trips with ByteBuffer big-endian"
      #[test]
      fn round_trips_with_byte_buffer_big_endian() {
        check(concat!("putFloat", " round-trips with ByteBuffer big-endian"), |input| {
          let value = <f32>::from_bits(input.random.next_u64() as u32);
          check_put(
            |b| {
              b.put_float(value, BE);
            },
            &value.to_be_bytes(),
          );
        });
      }
      // "round-trips with ByteBuffer little-endian"
      #[test]
      fn round_trips_with_byte_buffer_little_endian() {
        check(concat!("putFloat", " round-trips with ByteBuffer little-endian"), |input| {
          let value = <f32>::from_bits(input.random.next_u64() as u32);
          check_put(
            |b| {
              b.put_float(value, LE);
            },
            &value.to_le_bytes(),
          );
        });
      }
    }

    // "putDouble" when (L3762): L3763, L3770, L3777, L3784, L3791, L3798, L3805,
    // L3814, L3820, L3831, L3840
    mod put_double {
      use super::*;

      // "big-endian"
      #[test]
      fn big_endian() {
        check_put(
          |b| {
            b.put_double(1.0f64, BE);
          },
          &<f64>::to_be_bytes(1.0f64),
        );
      }
      // "little-endian"
      #[test]
      fn little_endian() {
        check_put(
          |b| {
            b.put_double(1.0f64, LE);
          },
          &<f64>::to_le_bytes(1.0f64),
        );
      }
      // "max value big-endian"
      #[test]
      fn max_value_big_endian() {
        check_put(
          |b| {
            b.put_double(<f64>::MAX, BE);
          },
          &<f64>::MAX.to_be_bytes(),
        );
      }
      // "min value big-endian"
      #[test]
      fn min_value_big_endian() {
        check_put(
          |b| {
            b.put_double(<f64>::MIN, BE);
          },
          &<f64>::MIN.to_be_bytes(),
        );
      }
      // "max value little-endian"
      #[test]
      fn max_value_little_endian() {
        check_put(
          |b| {
            b.put_double(<f64>::MAX, LE);
          },
          &<f64>::MAX.to_le_bytes(),
        );
      }
      // "min value little-endian"
      #[test]
      fn min_value_little_endian() {
        check_put(
          |b| {
            b.put_double(<f64>::MIN, LE);
          },
          &<f64>::MIN.to_le_bytes(),
        );
      }
      // "NaN big-endian": the raw bits of NaN, most significant first
      #[test]
      fn nan_big_endian() {
        check_put(
          |b| {
            b.put_double(<f64>::NAN, BE);
          },
          &<f64>::NAN.to_bits().to_be_bytes(),
        );
      }
      // "result has length N"
      #[test]
      fn result_has_length() {
        check_put_length(
          |b| {
            b.put_double(42.0, BE);
          },
          8,
        );
      }
      // "multiple puts accumulate correctly"
      #[test]
      fn multiple_puts_accumulate_correctly() {
        let mut builder = ByteString::new_builder();
        builder.put_double(1.0f64, BE);
        builder.put_double(2.0f64, BE);
        assert_eq!(builder.len(), 2 * 8);
        assert_eq!(builder.result().to_vec(), [<f64>::to_be_bytes(1.0f64), <f64>::to_be_bytes(2.0f64)].concat());
      }
      // "round-trips with ByteBuffer big-endian"
      #[test]
      fn round_trips_with_byte_buffer_big_endian() {
        check(concat!("putDouble", " round-trips with ByteBuffer big-endian"), |input| {
          let value = <f64>::from_bits(input.random.next_u64());
          check_put(
            |b| {
              b.put_double(value, BE);
            },
            &value.to_be_bytes(),
          );
        });
      }
      // "round-trips with ByteBuffer little-endian"
      #[test]
      fn round_trips_with_byte_buffer_little_endian() {
        check(concat!("putDouble", " round-trips with ByteBuffer little-endian"), |input| {
          let value = <f64>::from_bits(input.random.next_u64());
          check_put(
            |b| {
              b.put_double(value, LE);
            },
            &value.to_le_bytes(),
          );
        });
      }
    }

    // "putShort" when (L3851)
    mod put_short {
      use super::*;

      // "big-endian" (L3852)
      #[test]
      fn big_endian() {
        check_put(
          |b| {
            b.put_short(0x0102, BE);
          },
          &[1, 2],
        );
      }
      // "little-endian" (L3857)
      #[test]
      fn little_endian() {
        check_put(
          |b| {
            b.put_short(0x0102, LE);
          },
          &[2, 1],
        );
      }
      // "max value big-endian" (L3862)
      #[test]
      fn max_value_big_endian() {
        check_put(
          |b| {
            b.put_short(i16::MAX, BE);
          },
          &[0x7f, 0xff],
        );
      }
      // "min value big-endian" (L3867)
      #[test]
      fn min_value_big_endian() {
        check_put(
          |b| {
            b.put_short(i16::MIN, BE);
          },
          &[0x80, 0],
        );
      }
      // "max value little-endian" (L3872)
      #[test]
      fn max_value_little_endian() {
        check_put(
          |b| {
            b.put_short(i16::MAX, LE);
          },
          &[0xff, 0x7f],
        );
      }
      // "min value little-endian" (L3877)
      #[test]
      fn min_value_little_endian() {
        check_put(
          |b| {
            b.put_short(i16::MIN, LE);
          },
          &[0, 0x80],
        );
      }
      // "result has length 2" (L3882)
      #[test]
      fn result_has_length_2() {
        check_put_length(
          |b| {
            b.put_short(42, BE);
          },
          2,
        );
      }
      // "multiple puts accumulate correctly" (L3888)
      #[test]
      fn multiple_puts_accumulate_correctly() {
        check_put(
          |b| {
            b.put_short(0x0102, BE);
            b.put_short(0x0304, BE);
          },
          &[1, 2, 3, 4],
        );
      }
      // "round-trips with ByteBuffer big-endian" (L3894)
      #[test]
      fn round_trips_with_byte_buffer_big_endian() {
        check("putShort round-trips with ByteBuffer big-endian", |input| {
          let value = input.random.next_u64() as i16;
          check_put(
            |b| {
              b.put_short(value, BE);
            },
            &value.to_be_bytes(),
          );
        });
      }
      // "round-trips with ByteBuffer little-endian" (L3903)
      #[test]
      fn round_trips_with_byte_buffer_little_endian() {
        check("putShort round-trips with ByteBuffer little-endian", |input| {
          let value = input.random.next_u64() as i16;
          check_put(
            |b| {
              b.put_short(value, LE);
            },
            &value.to_le_bytes(),
          );
        });
      }
    }
  }

  // Not a case of the original: without `sizeHint` the temporary buffer grows
  // as Pekko's `ensureTempSize` does, from 16 bytes doubling, and `result`
  // hands it over, as a part of a larger buffer, only when the bytes fill more
  // than half of it (`clearTempForResult`).
  #[test]
  fn result_hands_over_the_buffer_only_when_more_than_half_of_it_is_used() {
    for (written, compact) in
      [(1, true), (5, true), (8, true), (9, false), (16, true), (17, false), (31, false), (32, true), (33, false)]
    {
      let mut builder = ByteString::new_builder();
      for byte in 0..written {
        builder.put_byte(byte as u8);
      }
      let result = builder.result();
      assert_eq!(result.len(), written);
      assert_eq!(result.is_compact(), compact, "written={written}");
    }
  }

  // "have correct empty info" when (L3527)
  mod have_correct_empty_info {
    use super::*;

    // "is empty" (L3528). `arbitraryByteStringBuilder` (L183) is a new
    // builder each time.
    #[test]
    fn is_empty() {
      check("ByteStringBuilder have correct empty info when is empty", |_| {
        assert!(ByteString::new_builder().is_empty());
      });
    }
  }
}
