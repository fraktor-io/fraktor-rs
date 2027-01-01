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

use super::{AttributePlace, CommonNameChoice, CommonNameEncoding, DerElement, ExactBytes, PeerSubjectVerdict};

const fn text(name: &str) -> ExactBytes<'_> {
  ExactBytes::new(name.as_bytes())
}

#[test]
fn bytes_are_only_themselves() {
  for name in ["", "a", "example.com"] {
    assert!(text(name).is(name.as_bytes()), "[{name}]");
  }
  for other in ["", "example.co", "example.comm", "Example.com", " example.com"] {
    assert!(!text("example.com").is(other.as_bytes()), "[{other}]");
    assert!(!text("example.com").is_among(&[other, "org"]), "[{other}]");
  }
  assert!(text("b").is_among(&["a", "b"]));
  assert!(!text("").is_among::<&str>(&[]));
}

/// `SessionVerifier.scala:59-78`.
#[test]
fn one_shared_name_is_enough() {
  let own = ["one.example.com", "example.com"];
  for (peer, verdict) in [
    (Some(["two.example.com", "example.com"].as_slice()), PeerSubjectVerdict::Accepted),
    (Some(&["one.example.com"]), PeerSubjectVerdict::Accepted),
    (Some(&["island.example.com", "EXAMPLE.COM"]), PeerSubjectVerdict::NoSharedName),
    (Some(&[]), PeerSubjectVerdict::NoSharedName),
    (None, PeerSubjectVerdict::NoCertificate),
  ] {
    assert_eq!(PeerSubjectVerdict::of(&own, peer), verdict, "{peer:?}");
  }
  assert_eq!(PeerSubjectVerdict::of(&[], Some(&own)), PeerSubjectVerdict::NoSharedName);
  assert_eq!(PeerSubjectVerdict::of::<&str>(&[], Some(&[])), PeerSubjectVerdict::NoSharedName);
}

/// The names of RFC 2253, 2.3, sort as `C`, `CN`, `DC`, `L`, `O`, `OU`, `ST`, `STREET`, `UID`.
#[test]
fn only_the_country_and_nameless_types_sort_before_the_common_name() {
  assert_eq!(AttributePlace::of(ExactBytes::new(&[0x55, 4, 3])), AttributePlace::CommonName);
  for number in [7, 8, 9, 10, 11] {
    assert_eq!(AttributePlace::of(ExactBytes::new(&[0x55, 4, number])), AttributePlace::AfterCommonName, "{number}");
  }
  for number in [1, 25] {
    let identifier = [9, 0x92, 0x26, 0x89, 0x93, 0xF2, 0x2C, 0x64, 1, number];
    assert_eq!(AttributePlace::of(ExactBytes::new(&identifier)), AttributePlace::AfterCommonName, "{number}");
  }
  let nameless: [&[u8]; 5] = [&[], &[0x55, 4, 6], &[0x55, 4, 5], &[0x55, 4, 12], &[0x55, 4, 3, 1]];
  for identifier in nameless {
    assert_eq!(AttributePlace::of(ExactBytes::new(identifier)), AttributePlace::BeforeCommonName, "{identifier:?}");
  }
}

#[test]
fn the_common_name_that_sorts_first_counts_unless_another_type_sorts_before_it() {
  use AttributePlace::{AfterCommonName as After, BeforeCommonName as Before, CommonName as Name};
  type Attributes<'a> = &'a [(AttributePlace, &'a [u16])];
  let cases: [(Attributes<'_>, CommonNameChoice); 20] = [
    (&[], CommonNameChoice::Missing),
    (&[(Name, &[])], CommonNameChoice::At(0)),
    (&[(After, &[1])], CommonNameChoice::Missing),
    (&[(After, &[1]), (Name, &[2])], CommonNameChoice::At(1)),
    (&[(Name, &[1]), (Before, &[1])], CommonNameChoice::Missing),
    (&[(Before, &[2]), (Name, &[1])], CommonNameChoice::Missing),
    (&[(Name, &[2]), (Name, &[1]), (Before, &[3])], CommonNameChoice::Missing),
    (&[(Name, &[1]), (Name, &[2])], CommonNameChoice::At(0)),
    (&[(Name, &[2]), (Name, &[1])], CommonNameChoice::At(1)),
    (&[(Name, &[1]), (Name, &[1])], CommonNameChoice::At(0)),
    (&[(Name, &[]), (Name, &[])], CommonNameChoice::At(0)),
    (&[(Name, &[0]), (Name, &[])], CommonNameChoice::At(1)),
    (&[(Name, &[1, 0]), (Name, &[1])], CommonNameChoice::At(1)),
    (&[(Name, &[1]), (Name, &[1, 0])], CommonNameChoice::At(0)),
    (&[(Name, &[2]), (Name, &[1, 9])], CommonNameChoice::At(1)),
    (&[(Name, &[1, 2, 1]), (Name, &[1, 1, 2])], CommonNameChoice::At(1)),
    (&[(Name, &[0xFFFF]), (Name, &[0xD800, 0xDC00])], CommonNameChoice::At(1)),
    (&[(Name, &[3]), (Name, &[1]), (Name, &[2]), (Name, &[1])], CommonNameChoice::At(1)),
    (&[(Name, &[2]), (After, &[0]), (Name, &[1]), (After, &[0])], CommonNameChoice::At(2)),
    (&[(Name, &[256]), (Name, &[255])], CommonNameChoice::At(1)),
  ];
  for (attributes, choice) in cases {
    assert_eq!(CommonNameChoice::of(attributes), choice, "{attributes:?}");
  }
}

#[test]
fn only_text_tags_give_a_common_name() {
  use CommonNameEncoding::{Latin1, Utf16Be, Utf32Be, Utf8};
  for tag in u8::MIN..=u8::MAX {
    let expected = [(12, Utf8), (19, Latin1), (20, Latin1), (22, Latin1), (27, Latin1), (28, Utf32Be), (30, Utf16Be)];
    let encoding = expected.into_iter().find(|&(number, _)| number == tag).map(|(_, encoding)| encoding);
    assert_eq!(CommonNameEncoding::of(tag, &[]), encoding, "{tag:#04x}");
  }
}

#[test]
fn a_universal_string_requires_whole_unicode_scalars_everywhere() {
  for point in [0_u32, 0xD7FF, 0xD800, 0xDFFF, 0xE000, 0x1D800, 0x10FFFF, 0x11_0000, u32::MAX] {
    let value = [65_u32.to_be_bytes(), point.to_be_bytes(), 66_u32.to_be_bytes()].concat();
    let expected = char::from_u32(point).map(|_| CommonNameEncoding::Utf32Be);
    assert_eq!(CommonNameEncoding::of(0x1C, &value), expected, "{point:#x}");
  }
  for length in 5..8 {
    assert_eq!(CommonNameEncoding::of(0x1C, &[0; 8][..length]), None, "{length} bytes");
  }
}

fn element(length: &[u8], content: usize) -> Option<DerElement> {
  let mut bytes = [0; 400];
  bytes[0] = 0x30;
  bytes[1..=length.len()].copy_from_slice(length);
  DerElement::read(&bytes[..1 + length.len() + content])
}

#[test]
fn an_element_ends_where_its_length_says() {
  for (length, content, start) in
    [(&[0][..], 0, 2), (&[5], 5, 2), (&[127], 127, 2), (&[0x81, 128], 128, 3), (&[0x82, 1, 0], 256, 4)]
  {
    let expected = Some(DerElement { tag: 0x30, start, end: start + content });
    assert_eq!(element(length, content), expected, "{length:?}");
    assert_eq!(element(length, content + 1), expected, "{length:?} and another byte");
    assert_eq!(content.checked_sub(1).and_then(|short| element(length, short)), None, "{length:?} without a byte");
  }
}

/// X.690, 8.1.3.6 (indefinite) and 10.1 (the fewest bytes).
#[test]
fn an_element_whose_length_is_not_der_is_refused() {
  let lengths: [&[u8]; 6] =
    [&[0x80], &[0x81, 127], &[0x82, 0, 200], &[0x81], &[0x85, 1, 0, 0, 0, 0], &[0x84, 255, 255, 255, 255]];
  for length in lengths {
    assert_eq!(element(length, 200), None, "{length:?}");
  }
  assert_eq!(DerElement::read(&[]), None);
  assert_eq!(DerElement::read(&[0x30]), None);
  assert_eq!(DerElement::read(&[0x1F, 0]), None);
  assert_eq!(DerElement::read(&[0xBF, 0]), None);
}
