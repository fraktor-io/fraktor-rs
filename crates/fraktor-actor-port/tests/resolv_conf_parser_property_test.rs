// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Property-based tests of [`ResolvConfParser::parse_lines`] (#1261).
//!
//! Each property compares the production parser against an independent
//! reference model of Apache Pekko v2.0.0
//! `org.apache.pekko.io.dns.internal.ResolvConfParser.parseLines` and Java's
//! `Integer.parseInt` over seeded random inputs. Negative-control tests verify
//! that mutated models of both line precedence/parsing rules and `ndots`
//! integer parsing (including out-of-range acceptance) are rejected on a named
//! case and field.

use fraktor_actor_port::dns::resolv_conf::{ResolvConf, ResolvConfParseError, ResolvConfParser};

const DOCUMENT_CASES: usize = 2048;
const NDOTS_CASES: usize = 4096;

// The 37 BMP Unicode General Category Nd decimal digit runs (Unicode Standard
// 10.0+ / Java SE public API `java.lang.Character#digit(char, int)` and
// `java.lang.Integer#parseInt(String)`, invoked by Apache Pekko v2.0.0
// `actor/src/main/scala/org/apache/pekko/io/dns/internal/ResolvConfParser.scala`
// for `options ndots:<n>`).
const BMP_ND_ZEROS: [u32; 37] = [
  0x0030, 0x0660, 0x06F0, 0x07C0, 0x0966, 0x09E6, 0x0A66, 0x0AE6, 0x0B66, 0x0BE6, 0x0C66, 0x0CE6, 0x0D66, 0x0DE6,
  0x0E50, 0x0ED0, 0x0F20, 0x1040, 0x1090, 0x17E0, 0x1810, 0x1946, 0x19D0, 0x1A80, 0x1A90, 0x1B50, 0x1BB0, 0x1C40,
  0x1C50, 0xA620, 0xA8D0, 0xA900, 0xA9D0, 0xA9F0, 0xAA50, 0xABF0, 0xFF10,
];

// Representative supplementary-plane Nd runs rejected by Java's UTF-16
// `Integer.parseInt`.
const NON_BMP_ND_ZEROS: [u32; 2] = [0x1D7CE, 0x104A0];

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

  fn below(&mut self, bound: usize) -> usize {
    (self.next_u64() % bound as u64) as usize
  }

  fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
    &items[self.below(items.len())]
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LineMutant {
  None,
  FirstSearchWins,
  AppendsSearchEntries,
  DomainDoesNotReplaceSearch,
  FirstNdotsWins,
  DefaultNdotsZero,
  EmptySearchYieldsEmptyList,
  CaseInsensitiveLabels,
  InlineHashStartsComment,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NdotsMutant {
  None,
  AcceptsOutOfRangeBySaturating,
  AcceptsU32MaxRange,
  RejectsNegativeNdots,
  RejectsLeadingPlus,
  AsciiDigitsOnly,
  AcceptsNonBmpDecimalDigits,
}

// Clean-room reference model of Java SE public API
// `java.lang.Integer#parseInt(String)` (radix 10) per its public Javadoc
// specification (optional leading `+`/`-`, BMP `Character.digit(ch, 10)` digits,
// signed 32-bit range `i32::MIN..=i32::MAX`) as called by Apache Pekko v2.0.0
// `actor/src/main/scala/org/apache/pekko/io/dns/internal/ResolvConfParser.scala`.
// Uses clamped `i128` arithmetic independently of the production parser.
fn model_digit(ch: char, mutant: NdotsMutant) -> Option<u32> {
  if mutant == NdotsMutant::AsciiDigitsOnly {
    return ch.is_ascii_digit().then(|| u32::from(ch) - u32::from('0'));
  }
  let code = u32::from(ch);
  let from_table = |zeros: &[u32]| {
    zeros.iter().find_map(|&zero| {
      let offset = code.checked_sub(zero)?;
      (offset < 10).then_some(offset)
    })
  };
  from_table(&BMP_ND_ZEROS).or_else(|| {
    if mutant == NdotsMutant::AcceptsNonBmpDecimalDigits {
      from_table(&NON_BMP_ND_ZEROS)
    } else {
      None
    }
  })
}

fn model_parse_java_int(text: &str, mutant: NdotsMutant) -> Option<i32> {
  let (negative, rest) = if let Some(stripped) = text.strip_prefix('-') {
    (true, stripped)
  } else if let Some(stripped) = text.strip_prefix('+') {
    if mutant == NdotsMutant::RejectsLeadingPlus {
      return None;
    }
    (false, stripped)
  } else {
    (false, text)
  };
  if rest.is_empty() {
    return None;
  }
  let cap: i128 = i128::from(u32::MAX) + 10;
  let mut magnitude: i128 = 0;
  for ch in rest.chars() {
    let digit = i128::from(model_digit(ch, mutant)?);
    magnitude = (magnitude * 10 + digit).min(cap);
  }
  let signed = if negative { -magnitude } else { magnitude };
  if mutant == NdotsMutant::RejectsNegativeNdots && signed < 0 {
    return None;
  }
  if mutant == NdotsMutant::AcceptsOutOfRangeBySaturating {
    return Some(signed.clamp(i128::from(i32::MIN), i128::from(i32::MAX)) as i32);
  }
  if mutant == NdotsMutant::AcceptsU32MaxRange && (0..=i128::from(u32::MAX)).contains(&signed) {
    return Some((signed as u32) as i32);
  }
  i32::try_from(signed).ok()
}

fn model_java_trim(line: &str) -> &str {
  line.trim_matches(|ch: char| ch <= '\u{0020}')
}

fn model_is_java_whitespace(ch: char) -> bool {
  matches!(ch, '\t' | '\n' | '\u{0B}' | '\u{0C}' | '\r' | '\u{1C}'..='\u{1F}')
    || (ch.is_whitespace() && !matches!(ch, '\u{00A0}' | '\u{2007}' | '\u{202F}' | '\u{0085}'))
}

fn model_split_ascii_ws(text: &str) -> impl Iterator<Item = &str> {
  text.split([' ', '\t', '\n', '\u{0B}', '\u{0C}', '\r']).filter(|part| !part.is_empty())
}

fn model_parse_lines(
  lines: &[String],
  line_mutant: LineMutant,
  ndots_mutant: NdotsMutant,
) -> Result<ResolvConf, ResolvConfParseError> {
  let mut search: Vec<String> = Vec::new();
  let mut search_set = false;
  let mut ndots: i32 = if line_mutant == LineMutant::DefaultNdotsZero { 0 } else { 1 };
  let mut ndots_set = false;

  for raw_line in lines {
    let mut trimmed = model_java_trim(raw_line);
    if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with(';') {
      continue;
    }
    if line_mutant == LineMutant::InlineHashStartsComment {
      if let Some(hash) = trimmed.find('#') {
        trimmed = model_java_trim(&trimmed[..hash]);
        if trimmed.is_empty() {
          continue;
        }
      }
    }
    let (raw_label, rest) = match trimmed.find(model_is_java_whitespace) {
      | Some(idx) => trimmed.split_at(idx),
      | None => (trimmed, ""),
    };
    let label_owned;
    let label = if line_mutant == LineMutant::CaseInsensitiveLabels {
      label_owned = raw_label.to_ascii_lowercase();
      label_owned.as_str()
    } else {
      raw_label
    };
    match label {
      | "domain" => {
        let skip =
          search_set && matches!(line_mutant, LineMutant::FirstSearchWins | LineMutant::DomainDoesNotReplaceSearch);
        if !skip {
          search = vec![model_java_trim(rest).to_string()];
          search_set = true;
        }
      },
      | "search" => {
        let arg = model_java_trim(rest);
        let parsed: Vec<String> = if arg.is_empty() {
          if line_mutant == LineMutant::EmptySearchYieldsEmptyList {
            Vec::new()
          } else {
            vec![String::new()]
          }
        } else {
          model_split_ascii_ws(arg).map(str::to_string).collect()
        };
        if line_mutant == LineMutant::AppendsSearchEntries && search_set {
          search.extend(parsed);
        } else if !(line_mutant == LineMutant::FirstSearchWins && search_set) {
          search = parsed;
          search_set = true;
        }
      },
      | "options" => {
        for token in model_split_ascii_ws(rest) {
          if let Some(value) = token.strip_prefix("ndots:") {
            let parsed = model_parse_java_int(value, ndots_mutant).ok_or(ResolvConfParseError::InvalidNdots)?;
            if !(line_mutant == LineMutant::FirstNdotsWins && ndots_set) {
              ndots = parsed;
              ndots_set = true;
            }
          }
        }
      },
      | _ => {},
    }
  }
  Ok(ResolvConf::new(search, ndots))
}

// Generators for random `resolv.conf` documents and random `ndots` values.

const TRIM_PADDING: [&str; 6] = ["", " ", "\t", "  \t ", "\u{0001}", "\u{001F} "];
const LABEL_SEPARATORS: [&str; 7] = [" ", "\t", "  \t", "\u{000B}", "\u{001C}", "\u{2000}", "\u{00A0}"];
const ASCII_SEPARATORS: [&str; 5] = [" ", "\t", "  ", "\u{000B}", "\u{000C}"];
const SEARCH_TOKENS: [&str; 8] =
  ["example.com", "svc.cluster.local", "cluster.local", "a.b", "#inline", ";semi", "host-1", "corp.internal"];
const OTHER_OPTIONS: [&str; 5] = ["rotate", "inet6", "attempts:2", "timeout:3", "edns0"];
const UNKNOWN_LINES: [&str; 6] = [
  "nameserver 172.30.0.2",
  "nameserver ::1",
  "Search upper.example",
  "DOMAIN upper.example",
  "OPTIONS ndots:9",
  "sortlist 10.0.0.0/8",
];
const VALID_DOC_NDOTS: [&str; 10] = ["0", "1", "5", "+3", "-2", "007", "５", "٣", "2147483647", "-2147483648"];
const INVALID_DOC_NDOTS: [&str; 4] = ["", "abc", "2147483648", "-2147483649"];

fn pad_line(rng: &mut SplitMix64, content: String) -> String {
  let lead = *rng.pick(&TRIM_PADDING);
  let trail = *rng.pick(&TRIM_PADDING);
  format!("{lead}{content}{trail}")
}

fn generate_search_line(rng: &mut SplitMix64) -> String {
  let count = rng.below(4);
  if count == 0 {
    return if rng.below(2) == 0 { String::from("search") } else { String::from("search   \t ") };
  }
  let sep = *rng.pick(&LABEL_SEPARATORS);
  let mut line = format!("search{sep}");
  for index in 0..count {
    if index > 0 {
      line.push_str(rng.pick(&ASCII_SEPARATORS));
    }
    line.push_str(rng.pick(&SEARCH_TOKENS));
  }
  line
}

fn generate_domain_line(rng: &mut SplitMix64) -> String {
  let sep = *rng.pick(&LABEL_SEPARATORS);
  match rng.below(4) {
    | 0 => String::from("domain"),
    | 1 => format!("domain{sep}{}", rng.pick(&SEARCH_TOKENS)),
    | 2 => format!("domain{sep}{} {}", rng.pick(&SEARCH_TOKENS), rng.pick(&SEARCH_TOKENS)),
    | _ => format!("domain{sep}{} #not-a-comment", rng.pick(&SEARCH_TOKENS)),
  }
}

fn generate_options_line(rng: &mut SplitMix64, allow_invalid: bool) -> String {
  let count = 1 + rng.below(4);
  let sep = *rng.pick(&LABEL_SEPARATORS);
  let mut line = format!("options{sep}");
  for index in 0..count {
    if index > 0 {
      line.push_str(rng.pick(&ASCII_SEPARATORS));
    }
    match rng.below(10) {
      | 0..=4 => {
        let value = *rng.pick(&VALID_DOC_NDOTS);
        line.push_str(&format!("ndots:{value}"));
      },
      | 5 if allow_invalid => {
        let value = *rng.pick(&INVALID_DOC_NDOTS);
        line.push_str(&format!("ndots:{value}"));
      },
      | _ => line.push_str(rng.pick(&OTHER_OPTIONS)),
    }
  }
  line
}

fn generate_document(rng: &mut SplitMix64, allow_invalid_ndots: bool) -> Vec<String> {
  let line_count = rng.below(9);
  (0..line_count)
    .map(|_| {
      let body = match rng.below(7) {
        | 0 | 1 => generate_search_line(rng),
        | 2 => generate_domain_line(rng),
        | 3 | 4 => generate_options_line(rng, allow_invalid_ndots),
        | 5 => {
          let prefix = if rng.below(2) == 0 { "#" } else { ";" };
          let inner = match rng.below(3) {
            | 0 => generate_search_line(rng),
            | 1 => generate_domain_line(rng),
            | _ => generate_options_line(rng, true),
          };
          format!("{prefix}{inner}")
        },
        | _ => {
          if rng.below(2) == 0 {
            String::new()
          } else {
            (*rng.pick(&UNKNOWN_LINES)).to_string()
          }
        },
      };
      pad_line(rng, body)
    })
    .collect()
}

fn render_digits_in_scripts(rng: &mut SplitMix64, ascii_digits: &str, zeros: &[u32]) -> String {
  let mixed = rng.below(2) == 0;
  let fixed_zero = *rng.pick(zeros);
  ascii_digits
    .bytes()
    .map(|byte| {
      let offset = u32::from(byte - b'0');
      let zero = if mixed { *rng.pick(zeros) } else { fixed_zero };
      char::from_u32(zero + offset).expect("valid Unicode decimal digit")
    })
    .collect()
}

fn generate_signed_number(rng: &mut SplitMix64, value: i128, zeros: &[u32]) -> String {
  let (negative, abs_value) = if value < 0 { (true, value.unsigned_abs()) } else { (false, value as u128) };
  let sign = if negative {
    "-"
  } else if rng.below(3) == 0 {
    "+"
  } else {
    ""
  };
  let leading_zeros = "0".repeat(rng.below(6));
  let raw = format!("{leading_zeros}{abs_value}");
  let rendered = render_digits_in_scripts(rng, &raw, zeros);
  format!("{sign}{rendered}")
}

const INVALID_NDOTS_FRAGMENTS: [&str; 16] =
  ["", "+", "-", "++5", "+-5", "-+5", "5-", "＋5", "－5", "²", "Ⅴ", "①", "五", "5a", "0x5", "5.0"];

fn generate_ndots_value(rng: &mut SplitMix64) -> String {
  match rng.below(10) {
    | 0..=2 => {
      let value: i32 = match rng.below(7) {
        | 0 => 0,
        | 1 => 1,
        | 2 => -1,
        | 3 => i32::MAX,
        | 4 => i32::MIN,
        | 5 => (rng.below(201) as i32) - 100,
        | _ => rng.next_u64() as i32,
      };
      generate_signed_number(rng, i128::from(value), &BMP_ND_ZEROS)
    },
    | 3 | 4 => {
      // Values strictly outside the `i32` range, including `i32::MAX + 1`,
      // `i32::MIN - 1`, `u32::MAX`, and large magnitudes.
      let value: i128 = match rng.below(6) {
        | 0 => i128::from(i32::MAX) + 1,
        | 1 => i128::from(i32::MIN) - 1,
        | 2 => i128::from(u32::MAX),
        | 3 => i128::from(i32::MAX) + 1 + i128::from(rng.next_u64() % 1_000_000),
        | 4 => i128::from(i32::MIN) - 1 - i128::from(rng.next_u64() % 1_000_000),
        | _ => i128::from(i64::MAX) + i128::from(rng.below(1000) as i32),
      };
      generate_signed_number(rng, value, &BMP_ND_ZEROS)
    },
    | 5 | 6 => {
      // Non-BMP decimal digits (e.g. Mathematical Bold / Osmanya).
      let value = i128::from(rng.below(1000) as i32);
      generate_signed_number(rng, value, &NON_BMP_ND_ZEROS)
    },
    | 7 | 8 => (*rng.pick(&INVALID_NDOTS_FRAGMENTS)).to_string(),
    | _ => {
      // Valid digits contaminated with a non-digit character.
      let number = i128::from(rng.below(50) as i32);
      let base = generate_signed_number(rng, number, &BMP_ND_ZEROS);
      let suffix = *rng.pick(&["a", "\u{200B}", "\u{00A0}", "\u{3000}", "²", "."]);
      format!("{base}{suffix}")
    },
  }
}

fn parse_doc(lines: &[String]) -> Result<ResolvConf, ResolvConfParseError> {
  ResolvConfParser::parse_lines(lines.iter().map(String::as_str))
}

fn parse_ndots(value: &str) -> Result<i32, ResolvConfParseError> {
  let line = format!("options ndots:{value}");
  ResolvConfParser::parse_lines([line.as_str()]).map(|conf| conf.ndots())
}

fn differing_field(
  expected: &Result<ResolvConf, ResolvConfParseError>,
  actual: &Result<ResolvConf, ResolvConfParseError>,
) -> Option<&'static str> {
  let (Ok(expected), Ok(actual)) = (expected, actual) else {
    return (expected != actual).then_some("result");
  };
  if expected.search() != actual.search() {
    Some("search")
  } else if expected.ndots() != actual.ndots() {
    Some("ndots")
  } else {
    None
  }
}

#[test]
fn random_resolv_conf_documents_match_the_pekko_parse_lines_model() {
  let mut rng = SplitMix64::new(0x1261_0001);
  for case in 0..DOCUMENT_CASES {
    let lines = generate_document(&mut rng, true);
    let expected = model_parse_lines(&lines, LineMutant::None, NdotsMutant::None);
    let actual = parse_doc(&lines);
    assert_eq!(actual, expected, "case {case}: lines {lines:?}: expected {expected:?}, actual {actual:?}");
  }
}

#[test]
fn random_ndots_values_match_java_integer_parse_int() {
  let mut rng = SplitMix64::new(0x1261_0002);
  for case in 0..NDOTS_CASES {
    let value = generate_ndots_value(&mut rng);
    let expected = model_parse_java_int(&value, NdotsMutant::None).ok_or(ResolvConfParseError::InvalidNdots);
    let actual = parse_ndots(&value);
    assert_eq!(actual, expected, "case {case}: ndots {value:?}: expected {expected:?}, actual {actual:?}");
  }
}

#[test]
fn mutated_line_models_are_rejected_by_random_resolv_conf_cases() {
  let mut rng = SplitMix64::new(0x1261_0003);
  let cases: Vec<Vec<String>> = (0..DOCUMENT_CASES).map(|_| generate_document(&mut rng, false)).collect();
  let controls = [
    (LineMutant::FirstSearchWins, "search"),
    (LineMutant::AppendsSearchEntries, "search"),
    (LineMutant::DomainDoesNotReplaceSearch, "search"),
    (LineMutant::FirstNdotsWins, "ndots"),
    (LineMutant::DefaultNdotsZero, "ndots"),
    (LineMutant::EmptySearchYieldsEmptyList, "search"),
    (LineMutant::CaseInsensitiveLabels, "search"),
    (LineMutant::InlineHashStartsComment, "search"),
  ];
  for (mutant, expected_field) in controls {
    let mismatch = cases.iter().enumerate().find_map(|(index, lines)| {
      let expected = model_parse_lines(lines, mutant, NdotsMutant::None);
      let actual = parse_doc(lines);
      differing_field(&expected, &actual).map(|field| (index, field, expected, actual))
    });
    let (index, field, expected, actual) =
      mismatch.unwrap_or_else(|| panic!("{mutant:?}: no generated resolv.conf case distinguishes it"));
    assert!(
      field == expected_field || (mutant == LineMutant::CaseInsensitiveLabels && field == "ndots"),
      "{mutant:?}: case {index} diverged on `{field}` (expected `{expected_field}`): model={expected:?}, actual={actual:?}"
    );
  }
}

#[test]
fn mutated_ndots_models_are_rejected_by_random_ndots_cases() {
  let mut rng = SplitMix64::new(0x1261_0004);
  let values: Vec<String> = (0..NDOTS_CASES).map(|_| generate_ndots_value(&mut rng)).collect();
  let controls = [
    (NdotsMutant::AcceptsOutOfRangeBySaturating, false),
    (NdotsMutant::AcceptsU32MaxRange, false),
    (NdotsMutant::RejectsNegativeNdots, true),
    (NdotsMutant::RejectsLeadingPlus, true),
    (NdotsMutant::AsciiDigitsOnly, true),
    (NdotsMutant::AcceptsNonBmpDecimalDigits, false),
  ];
  for (mutant, production_should_accept) in controls {
    let mismatch = values.iter().enumerate().find_map(|(index, value)| {
      let expected = model_parse_java_int(value, mutant).ok_or(ResolvConfParseError::InvalidNdots);
      let actual = parse_ndots(value);
      (expected != actual).then_some((index, value, expected, actual))
    });
    let (index, value, expected, actual) =
      mismatch.unwrap_or_else(|| panic!("{mutant:?}: no generated ndots value distinguishes it"));
    assert_eq!(
      actual.is_ok(),
      production_should_accept,
      "{mutant:?}: case {index} ({value:?}): model={expected:?}, actual={actual:?}"
    );
    assert_eq!(
      expected.is_ok(),
      !production_should_accept,
      "{mutant:?}: case {index} ({value:?}): model={expected:?}, actual={actual:?}"
    );
  }
}
