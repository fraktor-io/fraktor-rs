// SPDX-License-Identifier: Apache-2.0

//! Unit tests for `fraktor-config-kernel-domain` (`CharClass`, `PathExpr`, `NestingBudget`).

use fraktor_config_kernel_domain::text::{BudgetError, CharClass, NestingBudget, PathError, PathExpr, SegmentSpan};

/// Upstream behavior reference: `UtilTest.scala::definitionOfWhitespace@v1.4.9`.
#[test]
fn char_class_definition_of_whitespace() {
  let nl = CharClass::classify(0x0A);
  assert_eq!(nl, CharClass::Newline);
  assert!(nl.is_newline() && nl.is_hocon_whitespace() && !nl.can_appear_in_unquoted());

  let ws: &[u32] = &[
    0x0009, 0x000B, 0x000C, 0x000D, 0x001C, 0x001D, 0x001E, 0x001F, 0x0020, 0x00A0, 0x1680, 0x2000, 0x2001, 0x2002,
    0x2003, 0x2004, 0x2005, 0x2006, 0x2007, 0x2008, 0x2009, 0x200A, 0x2028, 0x2029, 0x202F, 0x205F, 0x3000, 0xFEFF,
  ];
  for &cp in ws {
    let c = CharClass::classify(cp);
    assert_eq!(c, CharClass::Whitespace, "U+{cp:04X}");
    assert!(c.is_hocon_whitespace() && !c.is_newline() && !c.is_forbidden_in_unquoted() && !c.can_appear_in_unquoted());
  }
  for &cp in &[0x0000_u32, 0x0008, 0x000E, 0x001B, 0x0085, 0x180E, 0x200B, 0x200C, 0x200D] {
    assert_eq!(CharClass::classify(cp), CharClass::Ordinary, "U+{cp:04X}");
  }
}

/// Upstream behavior reference: `UtilTest.scala::unicodeTrimSupplementaryChars@v1.4.9`.
#[test]
fn char_class_supplementary_code_points_are_ordinary() {
  for &cp in &[0x10000_u32, 0x1F600, 0x1D11E, 0x10FFFF] {
    let c = CharClass::classify(cp);
    assert_eq!(c, CharClass::Ordinary);
    assert!(!c.is_hocon_whitespace() && c.can_appear_in_unquoted());
  }
}

#[test]
fn char_class_forbidden_in_unquoted() {
  let forbidden = b"$\"{}[]:=,+#`^?!@*&\\";
  assert_eq!(forbidden.len(), 19);
  for &b in forbidden {
    let c = CharClass::classify(u32::from(b));
    assert_eq!(c, CharClass::ForbiddenInUnquoted, "0x{b:02X}");
    assert!(c.is_forbidden_in_unquoted() && !c.is_hocon_whitespace() && !c.can_appear_in_unquoted());
  }
  for &b in b"abcXYZ0123456789.-_/'~;<>()|" {
    let c = CharClass::classify(u32::from(b));
    assert_eq!(c, CharClass::Ordinary, "0x{b:02X}");
    assert!(c.can_appear_in_unquoted());
  }
}

#[test]
fn path_expr_scans_simple_and_multi_segment_paths() {
  let mut buf = [SegmentSpan::new(0, 0); 8];
  assert_eq!(PathExpr::scan(b"foo", &mut buf), Ok(1));
  assert_eq!((buf[0].start(), buf[0].end(), buf[0].len(), buf[0].is_empty()), (0, 3, 3, false));

  let input = b"fraktor.actor.default-dispatcher";
  assert_eq!(PathExpr::scan(input, &mut buf), Ok(3));
  assert_eq!(&input[buf[0].start()..buf[0].end()], b"fraktor");
  assert_eq!(&input[buf[1].start()..buf[1].end()], b"actor");
  assert_eq!(&input[buf[2].start()..buf[2].end()], b"default-dispatcher");
  assert!(buf[0].end() < buf[1].start() && buf[1].end() < buf[2].start());
}

#[test]
fn path_expr_preserves_quoted_dots_and_escapes() {
  let mut buf = [SegmentSpan::new(0, 0); 8];
  for &(input, s0, s1) in &[
    (b"\"a.b\".c".as_slice(), b"\"a.b\"".as_slice(), b"c".as_slice()),
    (b"\"a\\\".b\".\"\"", b"\"a\\\".b\"", b"\"\""),
    (b"\"a\\\\\".b", b"\"a\\\\\"", b"b"),
    (b"\"\\\".b\".c", b"\"\\\".b\"", b"c"),
    (b"\"\\\\\".b", b"\"\\\\\"", b"b"),
    (b"\"a\"\"b.c\".d", b"\"a\"\"b.c\"", b"d"),
  ] {
    assert_eq!(PathExpr::scan(input, &mut buf), Ok(2));
    assert_eq!(&input[buf[0].start()..buf[0].end()], s0);
    assert_eq!(&input[buf[1].start()..buf[1].end()], s1);
  }
}

#[test]
fn path_expr_preserves_triple_quoted_segments_and_quotes() {
  let mut buf = [SegmentSpan::new(0, 0); 8];
  for &(input, s0, s1) in &[
    (b"\"\"\"a\".b\"\"\".c".as_slice(), b"\"\"\"a\".b\"\"\"".as_slice(), b"c".as_slice()),
    (b"\"\"\"a\"\".b\"\"\".c", b"\"\"\"a\"\".b\"\"\"", b"c"),
    (b"\"\"\"a.b\"\"\".c", b"\"\"\"a.b\"\"\"", b"c"),
    (b"\"\"\".b\"\"\".c", b"\"\"\".b\"\"\"", b"c"),
    (b"\"\"\"a\n.b\"\"\".c", b"\"\"\"a\n.b\"\"\"", b"c"),
    (b"\"\"\"a\\\"\"\".b", b"\"\"\"a\\\"\"\"", b"b"),
    (b"\"\"\"a\\\".b\"\"\".c", b"\"\"\"a\\\".b\"\"\"", b"c"),
    (b"\"\"\"foo\"\"\"\".c", b"\"\"\"foo\"\"\"\"", b"c"),
    (b"\"\"\"foo\"\"\"\"\".c", b"\"\"\"foo\"\"\"\"\"", b"c"),
    (b"\"\"\"foo\"\"\"\"\"\".c", b"\"\"\"foo\"\"\"\"\"\"", b"c"),
    (b"\"\"\"\"a\"\"\".b", b"\"\"\"\"a\"\"\"", b"b"),
    (b"\"\"\"\"\"a\"\"\".b", b"\"\"\"\"\"a\"\"\"", b"b"),
    (b"\"\"\"\"\"\".a", b"\"\"\"\"\"\"", b"a"),
    (b"pre\"\"\"a\".b\"\"\"post.c", b"pre\"\"\"a\".b\"\"\"post", b"c"),
    (b"\"\"\"a\"\"\" \"b.c\".d", b"\"\"\"a\"\"\" \"b.c\"", b"d"),
    (b"\"a\"\"\"\"b.c\"\"\".d", b"\"a\"\"\"\"b.c\"\"\"", b"d"),
    (b"\"a\"\"\"\"\"b.c\"\"\".d", b"\"a\"\"\"\"\"b.c\"\"\"", b"d"),
  ] {
    assert_eq!(PathExpr::scan(input, &mut buf), Ok(2));
    assert_eq!(&input[buf[0].start()..buf[0].end()], s0);
    assert_eq!(&input[buf[1].start()..buf[1].end()], s1);
  }
  for single in [b"\"\"\"\"\"\"".as_slice(), b"\"\"\"\"\"\"\"\"\"", b"\"\"\"foo\"\"\"\""] {
    assert_eq!(PathExpr::scan(single, &mut buf), Ok(1));
    assert_eq!(&single[buf[0].start()..buf[0].end()], single);
  }
  for &(three, s0, s1, s2) in &[
    (b"a.\"\"\"b\".c\"\"\".d".as_slice(), b"a".as_slice(), b"\"\"\"b\".c\"\"\"".as_slice(), b"d".as_slice()),
    (b"\"\".\"\".a", b"\"\"", b"\"\"", b"a"),
  ] {
    assert_eq!(PathExpr::scan(three, &mut buf), Ok(3));
    assert_eq!(&three[buf[0].start()..buf[0].end()], s0);
    assert_eq!(&three[buf[1].start()..buf[1].end()], s1);
    assert_eq!(&three[buf[2].start()..buf[2].end()], s2);
  }
}

#[test]
fn path_expr_rejects_empty_segments_and_unclosed_quotes() {
  let mut buf = [SegmentSpan::new(0, 0); 8];
  for bad in [b"".as_slice(), b".", b".a", b"a.", b"a..b", b"\"\"\"a\"\"\".", b".\"\"\"a\"\"\"", b"\"\"\"a\"\"\"..b"] {
    assert_eq!(PathExpr::scan(bad, &mut buf), Err(PathError::EmptySegment));
  }
  for bad in [
    b"\"a.b".as_slice(),
    b"\"a\\",
    b"\"\"\"",
    b"\"\"\"\"",
    b"\"\"\"\"\"",
    b"\"\"\"a.b",
    b"\"\"\"a.b\"",
    b"\"\"\"a.b\"\"",
    b"\"a\"\"\"\"",
  ] {
    assert_eq!(PathExpr::scan(bad, &mut buf), Err(PathError::UnclosedQuote));
  }
}

#[test]
fn path_expr_enforces_depth_bounds() {
  let mut small = [SegmentSpan::new(0, 0); 2];
  assert_eq!(PathExpr::scan(b"a.b", &mut small), Ok(2));
  assert_eq!(PathExpr::scan(b"a.b.c", &mut small), Err(PathError::DepthExceeded));
  assert_eq!(PathExpr::scan(b"a", &mut []), Err(PathError::DepthExceeded));
  let make_path = |segs: usize, buf: &mut [u8]| {
    for (i, b) in buf.iter_mut().take(segs * 2 - 1).enumerate() {
      *b = if i % 2 == 1 { b'.' } else { b'a' };
    }
  };
  let mut raw = [0_u8; (PathExpr::MAX_DEPTH + 1) * 2 - 1];
  let mut large = [SegmentSpan::new(0, 0); PathExpr::MAX_DEPTH + 4];
  make_path(PathExpr::MAX_DEPTH, &mut raw);
  assert_eq!(PathExpr::scan(&raw[..PathExpr::MAX_DEPTH * 2 - 1], &mut large), Ok(PathExpr::MAX_DEPTH));
  make_path(PathExpr::MAX_DEPTH + 1, &mut raw);
  assert_eq!(PathExpr::scan(&raw, &mut large), Err(PathError::DepthExceeded));
}

#[test]
fn nesting_budget_enforces_depth_bytes_and_tokens() {
  let b0 = NestingBudget::new(2, 100, 10);
  assert_eq!(
    (b0.depth(), b0.max_depth(), b0.bytes(), b0.max_bytes(), b0.tokens(), b0.max_tokens()),
    (0, 2, 0, 100, 0, 10)
  );
  assert_eq!(b0.leave(), Err(BudgetError::DepthUnderflow));
  let b1 = b0.enter().unwrap();
  assert_eq!((b1.depth(), b1.leave()), (1, Ok(b0)));
  let b2 = b1.enter().unwrap();
  assert_eq!((b2.depth(), b2.enter()), (2, Err(BudgetError::DepthExceeded)));
  let c1 = b2.consume(40, 4).unwrap();
  assert_eq!((c1.bytes(), c1.tokens()), (40, 4));
  assert_eq!(c1.consume(61, 0), Err(BudgetError::BytesExceeded));
  assert_eq!(c1.consume(0, 7), Err(BudgetError::TokensExceeded));
  assert_eq!(c1.consume(u64::MAX, 0), Err(BudgetError::BytesExceeded));
  let c2 = c1.consume(60, 6).unwrap();
  assert_eq!((c2.bytes(), c2.tokens(), c2.consume(0, 0)), (100, 10, Ok(c2)));
  assert_eq!(c2.consume(1, 0), Err(BudgetError::BytesExceeded));
  assert_eq!(c2.consume(0, 1), Err(BudgetError::TokensExceeded));
}
