// SPDX-License-Identifier: Apache-2.0

//! Unit tests for `fraktor-config-domain::literal`.

use fraktor_config_domain::literal::{EscapeDecoding, KeywordPrefix, NumberShape, UnquotedRule};

fn check_num(s: &str, expected: NumberShape) {
  let shape = NumberShape::scan(s.as_bytes());
  assert_eq!(shape, expected, "input={s:?}");
  assert!(shape.consumed_len() <= s.len());
}

#[test]
fn number_shape_accepts_json_and_rejects_leading_zeros_and_bare_dots() {
  for p in "0:1 -0:2 42:2 -1234567890:11 0foo:1".split(' ') {
    let (s, n) = p.split_once(':').unwrap();
    check_num(s, NumberShape::Integer(n.parse().unwrap()));
  }
  for p in "0.0:3 -0.5:4 10.0bar:4 1.2.3:3 1e5:3 1E+05:5 -3.14e-2xyz:8".split(' ') {
    let (s, n) = p.split_once(':').unwrap();
    check_num(s, NumberShape::Decimal(n.parse().unwrap()));
  }
  let bad = "00 01 -00 -01 -01.5 - -foo -.5 0. 1. -1. 1.foo 1.e5 1e 1E 1e+ 1e- 1efoo 1e+foo";
  for s in bad.split(' ') {
    check_num(s, NumberShape::Invalid);
    assert_eq!(NumberShape::scan(s.as_bytes()).consumed_len(), 0);
  }
  for s in ["", ".", ".5", "+1", "foo", "true", "//1"] {
    check_num(s, NumberShape::NoNumber);
  }
}

#[test]
fn escape_decoding_decodes_escapes_combines_surrogates_and_rejects_lone_surrogates() {
  let simple = [(b'"', 34), (b'\\', 92), (b'/', 47), (b'b', 8), (b'f', 12), (b'n', 10), (b'r', 13), (b't', 9)];
  for (b, cp) in simple {
    assert_eq!(EscapeDecoding::decode(&[b'\\', b]), EscapeDecoding::Decoded { code_point: cp, consumed: 2 });
    assert_eq!(EscapeDecoding::decode_simple(b), Some(cp));
  }
  let bmp = "\\u0000:0 \\u0041:65 \\u007f:127 \\uD7FF:55295 \\uE000:57344 \\uFFFF:65535";
  let pairs = "\\uD800\\uDC00:65536 \\uD83D\\uDE00:128512 \\ud83d\\ude00x:128512 \\uDBFF\\uDFFF:1114111";
  for (list, consumed) in [(bmp, 6), (pairs, 12)] {
    for p in list.split(' ') {
      let (s, cp) = p.split_once(':').unwrap();
      let exp = EscapeDecoding::Decoded { code_point: cp.parse().unwrap(), consumed };
      assert_eq!(EscapeDecoding::decode(s.as_bytes()), exp);
    }
  }
  assert_eq!(EscapeDecoding::combine_surrogate_pair(0xD83D, 0xDE00), Some(0x1F600));
  let pair = EscapeDecoding::Decoded { code_point: 0x1F600, consumed: 12 };
  assert_eq!(EscapeDecoding::decode_code_unit(0xD83D, Some(0xDE00)), pair);
  for (hi, lo) in [(0x41, 0xDE00), (0xD83D, 0x41), (0xDE00, 0xD83D)] {
    assert_eq!(EscapeDecoding::combine_surrogate_pair(hi, lo), None);
  }
  let lone = "\\uD800 \\uD83Dabc \\uD83D\\n \\uD83D\\u0041 \\uD83D\\uD83D \\uDC00 \\uDFFF \\uDE00\\uD83D";
  let cases = [
    (lone, EscapeDecoding::LoneSurrogate),
    ("\\ \\u \\u123 \\uD83D\\u \\uD83D\\uDE0", EscapeDecoding::Incomplete),
    ("\\u123G \\uZZZZ \\uD83D\\uDE0G", EscapeDecoding::InvalidHex),
    ("abc \\a \\x \\0", EscapeDecoding::UnknownEscape),
  ];
  for (list, exp) in cases {
    for s in list.split(' ') {
      assert_eq!(EscapeDecoding::decode(s.as_bytes()), exp, "input={s:?}");
    }
  }
  assert_eq!(EscapeDecoding::decode(b""), EscapeDecoding::Incomplete);
}

#[test]
fn keyword_prefix_and_unquoted_rule_follow_hocon_spec() {
  let kws = [
    ("truefoo", KeywordPrefix::True, 4),
    ("falsebar", KeywordPrefix::False, 5),
    ("nullbaz", KeywordPrefix::Null, 4),
    ("", KeywordPrefix::None, 0),
  ];
  for (s, exp, len) in kws {
    assert_eq!((KeywordPrefix::detect(s.as_bytes()), exp.consumed_len()), (exp, len));
  }
  for s in "tru fals nul TRUE False NULL footrue".split(' ') {
    assert_eq!(KeywordPrefix::detect(s.as_bytes()), KeywordPrefix::None);
  }
  assert_eq!((UnquotedRule::scan(b"truefoo"), UnquotedRule::scan(&b"truefoo"[4..])), (0, 3));
  let unq =
    "footrue=7 bar10.0=7 foo-bar=7 .5=2 /usr/bin=8 foo/=4 //c=0 foo//c=3 foo/bar//x=7 foo:bar=3 foo#bar=3 -foo=0";
  for p in unq.split(' ') {
    let (s, n) = p.split_once('=').unwrap();
    assert_eq!(UnquotedRule::scan(s.as_bytes()), n.parse::<usize>().unwrap(), "input={s:?}");
  }
  assert_eq!((UnquotedRule::scan(b"foo bar"), UnquotedRule::scan(b"foo\nbar")), (3, 3));
  for digit in b'0'..=b'9' {
    assert!(!UnquotedRule::can_start(&[digit, b'a']) && UnquotedRule::scan(&[digit, b'a']) == 0);
  }
  assert!(!UnquotedRule::can_continue_code_point(0x00A0) && !UnquotedRule::can_continue_code_point(0x3000));
  assert!(!UnquotedRule::can_continue_code_point(0xFEFF) && UnquotedRule::can_continue_code_point(0x1F600));
  assert_eq!(UnquotedRule::scan("foo\u{1F600}bar".as_bytes()), "foo\u{1F600}bar".len());
}
