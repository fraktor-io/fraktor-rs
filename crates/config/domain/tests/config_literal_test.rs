// SPDX-License-Identifier: Apache-2.0

//! Unit tests for `fraktor-config-domain::literal`.

use core::cmp::Ordering;

use fraktor_config_domain::literal::{
  BoolWord as Bw, CopyText, EscapeDecoding as Ed, FieldSeparator as Fs, KeywordPrefix as Kp, NumberRendering,
  NumberShape as Ns, QuoteDecision as Qd, RenderKey, TextPlace, UnquotedRule as Ur,
};

// A merge is written layer by layer under a key with nothing below it (HOCON.md:197-205), or in its own field
// (HOCON.md:738-746), and a text that refers back to that field only
// there (#3593).
#[test]
fn a_copied_merge_is_spelled_out_only_where_its_layers_mean_the_same() {
  use TextPlace::{Above, Lowest, Operand};
  for (place, is_own_field, expected) in [
    (Lowest, false, CopyText::Value),
    (Lowest, true, CopyText::Value),
    (Above, false, CopyText::Reference),
    (Above, true, CopyText::Value),
    (Operand, false, CopyText::Reference),
    (Operand, true, CopyText::Reference),
  ] {
    assert_eq!(CopyText::decide(place, true, is_own_field, false), expected, "{place:?} {is_own_field}");
    assert_eq!(CopyText::decide(place, false, is_own_field, false), CopyText::Value, "{place:?} {is_own_field}");
    for is_merge in [false, true] {
      let back = if is_own_field { CopyText::decide(place, is_merge, true, false) } else { CopyText::Reference };
      assert_eq!(CopyText::decide(place, is_merge, is_own_field, true), back, "{place:?} {is_own_field} {is_merge}");
    }
  }
  assert_eq!([Lowest.entry(), Above.entry(), Operand.entry()], [Lowest, Above, Above]);
  assert_eq!([Lowest.layer(true), Lowest.layer(false), Above.layer(true)], [Lowest, Above, Above]);
}

#[test]
fn only_infinities_and_positive_two_to_63_need_special_spellings() {
  let boundary = 9_223_372_036_854_775_808.0_f64;
  assert_eq!(NumberRendering::from_bits(f64::INFINITY.to_bits()), NumberRendering::PositiveInfinity);
  assert_eq!(NumberRendering::from_bits(f64::NEG_INFINITY.to_bits()), NumberRendering::NegativeInfinity);
  assert_eq!(NumberRendering::from_bits(boundary.to_bits()), NumberRendering::TwoTo63);
  for value in [
    0.0,
    -0.0,
    1.25,
    f64::from_bits(1),
    -boundary,
    boundary.next_down(),
    boundary.next_up(),
    f64::MAX,
    f64::MIN,
    f64::NAN,
    -f64::NAN,
    f64::from_bits(f64::INFINITY.to_bits() + 1),
  ] {
    assert_eq!(NumberRendering::from_bits(value.to_bits()), NumberRendering::Display, "{value:?}");
  }
}

#[test]
fn rendered_keys_compare_by_decimal_value_then_by_text() {
  let prefix = "9".repeat(100);
  let cases = [
    ("0", "000", Ordering::Equal),
    ("000107", "107", Ordering::Equal),
    ("0009", "10", Ordering::Less),
    ("", "00", Ordering::Greater),
    ("", "a", Ordering::Less),
    ("0x", "123", Ordering::Greater),
    ("09x", "1x", Ordering::Less),
    ("９", "a", Ordering::Greater),
    (&format!("{prefix}1"), &format!("{prefix}2"), Ordering::Less),
    (&prefix, &format!("1{}", "0".repeat(100)), Ordering::Less),
  ];
  for (left, right, expected) in cases {
    assert_eq!(RenderKey::compare(left.as_bytes(), right.as_bytes()), expected, "{left} vs {right}");
    assert_eq!(RenderKey::compare(right.as_bytes(), left.as_bytes()), expected.reverse(), "{right} vs {left}");
  }
}

#[test]
fn number_shape_accepts_json_and_the_other_spellings_of_config_1_4_9() {
  let ints = ("0:1 -0:2 42:2 -1234567890:11 0foo:1 00:2 -00:3 007:3 -01:3 01foo:2", false);
  let decs = (
    "0.0:3 -0.5:4 10.0bar:4 1.2.3:3 1e5:3 1E+05:5 -3.14e-2xyz:8 0.:2 -1.:3 1.foo:2 1.e5:4 -01.5:5 -.5:3 -.5e1:5",
    true,
  );
  for (list, dec) in [ints, decs] {
    for (s, n) in list.split(' ').map(|p| p.split_once(':').unwrap()) {
      let (len, got) = (n.parse().unwrap(), Ns::scan(s.as_bytes()));
      assert_eq!(got, if dec { Ns::Decimal(len) } else { Ns::Integer(len) }, "input={s:?}");
      assert!(got.consumed_len() <= s.len());
    }
  }
  let bad = "- -foo -. -.e1 -e1 -.foo 1e 1E 1e+ 1e- 1efoo 1e+foo 1.e 01e -.5e";
  assert!(bad.split(' ').all(|s| (Ns::scan(s.as_bytes()), Ns::scan(s.as_bytes()).consumed_len()) == (Ns::Invalid, 0)));
  assert!(["", ".", ".5", "+1", "foo", "true", "//1"].iter().all(|s| Ns::scan(s.as_bytes()) == Ns::NoNumber));
}

#[test]
fn escape_decoding_decodes_escapes_combines_surrogates_and_rejects_lone_surrogates() {
  let sim = [(b'"', 34), (b'\\', 92), (b'/', 47), (b'b', 8), (b'f', 12), (b'n', 10), (b'r', 13), (b't', 9)];
  assert!(sim.iter().all(|&(b, c)| Ed::decode(&[b'\\', b]) == Ed::Decoded { code_point: c, consumed: 2 }));
  assert!(sim.iter().all(|&(b, c)| Ed::decode_simple(b) == Some(c)));
  let bmp = ("\\u0000:0 \\u0041:65 \\u007f:127 \\uD7FF:55295 \\uE000:57344 \\uFFFF:65535", 6);
  let pairs = ("\\uD800\\uDC00:65536 \\uD83D\\uDE00:128512 \\ud83d\\ude00x:128512 \\uDBFF\\uDFFF:1114111", 12);
  for (list, consumed) in [bmp, pairs] {
    for (s, cp) in list.split(' ').map(|p| p.split_once(':').unwrap()) {
      assert_eq!(Ed::decode(s.as_bytes()), Ed::Decoded { code_point: cp.parse().unwrap(), consumed });
    }
  }
  assert_eq!(Ed::combine_surrogate_pair(0xD83D, 0xDE00), Some(0x1F600));
  assert_eq!(Ed::decode_code_unit(0xD83D, Some(0xDE00)), Ed::Decoded { code_point: 0x1F600, consumed: 12 });
  let bad_pairs = [(0x41, 0xDE00), (0xD83D, 0x41), (0xDE00, 0xD83D)];
  assert!(bad_pairs.iter().all(|&(h, l)| Ed::combine_surrogate_pair(h, l).is_none()));
  let lone = "\\uD800 \\uD83Da \\uD83Dabc \\uD83D\\n \\uD83D\\u0041 \\uD83D\\uD83D \\uDC00 \\uDFFF \\uDE00\\uD83D";
  let inc = "\\ \\u \\u123 \\uD83D\\ \\uD83D\\u \\uD83D\\uDE0";
  for (list, exp) in [
    (lone, Ed::LoneSurrogate),
    (inc, Ed::Incomplete),
    ("\\u123G \\uZZZZ \\uD83D\\uDE0G", Ed::InvalidHex),
    ("abc \\a \\x \\0", Ed::UnknownEscape),
  ] {
    assert!(list.split(' ').all(|s| Ed::decode(s.as_bytes()) == exp));
  }
  assert_eq!(Ed::decode(b""), Ed::Incomplete);
}

#[test]
fn keyword_prefix_and_unquoted_rule_follow_hocon_spec() {
  let kws = [("truefoo", Kp::True, 4), ("falsebar", Kp::False, 5), ("nullbaz", Kp::Null, 4), ("", Kp::None, 0)];
  assert!(kws.iter().all(|&(s, e, n)| (Kp::detect(s.as_bytes()), e.consumed_len()) == (e, n)));
  assert!("tru fals nul TRUE False NULL footrue".split(' ').all(|s| Kp::detect(s.as_bytes()) == Kp::None));
  let unq =
    "footrue=7 bar10.0=7 foo-bar=7 .5=2 /usr/bin=8 foo/=4 //c=0 foo//c=3 foo/bar//x=7 foo:bar=3 foo#bar=3 -foo=0";
  for (s, n) in unq.split(' ').map(|p| p.split_once('=').unwrap()) {
    assert_eq!(Ur::scan(s.as_bytes()), n.parse::<usize>().unwrap(), "input={s:?}");
  }
  assert_eq!((Ur::scan(b"truefoo"), Ur::scan(&b"truefoo"[4..]), Ur::scan(b"foo bar")), (0, 3, 3));
  assert_eq!(Ur::scan(b"foo\nbar"), 3);
  assert!((b'0'..=b'9').all(|d| !Ur::can_start(&[d, b'a']) && Ur::scan(&[d, b'a']) == 0));
  assert!(
    [0xA0, 0x3000, 0xFEFF].iter().all(|&c| !Ur::can_continue_code_point(c)) && Ur::can_continue_code_point(0x1F600)
  );
  for ws in "\u{00A0} \u{1680} \u{2000} \u{2028} \u{2029} \u{202F} \u{205F} \u{3000} \u{FEFF}".split(' ') {
    let (a, b, c) = (format!("{ws}foo"), format!("foo{ws}bar"), format!("あ{ws}い"));
    assert!(!Ur::can_start(a.as_bytes()) && Ur::scan(a.as_bytes()) == 0);
    assert_eq!((Ur::scan(b.as_bytes()), Ur::scan(c.as_bytes())), (3, "あ".len()));
  }
  let (e1, e2) = ("foo\u{1F600}bar".as_bytes(), "\u{1F600}\u{00A0}bar".as_bytes());
  assert_eq!((Ur::scan(e1), Ur::scan(e2), Ur::scan(b"foo\xE0\x80\xA0bar"), Ur::scan(b"foo\xC2")), (10, 4, 9, 4));
}

#[test]
fn field_separator_classifies_newlines_commas_and_key_value_separators() {
  assert_eq!(Fs::classify_item_separator(b',' as u32), Fs::Comma);
  assert_eq!(Fs::classify_item_separator(b'\n' as u32), Fs::Newline);
  assert!(Fs::Comma.is_item_separator() && Fs::Newline.is_item_separator());
  assert!(!Fs::KeyValue.is_item_separator() && !Fs::ImpliedBrace.is_item_separator() && !Fs::None.is_item_separator());
  for non_sep in [b' ' as u32, b'\t' as u32, b'\r' as u32, 0x00A0, 0x2028, 0x2029, 0xFEFF, b'a' as u32] {
    assert_eq!(Fs::classify_item_separator(non_sep), Fs::None);
  }
  assert!(!Fs::separates_fields(false, false));
  assert!(Fs::separates_fields(true, false));
  assert!(Fs::separates_fields(false, true));
  assert!(Fs::separates_fields(true, true));

  assert_eq!(Fs::classify_key_value_separator(b':'), Fs::KeyValue);
  assert_eq!(Fs::classify_key_value_separator(b'='), Fs::KeyValue);
  assert_eq!(Fs::classify_key_value_separator(b'{'), Fs::ImpliedBrace);
  assert!(Fs::KeyValue.is_key_value_separator() && Fs::ImpliedBrace.is_key_value_separator());
  assert!(
    !Fs::Comma.is_key_value_separator() && !Fs::Newline.is_key_value_separator() && !Fs::None.is_key_value_separator()
  );
  for other in *b"[}], \na" {
    assert_eq!(Fs::classify_key_value_separator(other), Fs::None);
  }
}

#[test]
fn bool_word_accepts_only_the_six_documented_lowercase_spellings() {
  for s in ["true", "yes", "on"] {
    assert_eq!(Bw::parse(s.as_bytes()), Bw::True, "input={s:?}");
    assert_eq!(Bw::parse(s.as_bytes()).as_bool(), Some(true), "input={s:?}");
  }
  for s in ["false", "no", "off"] {
    assert_eq!(Bw::parse(s.as_bytes()), Bw::False, "input={s:?}");
    assert_eq!(Bw::parse(s.as_bytes()).as_bool(), Some(false), "input={s:?}");
  }
  for bad in [
    "", "t", "f", "y", "n", "1", "0", "TRUE", "True", "YES", "Yes", "ON", "On", "FALSE", "False", "NO", "No", "OFF",
    "Off", " true", "true ", "yes!", "off0", "tru", "fals", "none", "null",
  ] {
    assert_eq!(Bw::parse(bad.as_bytes()), Bw::None, "input={bad:?}");
    assert_eq!(Bw::parse(bad.as_bytes()).as_bool(), None, "input={bad:?}");
  }
}

#[test]
fn quote_decision_quotes_what_would_not_read_back_as_itself() {
  for (texts, value, segment) in [
    (&["a", "日本", "a/", "include"][..], false, false),
    (&["", "a b", "a\u{a0}", "a=b", "a//b", "//", "{"], true, true),
    (&["a.b", "a."], false, true),
    (&["1a", "-a", "true", "nullable"], true, false),
  ] {
    for text in texts {
      let got = [Qd::needs_quotes, Qd::segment_needs_quotes].map(|decide| decide(text.as_bytes()));
      assert_eq!(got, [value, segment], "input={text:?}");
    }
  }
}
