// SPDX-License-Identifier: Apache-2.0

//! Unit tests for `fraktor-config-kernel-domain::include`.
//!
//! The expected answers are those of `WireConfig.parseString` (`WireConfig.scala:81`) of Apache Pekko v2.0.0
//! with `config` 1.4.9, observed from outside on JDK 21, 25, and 26.

use fraktor_config_kernel_domain::include::{UrlRule, UrlVerdict};

fn assert_accepted(texts: &[&str]) {
  for text in texts {
    assert_eq!(UrlRule::judge(text.as_bytes()), UrlVerdict::Accepted, "{text:?}");
  }
}

fn assert_refused(texts: &[&str]) {
  for text in texts {
    assert_eq!(UrlRule::judge(text.as_bytes()), UrlVerdict::Refused, "{text:?}");
  }
}

#[test]
fn a_url_needs_a_known_protocol_and_a_well_formed_port() {
  assert_accepted(&[
    "http://h/x",
    " HTTPS://h ",
    "url:ftp://h:80",
    "file:x",
    "http://",
    "http://h:-1/",
    "http://u:p@h/",
  ]);
  assert_refused(&["", " ", ":", "h", "junk:x", "mailto:", "http://h:-2/", "http://h:2147483648", "url:url:http://h"]);
}

#[test]
fn a_fragment_does_not_count() {
  assert_accepted(&["http:#//h:bad", "http://h#@:x", "jar:file:/x!/y#z!/w", "mailto:x#"]);
  assert_refused(&["mailto:#x", "jar:file:/x#y!/z", "jar:file:/x#!/y", "jar:http://h:80#!/", "http://h:bad#x"]);
}

#[test]
fn an_archive_url_names_one_archive_before_its_last_entry_mark() {
  assert_accepted(&[
    "jar:file:/x!/",
    "JAR:file:/x!/y!/z ",
    "jar: url:http://h:80/ !/x#y",
    "jar:mailto:x!/",
    "jar:\u{1}file:!/",
  ]);
  assert_refused(&["jar:file:/x", "jar:!/", "jar:junk:x!/y", "jar:http://h:bad!/", "jar:mailto: !/", "jar:/file:x!/"]);
  assert_refused(&["jar:jar:file:/x!/y!/z", "jar:url:jar:file:/x!/y!/z", "jar: jar:#!/!/"]);
}

/// Behind a prefix or a blank the archive counts for nothing, only a fragment that comes at once does.
#[test]
fn an_archive_url_that_does_not_start_the_text_is_taken_only_with_nothing_but_a_fragment() {
  assert_accepted(&[" jar:#", "url:jar:#x", "\turl:JAR:#junk!/", " jar:#//h:bad"]);
  assert_refused(&[" jar:file:/x!/", "url:jar:file:/x!/", " jar:", " jar:x#!/", "jar:#!/"]);
}

#[test]
fn user_information_has_no_bracket_backslash_or_control_byte() {
  assert_accepted(&["http://u:p@h/", "http://a b\"<@h", "http://@", "http://h/@:x", "http://h?u[@:x"]);
  assert_refused(&[
    "http://u[@h",
    "http://u]@h",
    "http://u\\@h",
    "http://u\u{1f}@h",
    "http://u\u{7f}@h",
    "http://u@h:x",
  ]);
  assert_refused(&["http://u:[@[::1]/", "http://[::1%a@b]"]);
}

#[test]
fn an_authority_with_several_at_signs_is_not_split() {
  assert_accepted(&["http://a@b@h:bad", "http://@@[zz", "http://a]@b@h \u{2100}", "http://a@b@[::1]x/"]);
  assert_refused(&["http://a@b@h\\", "http://a\t@b@h", "http://a@b@\u{7f}", "http://a@\\b@h"]);
}

#[test]
fn a_bracketed_host_is_an_ipv6_address() {
  assert_accepted(&["http://[::]", "http://[::1]:80/", "http://u@[FE80::1]", "jar:http://[::1]!/", "http://[1::8]"]);
  assert_accepted(&["http://[1:2:3:4:5:6:7:8]", "http://[1:2:3:4:5:6:7::]", "http://[::2:3:4:5:6:7:8]"]);
  assert_refused(&["http://[]", "http://[zz]", "http://[::1", "http://[::1]x", "http://[::1]:x", "http://[::1 ]"]);
  assert_refused(&["http://[1:2:3:4:5:6:7]", "http://[1:2:3:4:5:6:7:8:9]", "http://[1:2:3:4:5:6:7:8::]"]);
  assert_refused(&["http://[1:2:3:4::5:6:7:8]", "http://[1::2::3]", "http://[:::]", "http://[:::1]", "http://[::1:]"]);
  assert_refused(&["http://[:]", "http://[1]", "http://[:1::2]", "http://[1:]", "http://[::\u{661}]", "http://[::g]"]);
}

#[test]
fn a_group_of_an_address_is_16_bits_with_any_number_of_leading_zeros() {
  assert_accepted(&["http://[::ffff]", "http://[::00001]", "http://[::0000000000000FFFF]", "http://[00000::]"]);
  assert_refused(&["http://[::10000]", "http://[::0010000]", "http://[::fffffffff]", "http://[::100000000]"]);
}

#[test]
fn an_address_may_end_in_a_dotted_part_of_up_to_15_characters() {
  assert_accepted(&["http://[::1.2.3.4]", "http://[1:2:3:4:5:6:1.2.3.4]", "http://[1:2:3:4:5::1.2.3.4]"]);
  assert_accepted(&["http://[::ffff:255.255.255.255]", "http://[::01.02.03.004]", "http://[::000000001.2.3.4]"]);
  assert_refused(&["http://[1.2.3.4]", "http://[::0000000001.2.3.4]", "http://[::1.2.3.256]", "http://[::1.2.3]"]);
  assert_refused(&[
    "http://[::1.2.3.4.5]",
    "http://[::1..3.4]",
    "http://[::1.2.3.]",
    "http://[::.2.3.4]",
    "http://[::a.2.3.4]",
  ]);
  assert_refused(&["http://[1.2.3.4::]", "http://[::1.2.3.4:5]", "http://[1:2:3:4:5:6:7:1.2.3.4]"]);
  assert_refused(&["http://[1:2:3:4:5:6::1.2.3.4]", "http://[1:2:3:4:5:1.2.3.4]"]);
}

#[test]
fn a_zone_has_a_character_and_no_control_byte_bracket_or_backslash() {
  assert_accepted(&["http://[fe80::1%lo0]", "http://[::1%lo 0]:80/", "http://[::1%%]", "http://[::1%\u{e9}:\"<]"]);
  assert_refused(&["http://[::1%]", "http://[::1%]:80", "http://[%lo0]", "http://[zz%lo0]", "http://[::1%a[b]"]);
  for byte in (0..0x20).chain([0x7f, b'\\']) {
    let form = char::from(byte);
    assert_refused(&[&format!("http://[::1%{form}]"), &format!("http://[::1%a{form}b]")]);
  }
}

#[test]
fn a_host_has_no_blank_and_no_ascii_delimiter() {
  assert_accepted(&[
    "http://a_b!$&'()*+,;=~%/",
    "http://\u{e9}\u{3000}",
    "http://:80",
    "http:///h h",
    "http://u@h?a b",
  ]);
  for byte in (0..=0x20).chain([0x7f]).chain(*b"\"<>[\\]^`{|}") {
    let host = char::from(byte);
    assert_refused(&[&format!("http://a{host}b"), &format!("http://{host}b:80"), &format!("jar:ftp://u@a{host}/!/")]);
  }
}

/// These characters turn into text with a delimiter under a compatibility normalization.
#[test]
fn a_host_has_no_compatible_form_of_a_delimiter() {
  let forms = [
    '\u{2047}', '\u{2048}', '\u{2049}', '\u{2100}', '\u{2101}', '\u{2105}', '\u{2106}', '\u{2a74}', '\u{fe55}',
    '\u{fe56}', '\u{fe5f}', '\u{fe6b}', '\u{ff03}', '\u{ff0f}', '\u{ff1a}', '\u{ff1f}', '\u{ff20}',
  ];
  for form in forms {
    assert_refused(&[&format!("http://{form}"), &format!("http://u@a{form}b:80/")]);
    assert_accepted(&[&format!("http://h/{form}"), &format!("http://{form}@h")]);
  }
  let taken = (0x80..=0x10ffff).filter_map(char::from_u32).filter(|form| !forms.contains(form));
  for form in taken {
    assert_eq!(UrlRule::judge(format!("http://{form}").as_bytes()), UrlVerdict::Accepted, "{form:?}");
  }
}

#[test]
fn a_port_takes_the_decimal_digits_of_every_script_of_the_basic_plane() {
  let zeros = [
    0x30, 0x660, 0x6f0, 0x7c0, 0x966, 0x9e6, 0xa66, 0xae6, 0xb66, 0xbe6, 0xc66, 0xce6, 0xd66, 0xde6, 0xe50, 0xed0,
    0xf20, 0x1040, 0x1090, 0x17e0, 0x1810, 0x1946, 0x19d0, 0x1a80, 0x1a90, 0x1b50, 0x1bb0, 0x1c40, 0x1c50, 0xa620,
    0xa8d0, 0xa900, 0xa9d0, 0xa9f0, 0xaa50, 0xabf0, 0xff10,
  ];
  assert_eq!(zeros.len(), 37);
  for form in (0..=0x10ffff).filter_map(char::from_u32) {
    let code = u32::from(form);
    let digit = zeros.iter().find(|zero| (**zero..**zero + 10).contains(&code)).map(|zero| code - zero);
    if matches!(form, '/' | '?' | '#' | '@') || code <= 0x20 {
      continue;
    }
    let expected = |taken: bool| if taken { UrlVerdict::Accepted } else { UrlVerdict::Refused };
    assert_eq!(UrlRule::judge(format!("http://h:{form}").as_bytes()), expected(digit.is_some()), "{form:?}");
    // 2147483640 plus the digit is a port up to 2147483647.
    let last = format!("http://h:214748364{form}");
    assert_eq!(UrlRule::judge(last.as_bytes()), expected(digit.is_some_and(|digit| digit <= 7)), "{form:?}");
  }
  assert_accepted(&["http://h:\u{ff18}0", "http://h:-\u{661}", "http://h:+\u{a621}\u{967}8"]);
  assert_refused(&["http://h:-\u{662}", "http://h:\u{ff0b}1", "http://h:1\u{bd}", "http://h:\u{660}x"]);
  assert_accepted(&["http://[::1]:\u{966}"]);
}

#[test]
fn a_mail_address_has_more_than_white_space_before_the_fragment() {
  assert_accepted(&["mailto:x", "mailto:?", "mailto: x", "mailto:\u{a0}", "mailto:\u{2007}", "mailto:\u{202f}#"]);
  assert_accepted(&["mailto:\u{85}", "mailto:\u{feff}", "mailto:\u{1}\u{3000}", "jar:mailto:\u{3000}x!/"]);
  assert_refused(&[
    "mailto: #x",
    "mailto:\u{3000}",
    "mailto:\u{1680}\t\u{2028}",
    "mailto:\u{b}#",
    "jar:mailto:\u{3000}!/",
  ]);
  let blanks = (0x9..=0xd).chain(0x1c..=0x20).chain([0x1680]).chain(0x2000..=0x2006).chain(0x2008..=0x200a);
  let blanks: Vec<char> = blanks.chain([0x2028, 0x2029, 0x205f, 0x3000]).filter_map(char::from_u32).collect();
  for form in (0..=0x10ffff).filter_map(char::from_u32).filter(|form| *form != '#') {
    let expected = if blanks.contains(&form) { UrlVerdict::Refused } else { UrlVerdict::Accepted };
    assert_eq!(UrlRule::judge(format!("mailto:{form}#").as_bytes()), expected, "{form:?}");
  }
}

/// A byte that belongs to no character is neither a delimiter, nor a digit, nor white space.
#[test]
fn a_text_that_is_not_utf_8_is_judged_without_a_panic() {
  for text in [
    b"http://h:\xff".as_slice(),
    b"http://h:\xef\xbc",
    b"http://h:-\xd9",
    b"http://h:\xc0\xb1",
    b"http://h:\xe0\x80\xb1",
  ] {
    assert_eq!(UrlRule::judge(text), UrlVerdict::Refused, "{text:?}");
  }
  for text in
    [b"http://h\xff".as_slice(), b"http://\xe2\x84", b"http://\xf0\x9d", b"mailto:\xe3\x80", b"mailto:\xc0\xa0"]
  {
    assert_eq!(UrlRule::judge(text), UrlVerdict::Accepted, "{text:?}");
  }
}
