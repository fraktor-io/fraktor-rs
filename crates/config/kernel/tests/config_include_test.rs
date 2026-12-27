// SPDX-License-Identifier: Apache-2.0

//! `include` statements that resolve to an empty object, as `WireConfig.scala:61-82` of Apache Pekko
//! v2.0.0 resolves them. The syntax is that of "Include syntax" in `HOCON.md` of config 1.4.9.

use fraktor_config_kernel::{Config, ConfigError};

fn parse(input: &str) -> Result<String, ConfigError> {
  Config::parse_str_ignoring_includes(input).map(|config| config.to_string())
}

fn assert_malformed(input: &str, expected: &str) {
  match parse(input) {
    | Err(ConfigError::Parse { reason, .. }) => assert!(reason.contains(expected), "{input:?}: {reason}"),
    | other => panic!("{input:?}: {other:?}"),
  }
}

#[test]
fn every_form_of_include_resolves_to_nothing() {
  for resource in [
    r#""foo.conf""#,
    r#""""foo.conf""""#,
    r#"file("/etc/foo.conf")"#,
    r#"classpath("reference.conf")"#,
    r#"url("https://example.com/foo.conf")"#,
    r#"required("foo.conf")"#,
    r#"required( "foo.conf" )"#,
    r#"required(file("foo.conf"))"#,
    r#"required( classpath( "foo.conf" ) )"#,
    r#"required(url("file:/foo.conf"))"#,
    "file(\n  \"foo.conf\" # comment\n)",
  ] {
    assert_eq!(parse(&format!("include {resource}\na = 1")), Ok(r#"{"a":1}"#.into()), "{resource}");
    assert_eq!(parse(&format!("a = 1, include {resource}")), Ok(r#"{"a":1}"#.into()), "{resource}");
    assert_eq!(parse(&format!("a {{ include\n{resource}, b = 1 }}")), Ok(r#"{"a":{"b":1}}"#.into()), "{resource}");
    assert_eq!(parse(&format!("{{include {resource}}}")), Ok("{}".into()), "{resource}");
  }
  assert_eq!(parse(r#"include"foo.conf",include "bar.conf""#), Ok("{}".into()));
  assert_eq!(parse("include # comment\n \"foo.conf\""), Ok("{}".into()));
}

#[test]
fn include_is_special_only_as_the_whole_start_of_a_key() {
  for (input, json) in [
    ("a : include", r#"{"a":"include"}"#),
    ("a = [ include ]", r#"{"a":["include"]}"#),
    ("foo include = 1", r#"{"foo include":1}"#),
    (r#""include" = 1"#, r#"{"include":1}"#),
    ("includes = 1", r#"{"includes":1}"#),
    ("include-x = 1", r#"{"include-x":1}"#),
    ("include.foo = 1", r#"{"include":{"foo":1}}"#),
    ("a.include = 1", r#"{"a":{"include":1}}"#),
  ] {
    assert_eq!(parse(input), Ok(json.into()), "{input}");
    assert_eq!(Config::parse_str(input).map(|config| config.to_string()), Ok(json.into()), "{input}");
  }
}

#[test]
fn a_malformed_include_is_refused() {
  for input in ["include", "include : { a : 1 }", "include = 1", "include { a : 1 }", "include += 1", "include ${x}"] {
    assert_malformed(input, "expected a quoted resource name");
  }
  for input in [
    "include foo",
    "include foo = 1",
    r#"include file ("f")"#,
    r#"include File("f")"#,
    r#"include required ("f")"#,
    r#"include required(required("f"))"#,
    r#"include required(file ("f"))"#,
    "include required()",
  ] {
    assert_malformed(input, "expected a quoted resource name");
  }
  for input in ["include file(f)", "include file()", "include url(", r#"include classpath(x"f")"#, "include file(${x})"]
  {
    assert_malformed(input, "expected a quoted string");
  }
  for input in
    [r#"include file("f""#, r#"include file("a" "b")"#, r#"include required("f""#, r#"include required(file("f") x)"#]
  {
    assert_malformed(input, "expected ')'");
  }
  for input in [r#"include "a" "b""#, r#"include "a" : 1"#, r#"include "a" b = 1"#, r#"{include "f" include "g"}"#] {
    assert_malformed(input, "between object fields");
  }
  assert_malformed(r#"include "f"#, "unclosed");
  assert_malformed(r#"include "f",,a = 1"#, "duplicate comma");
}

/// The parser makes the URL before it asks the includer, so a text that is none fails there.
#[test]
fn an_include_of_an_invalid_url_is_refused() {
  for url in [
    "http://h/x",
    "HTTPS://h",
    " http://h ",
    "url:http://h",
    "ftp://h/x",
    "file:x",
    "http:x",
    "http://",
    "http://h:",
    "http://h:-1/",
    "http://h:99999/",
    "http://h:+80/",
    "http://h:-0/",
    "http://h:-01/",
    "http://h:0000000000080/",
    "http://h:2147483647/",
    "http://a:b@c:d@h:bad/",
    "http://a@b@[zz/",
    "http://@/",
    "http://h/@:x",
    "http://u:p@h/",
    "http://h?x:y",
    "http://h#x:y",
    "http://[::1]:80/",
    "http://[::1%lo0]/",
    "http://[::00001]/",
    "http://[::01.02.03.004]/",
    "http://[::1%a%b]/",
    "http://[::1]:/",
    "http://[::1]:-1/",
    "http://u:p@[::ffff:1.2.3.4]:80/",
    "mailto:x",
    "jar:file:/x!/y",
    "jar:file:/x!/y!/z",
    "JAR:url:file:/x!/y#z!/w",
    "url:jar:#x",
    " jar:#x",
    "jar:http://h:80!/x",
    "jrt:/x",
    "jmod:/x",
    "http://\u{e9}/",
    "http://h:\u{ff18}\u{660}/",
    "mailto:\u{a0}",
  ] {
    assert_eq!(parse(&format!(r#"include url("{url}")"#)), Ok("{}".into()), "{url}");
  }
  for url in [
    "",
    "foo.conf",
    "junk:junk",
    "http://h:bad/x",
    "http://h:-2/",
    "http://h:80x",
    "http://h:+/",
    "http://h:-/",
    "http://h:--1/",
    "http://h:2147483648/",
    "http://h:42949672960/",
    "http://h: 80/",
    "url:url:http://h",
    ":x",
    "http",
    "httpx:x",
    "http://a:b:80/",
    "file://h:bad/x",
    "http://[::1/x",
    "http://[::1]x/",
    "http://[zz]/x",
    "http://[]/",
    "http://[%lo0]/",
    "http://[::1%]/",
    "http://[::1%a[b]/",
    "http://[::10000]/",
    "http://[::1]:x/",
    "http://[::1]:-2/",
    "http://[1.2.3.4]/",
    "jar:foo",
    "jar:file:/x!",
    "jar:file:/x/!",
    "jar:!/",
    "jar:junk:x!/y",
    "jar:http://h:bad/!/x",
    "jrt://h:bad/",
    "mailto:",
    "mailto:#x",
    "jar:jar:file:/x!/y!/z",
    "jar:file:/x#y!/z",
    " jar:file:/x!/y",
    "url:jar:file:/x!/y",
    "http://u[@h/",
    "http://u:[@[::1]/",
    "http://a@b@h\\\\x/",
    "http://a b/",
    "http://a^b/",
    "http://a\u{2100}b/",
    "http://h:-\u{662}/",
    "mailto: #x",
    "mailto:\u{3000}",
  ] {
    assert_malformed(&format!(r#"include url("{url}")"#), "invalid URL");
    assert_malformed(&format!(r#"include required(url("{url}"))"#), "invalid URL");
  }
}

/// Without an includer a statement cannot be followed, and dropping it unasked would hide that.
#[test]
fn a_parser_without_an_includer_refuses_an_include() {
  for input in [r#"include "foo.conf""#, r#"a { include file("foo.conf") }"#, "include = 1"] {
    match Config::parse_str(input) {
      | Err(ConfigError::Parse { reason, .. }) => assert!(reason.contains("include"), "{input}: {reason}"),
      | other => panic!("{input}: {other:?}"),
    }
  }
}

/// `Config.getString` of config 1.4.9 answers the text of a number as written.
#[test]
fn a_number_keeps_its_spelling_as_a_string() {
  let config = Config::parse_str("a = 1.50, b = -2e3, c = 1.5").expect("numbers");
  for (path, text) in [("a", "1.50"), ("b", "-2e3"), ("c", "1.5")] {
    assert_eq!(config.get_string(path), Ok(text.into()));
  }
  assert_eq!(config.to_string(), r#"{"a":1.5,"b":-2000,"c":1.5}"#);
}
