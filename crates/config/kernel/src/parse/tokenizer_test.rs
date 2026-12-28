// SPDX-License-Identifier: Apache-2.0

//! Unit tests for the JSON tokenizer covering the CFG-03 `TokenizerTest` inventory cases.

use alloc::{
  format,
  string::{String, ToString},
  vec,
  vec::Vec,
};

use fraktor_config_kernel_domain::text::NestingBudget;

use super::{Token, TokenKind, Tokenizer};
use crate::{
  config_error::ConfigError,
  value::{BigInt, ConfigValue, NonNanF64, Origin},
};

fn tokenize_all(input: &str) -> Result<Vec<Token>, ConfigError> {
  let (mut t, mut out) =
    (Tokenizer::new(input, Origin::new("t", 1), NestingBudget::new(64, 65_536, 16_384)), Vec::new());
  loop {
    let tok = t.next_token()?;
    let done = matches!(tok.kind, TokenKind::Eof);
    out.push(tok);
    if done {
      return Ok(out);
    }
  }
}

fn int(number: i64) -> TokenKind {
  TokenKind::Number(ConfigValue::Int(number, Origin::new("t", 1)))
}

fn big_int(text: &str) -> TokenKind {
  TokenKind::Number(ConfigValue::BigInt(BigInt::parse(text).expect("an integer"), Origin::new("t", 1)))
}

fn double(value: f64) -> TokenKind {
  TokenKind::Number(ConfigValue::Double(NonNanF64::new(value).expect("a number"), Origin::new("t", 1)))
}

#[test]
fn tokenize_empty_newlines_strings_and_numbers() {
  let eof1 = vec![Token { kind: TokenKind::Eof, line: 1 }];
  assert_eq!((tokenize_all("").expect("e"), tokenize_all(" \t\r ").expect("ws")), (eof1.clone(), eof1));
  let nl = tokenize_all("{\n\"a\"\n:\r\n1\n}").expect("nl");
  assert_eq!(nl.iter().map(|t| t.line).collect::<Vec<_>>(), vec![1, 2, 3, 4, 5, 5]);
  assert_eq!((&nl[1].kind, &nl[3].kind), (&TokenKind::String("a".to_string()), &int(1)));

  let esc = tokenize_all(r#""a\"\\\/\b\f\n\r\t\u0041\uD83D\uDE00""#).expect("esc");
  assert_eq!(esc[0].kind, TokenKind::String("a\"\\/\x08\x0c\n\r\tA😀".to_string()));
  for bad in [r#""\x""#, r#""\u123""#, r#""\uZZZZ""#, r#""\uD800""#, r#""\uDC00""#, "\"raw\nline\""] {
    assert!(matches!(tokenize_all(bad), Err(ConfigError::Parse { origin, .. }) if origin.line() == 1));
  }
  let n = tokenize_all("[0,-0,42,-123,9223372036854775807,-9223372036854775808,0.5,-12.34,1e5,2.5E-2]").expect("n");
  assert_eq!((&n[1].kind, &n[5].kind, &n[9].kind, &n[11].kind), (&int(0), &int(42), &int(i64::MAX), &int(i64::MIN)));
  assert_eq!(n[13].kind, double(0.5));
  assert_eq!(n[17].kind, double(100_000.0));
  assert!(matches!(tokenize_all("1e+"), Err(ConfigError::Parse { origin, .. }) if origin.line() == 1));
  for malformed in ["1e", "-", "-."] {
    assert_eq!(tokenize_all(malformed).expect(malformed)[0].kind, TokenKind::Unquoted(malformed.to_string()));
  }
  let split = tokenize_all("123abc").expect("number then text");
  assert_eq!((&split[0].kind, &split[1].kind), (&int(123), &TokenKind::Unquoted("abc".to_string())));
  assert_eq!(tokenize_all(".5").expect("unquoted dot5")[0].kind, TokenKind::Unquoted(".5".to_string()));
}

#[test]
fn tokenize_exact_big_integers_outside_i64_range() {
  let samples = [
    "9223372036854775808",
    "9223372036854775809",
    "18446744073709551615",
    "18446744073709551616",
    "340282366920938463463374607431768211455",
    "-9223372036854775809",
  ];
  for raw in samples {
    let toks = tokenize_all(raw).expect(raw);
    assert_eq!(toks[0].kind, big_int(raw));
  }
  let huge = format!("1{}", "0".repeat(400));
  let toks = tokenize_all(&huge).expect("401-digit integer");
  assert_eq!(toks[0].kind, big_int(&huge));
  let dec = tokenize_all("18446744073709551615.0").expect("decimal");
  assert_eq!(dec[0].kind, double(18_446_744_073_709_551_615.0));
  let sci = tokenize_all("1e20").expect("sci");
  assert_eq!(sci[0].kind, double(1e20));
}

#[test]
fn tokenizer_enforces_token_and_byte_budgets_before_scanning_full_string() {
  let huge = format!("{{\"{}\":1}}", "x".repeat(100_000));

  let mut zero_tokens = Tokenizer::new(&huge, Origin::new("t", 1), NestingBudget::new(32, 1_000_000, 0));
  assert!(matches!(
    zero_tokens.next_token(),
    Err(ConfigError::Parse { ref reason, .. }) if reason == "document token limit exceeded"
  ));
  assert_eq!(zero_tokens.pos, 0);

  let mut one_token = Tokenizer::new(&huge, Origin::new("t", 1), NestingBudget::new(32, 1_000_000, 1));
  assert_eq!(one_token.next_token().expect("brace").kind, TokenKind::Punct(b'{'));
  assert!(matches!(
    one_token.next_token(),
    Err(ConfigError::Parse { ref reason, .. }) if reason == "document token limit exceeded"
  ));
  assert_eq!(one_token.pos, 1);

  let mut tight_bytes = Tokenizer::new(&huge, Origin::new("t", 1), NestingBudget::new(32, 16, 100));
  assert_eq!(tight_bytes.next_token().expect("brace").kind, TokenKind::Punct(b'{'));
  assert!(matches!(
    tight_bytes.next_token(),
    Err(ConfigError::Parse { ref reason, .. }) if reason == "document byte limit exceeded"
  ));
  assert_eq!(tight_bytes.pos, 16);
  assert_eq!(tight_bytes.budget.bytes(), 16);

  let mut escape_bytes = Tokenizer::new(r#""\u0041\u0041""#, Origin::new("t", 1), NestingBudget::new(32, 10, 10));
  assert!(matches!(
    escape_bytes.next_token(),
    Err(ConfigError::Parse { ref reason, .. }) if reason == "document byte limit exceeded"
  ));
  assert_eq!(escape_bytes.pos, 7);
  assert_eq!(escape_bytes.budget.bytes(), 7);

  let huge_ws = format!("{}{{}}", " ".repeat(100_000));
  let mut ws_bytes = Tokenizer::new(&huge_ws, Origin::new("t", 1), NestingBudget::new(32, 10, 10));
  assert!(matches!(
    ws_bytes.next_token(),
    Err(ConfigError::Parse { ref reason, .. }) if reason == "document byte limit exceeded"
  ));
  assert_eq!(ws_bytes.pos, 10);

  let huge_comment = format!("#{}\n{{}}", "c".repeat(100_000));
  let mut comment_bytes = Tokenizer::new(&huge_comment, Origin::new("t", 1), NestingBudget::new(32, 12, 10));
  assert!(matches!(
    comment_bytes.next_token(),
    Err(ConfigError::Parse { ref reason, .. }) if reason == "document byte limit exceeded"
  ));
  assert_eq!(comment_bytes.pos, 12);
}

#[test]
fn tokenizer_stops_scanning_a_number_when_the_byte_budget_runs_out() {
  let huge_num = "9".repeat(100_000);
  let mut num_bytes = Tokenizer::new(&huge_num, Origin::new("t", 1), NestingBudget::new(32, 10, 10));
  assert!(matches!(
    num_bytes.next_token(),
    Err(ConfigError::Parse { ref reason, .. }) if reason == "document byte limit exceeded"
  ));
  assert_eq!((num_bytes.pos, num_bytes.budget.bytes()), (10, 10));

  let exact_num = "9".repeat(10);
  let mut exact_bytes = Tokenizer::new(&exact_num, Origin::new("t", 1), NestingBudget::new(32, 10, 10));
  assert_eq!(exact_bytes.next_token().expect("a number").kind, int(9_999_999_999));
}

#[test]
fn comments_handled_in_various_contexts_and_bom_whitespace() {
  let doc =
    "\u{FEFF}# leading\n{\u{00A0}// inline\n\"a\"# after key\n=# after eq\n1# after num\n\"b\"// c\n:true// at eof\n}";
  let toks = tokenize_all(doc).expect("comments and BOM");
  assert_eq!(
    toks.iter().map(|t| &t.kind).collect::<Vec<_>>(),
    vec![
      &TokenKind::Punct(b'{'),
      &TokenKind::String("a".to_string()),
      &TokenKind::Punct(b'='),
      &int(1),
      &TokenKind::String("b".to_string()),
      &TokenKind::Punct(b':'),
      &TokenKind::Bool(true),
      &TokenKind::Punct(b'}'),
      &TokenKind::Eof,
    ]
  );
  assert_eq!(toks[0].line, 2);
  assert_eq!(toks[3].line, 5);
  assert_eq!(toks[6].line, 7);

  let in_str = tokenize_all(r##""# not a comment // still string""##).expect("in string");
  assert_eq!(in_str[0].kind, TokenKind::String("# not a comment // still string".to_string()));
  let no_nl = tokenize_all("1//eof").expect("comment at eof");
  assert_eq!(no_nl[0].kind, int(1));
  let hash_no_nl = tokenize_all("true#eof").expect("hash at eof");
  assert_eq!(hash_no_nl[0].kind, TokenKind::Bool(true));
  assert_eq!(tokenize_all("# only comment").expect("only comment"), vec![Token { kind: TokenKind::Eof, line: 1 }]);
  assert_eq!(tokenize_all("// only comment").expect("only slash"), vec![Token { kind: TokenKind::Eof, line: 1 }]);
}

#[test]
fn tokenize_reserved_chars_reports_parse_error_with_line() {
  for ch in ['$', '!', '&', '*', '+', '?', '@', '\\', '^', '`'] {
    let input = format!("\n{ch}");
    let err = tokenize_all(&input).unwrap_err();
    assert!(
      matches!(&err, ConfigError::Parse { origin, reason } if origin.line() == 2 && reason.contains("reserved")),
      "char={ch:?} err={err:?}"
    );
  }
}

#[test]
fn tokenize_keywords_unquoted_text_spaces_and_mixed_strings() {
  let kinds = |s: &str| tokenize_all(s).expect(s).into_iter().map(|t| t.kind).collect::<Vec<_>>();
  assert_eq!(kinds("truefoo"), vec![TokenKind::Bool(true), TokenKind::Unquoted("foo".into()), TokenKind::Eof]);
  assert_eq!(kinds("falsefoo"), vec![TokenKind::Bool(false), TokenKind::Unquoted("foo".into()), TokenKind::Eof]);
  assert_eq!(kinds("nullfoo"), vec![TokenKind::Null, TokenKind::Unquoted("foo".into()), TokenKind::Eof]);
  assert_eq!(kinds("true foo"), vec![TokenKind::Bool(true), TokenKind::Unquoted("foo".into()), TokenKind::Eof]);
  assert_eq!(kinds("(foo)"), vec![TokenKind::Unquoted("(foo)".into()), TokenKind::Eof]);
  assert_eq!(kinds("foo(bar)"), vec![TokenKind::Unquoted("foo(bar)".into()), TokenKind::Eof]);
  assert_eq!(kinds("footrue"), vec![TokenKind::Unquoted("footrue".into()), TokenKind::Eof]);
  assert_eq!(kinds("foo true"), vec![TokenKind::Unquoted("foo true".into()), TokenKind::Eof]);
  assert_eq!(kinds("a/b"), vec![TokenKind::Unquoted("a/b".into()), TokenKind::Eof]);
  assert_eq!(kinds("/usr/bin"), vec![TokenKind::Unquoted("/usr/bin".into()), TokenKind::Eof]);
  assert_eq!(kinds("foo/bar//comment"), vec![TokenKind::Unquoted("foo/bar".into()), TokenKind::Eof]);
  assert_eq!(kinds("foo bar"), vec![TokenKind::Unquoted("foo bar".into()), TokenKind::Eof]);
  assert_eq!(kinds("   foo   bar   "), vec![TokenKind::Unquoted("foo   bar".into()), TokenKind::Eof]);
  assert_eq!(kinds("  foo\t\u{00A0}bar  # c"), vec![TokenKind::Unquoted("foo\t\u{00A0}bar".into()), TokenKind::Eof]);
  assert_eq!(kinds("foo bar // c"), vec![TokenKind::Unquoted("foo bar".into()), TokenKind::Eof]);
  assert_eq!(
    kinds("foo\"bar\"baz"),
    vec![
      TokenKind::Unquoted("foo".into()),
      TokenKind::String("bar".into()),
      TokenKind::Unquoted("baz".into()),
      TokenKind::Eof
    ]
  );
  assert_eq!(
    kinds("foo \"bar\" baz"),
    vec![
      TokenKind::Unquoted("foo".into()),
      TokenKind::String("bar".into()),
      TokenKind::Unquoted("baz".into()),
      TokenKind::Eof
    ]
  );
}

#[test]
fn tokenize_triple_quoted_strings_invalid_strings_and_budgets() {
  let kinds = |s: &str| tokenize_all(s).expect(s).into_iter().map(|t| t.kind).collect::<Vec<_>>();
  assert_eq!(kinds("\"\"\"\"\"\""), vec![TokenKind::String(String::new()), TokenKind::Eof]);
  assert_eq!(kinds("\"\"\"bar\"\"\""), vec![TokenKind::String("bar".into()), TokenKind::Eof]);
  assert_eq!(kinds(r##""""\n\t\"\\ \u0041""""##), vec![TokenKind::String(r#"\n\t\"\\ \u0041"#.into()), TokenKind::Eof]);
  assert_eq!(kinds("\"\"\"bar\"\"\"\""), vec![TokenKind::String("bar\"".into()), TokenKind::Eof]);
  assert_eq!(kinds("\"\"\"\"bar\"\"\"\""), vec![TokenKind::String("\"bar\"".into()), TokenKind::Eof]);
  assert_eq!(kinds("\"\"\"bar\"\"\"\"\""), vec![TokenKind::String("bar\"\"".into()), TokenKind::Eof]);
  assert_eq!(kinds("\"\"\"\"\"\"\"\"\""), vec![TokenKind::String("\"\"\"".into()), TokenKind::Eof]);
  assert_eq!(kinds("\"\"\"a\"b\"\"c\"\"\""), vec![TokenKind::String("a\"b\"\"c".into()), TokenKind::Eof]);

  let multi = tokenize_all("\"\"\"foo\nbar\nbaz\"\"\"\n1").expect("multiline");
  assert_eq!(
    multi,
    vec![
      Token { kind: TokenKind::String("foo\nbar\nbaz".into()), line: 1 },
      Token { kind: int(1), line: 4 },
      Token { kind: TokenKind::Eof, line: 4 },
    ]
  );

  for (bad, line) in [
    ("\"unclosed", 1),
    ("\n\"\\q\"", 2),
    ("\"\\uD800\"", 1),
    ("\"raw\tcontrol\"", 1),
    ("\"\"\"unclosed", 1),
    ("\n\"\"\"still\nunclosed\"\"", 2),
  ] {
    let err = tokenize_all(bad).unwrap_err();
    assert!(matches!(&err, ConfigError::Parse { origin, .. } if origin.line() == line), "bad={bad:?} err={err:?}");
  }

  for huge in [
    "a".repeat(100_000),
    format!("a{}b", " ".repeat(100_000)),
    format!("a{}#c", " ".repeat(100_000)),
    format!("\"\"\"{}\"\"\"", "x".repeat(100_000)),
  ] {
    let mut tok = Tokenizer::new(&huge, Origin::new("t", 1), NestingBudget::new(32, 16, 100));
    assert!(matches!(
      tok.next_token(),
      Err(ConfigError::Parse { ref reason, .. }) if reason == "document byte limit exceeded"
    ));
  }
}
