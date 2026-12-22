// SPDX-License-Identifier: Apache-2.0

//! Unit tests for the JSON tokenizer covering the CFG-03 `TokenizerTest` inventory cases.

use alloc::{format, string::ToString, vec, vec::Vec};

use fraktor_config_domain::text::NestingBudget;

use super::{Token, TokenKind, Tokenizer};
use crate::{config_error::ConfigError, value::Origin};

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

#[test]
fn tokenize_empty_newlines_strings_and_numbers() {
  let eof1 = vec![Token { kind: TokenKind::Eof, line: 1 }];
  assert_eq!((tokenize_all("").expect("e"), tokenize_all(" \t\r ").expect("ws")), (eof1.clone(), eof1));
  let nl = tokenize_all("{\n\"a\"\n:\r\n1\n}").expect("nl");
  assert_eq!(nl.iter().map(|t| t.line).collect::<Vec<_>>(), vec![1, 2, 3, 4, 5, 5]);
  assert_eq!((&nl[1].kind, &nl[3].kind), (&TokenKind::String("a".to_string()), &TokenKind::Int(1)));

  let esc = tokenize_all(r#""a\"\\\/\b\f\n\r\t\u0041\uD83D\uDE00""#).expect("esc");
  assert_eq!(esc[0].kind, TokenKind::String("a\"\\/\x08\x0c\n\r\tA😀".to_string()));
  for bad in [r#""\x""#, r#""\u123""#, r#""\uZZZZ""#, r#""\uD800""#, r#""\uDC00""#, "\"raw\nline\""] {
    assert!(matches!(tokenize_all(bad), Err(ConfigError::Parse { origin, .. }) if origin.line() == 1));
  }
  let n = tokenize_all("[0,-0,42,-123,9223372036854775807,-9223372036854775808,0.5,-12.34,1e5,2.5E-2]").expect("n");
  assert_eq!(
    (&n[1].kind, &n[5].kind, &n[9].kind, &n[11].kind),
    (&TokenKind::Int(0), &TokenKind::Int(42), &TokenKind::Int(i64::MAX), &TokenKind::Int(i64::MIN))
  );
  assert!(matches!(n[13].kind, TokenKind::Double(v) if (v.get() - 0.5).abs() < f64::EPSILON));
  assert!(matches!(n[17].kind, TokenKind::Double(v) if (v.get() - 100_000.0).abs() < f64::EPSILON));
  for bad in ["01", "-01", ".5", "1.", "1e", "1e+", "123abc"] {
    assert!(matches!(tokenize_all(bad), Err(ConfigError::Parse { origin, .. }) if origin.line() == 1));
  }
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

  let huge_num = "9".repeat(100_000);
  let mut num_bytes = Tokenizer::new(&huge_num, Origin::new("t", 1), NestingBudget::new(32, 10, 10));
  assert!(matches!(
    num_bytes.next_token(),
    Err(ConfigError::Parse { ref reason, .. }) if reason == "document byte limit exceeded"
  ));
  assert_eq!(num_bytes.pos, 0);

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
      &TokenKind::Int(1),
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
  assert_eq!(no_nl[0].kind, TokenKind::Int(1));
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
