// SPDX-License-Identifier: Apache-2.0

//! Unit tests for the JSON tokenizer covering the CFG-03 `TokenizerTest` inventory cases.

use alloc::{string::ToString, vec, vec::Vec};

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
