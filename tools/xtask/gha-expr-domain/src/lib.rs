// SPDX-License-Identifier: Apache-2.0
#![no_std]
//! Pure GitHub Actions expression evaluator subset needed for badge workflow checks (#1695, #1699).
//!
//! Covers literals (`null`, `true`, `false`, numbers, `'...'`), context property paths,
//! `!`, `==`, `!=`, `<`, `>`, `<=`, `>=`, `&&`, `||`, parentheses, `format`, `contains`,
//! and `startsWith`, with GitHub Actions loose equality, truthiness, and short-circuit semantics.

extern crate alloc;

use alloc::{
  boxed::Box,
  collections::BTreeMap,
  format,
  string::{String, ToString},
  vec::Vec,
};

/// Abstract value atom for Aeneas/Lean verification of truthiness, loose equality, and
/// short-circuiting.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Atom {
  Null,
  Bool(bool),
  Int(i64),
  /// Empty string `""` (falsy, coerces to 0).
  StrEmpty,
  /// Numeric string `"0"` (truthy, coerces to 0).
  StrZero,
  /// Numeric string `"1"` (truthy, coerces to 1).
  StrOne,
  /// Non-numeric non-empty string identified by a tag (truthy, coerces to NaN).
  StrWord(u8),
}

/// GitHub Actions truthiness on [`Atom`]: only `null`, `false`, `0`, and `""` are falsy.
pub fn truthy(atom: Atom) -> bool {
  match atom {
    | Atom::Null => false,
    | Atom::Bool(b) => b,
    | Atom::Int(n) => n != 0,
    | Atom::StrEmpty => false,
    | Atom::StrZero | Atom::StrOne | Atom::StrWord(_) => true,
  }
}

/// Numeric coercion on [`Atom`]: returns `None` for `NaN`.
pub fn to_num(atom: Atom) -> Option<i64> {
  match atom {
    | Atom::Null => Some(0),
    | Atom::Bool(false) => Some(0),
    | Atom::Bool(true) => Some(1),
    | Atom::Int(n) => Some(n),
    | Atom::StrEmpty => Some(0),
    | Atom::StrZero => Some(0),
    | Atom::StrOne => Some(1),
    | Atom::StrWord(_) => None,
  }
}

/// Whether an [`Atom`] is a string value.
pub fn is_str(atom: Atom) -> bool {
  matches!(atom, Atom::StrEmpty | Atom::StrZero | Atom::StrOne | Atom::StrWord(_))
}

/// GitHub Actions loose equality on [`Atom`].
///
/// Two strings compare equal iff they represent the same string (case-insensitively in the
/// concrete evaluator); otherwise both sides coerce to numbers and `NaN != NaN`.
pub fn loose_eq(left: Atom, right: Atom) -> bool {
  if is_str(left) && is_str(right) {
    match (left, right) {
      | (Atom::StrEmpty, Atom::StrEmpty) => true,
      | (Atom::StrZero, Atom::StrZero) => true,
      | (Atom::StrOne, Atom::StrOne) => true,
      | (Atom::StrWord(a), Atom::StrWord(b)) => a == b,
      | _ => false,
    }
  } else {
    match (to_num(left), to_num(right)) {
      | (Some(a), Some(b)) => a == b,
      | _ => false,
    }
  }
}

/// Logical negation `!v`: always produces a boolean atom.
pub fn eval_not(value: Atom) -> Atom {
  Atom::Bool(!truthy(value))
}

/// Value-preserving short-circuit `left && right`.
pub fn eval_and(left: Atom, right: Atom) -> Atom {
  if truthy(left) {
    right
  } else {
    left
  }
}

/// Value-preserving short-circuit `left || right`.
pub fn eval_or(left: Atom, right: Atom) -> Atom {
  if truthy(left) {
    left
  } else {
    right
  }
}

/// Equality `left == right`.
pub fn eval_eq(left: Atom, right: Atom) -> Atom {
  Atom::Bool(loose_eq(left, right))
}

/// Inequality `left != right`.
pub fn eval_ne(left: Atom, right: Atom) -> Atom {
  Atom::Bool(!loose_eq(left, right))
}

/// Composite value kind for reference-identity equality decisions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompositeKind {
  Array,
  Object,
}

/// Pure production decision for composite `==`: equal iff same kind and same immutable instance.
pub fn composite_ref_eq(left: CompositeKind, right: CompositeKind, same_ref: bool) -> bool {
  matches!((left, right), (CompositeKind::Array, CompositeKind::Array) | (CompositeKind::Object, CompositeKind::Object))
    && same_ref
}

/// Pure production decision for composite `!=`: exact negation of [`composite_ref_eq`].
pub fn composite_ref_ne(left: CompositeKind, right: CompositeKind, same_ref: bool) -> bool {
  !composite_ref_eq(left, right, same_ref)
}

/// Pure production selection for `&&`: evaluates and returns right operand iff left is truthy.
pub fn select_and_right(left_truthy: bool) -> bool {
  left_truthy
}

/// Pure production selection for `||`: evaluates and returns right operand iff left is falsy.
pub fn select_or_right(left_truthy: bool) -> bool {
  !left_truthy
}

/// Concrete runtime value in a GitHub Actions expression.
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
  Null,
  Bool(bool),
  Number(f64),
  Str(String),
  Array(Vec<Value>),
  Object(BTreeMap<String, Value>),
}

/// Error returned when tokenizing, parsing, or evaluating an expression fails.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EvalError {
  pub message: String,
}

impl EvalError {
  fn new(message: impl Into<String>) -> Self {
    Self { message: message.into() }
  }
}

/// GitHub Actions truthiness on a concrete [`Value`].
pub fn truthy_value(value: &Value) -> bool {
  match value {
    | Value::Null => false,
    | Value::Bool(b) => *b,
    | Value::Number(n) => *n != 0.0,
    | Value::Str(s) => !s.is_empty(),
    | Value::Array(_) | Value::Object(_) => true,
  }
}

/// GitHub Actions numeric coercion on a concrete [`Value`].
pub fn to_number_value(value: &Value) -> f64 {
  match value {
    | Value::Null => 0.0,
    | Value::Bool(false) => 0.0,
    | Value::Bool(true) => 1.0,
    | Value::Number(n) => *n,
    | Value::Str(s) => match s.trim() {
      | "" => 0.0,
      | t if is_json_number(t) => t.parse::<f64>().unwrap_or(f64::NAN),
      | _ => f64::NAN,
    },
    | Value::Array(_) | Value::Object(_) => f64::NAN,
  }
}

fn cmp_ignore_case(a: &str, b: &str) -> core::cmp::Ordering {
  a.chars().flat_map(char::to_uppercase).cmp(b.chars().flat_map(char::to_uppercase))
}

/// GitHub Actions loose equality on concrete [`Value`]s.
///
/// Composite values (`Array`, `Object`) are equal only when both references point to the same
/// immutable `Value` instance.
pub fn loose_equal_value(left: &Value, right: &Value) -> bool {
  if let (Some(lk), Some(rk)) = (composite_kind(left), composite_kind(right)) {
    return composite_ref_eq(lk, rk, core::ptr::eq(left, right));
  }
  match (left, right) {
    | (Value::Str(a), Value::Str(b)) => cmp_ignore_case(a, b).is_eq(),
    | (Value::Array(_), _) | (_, Value::Array(_)) | (Value::Object(_), _) | (_, Value::Object(_)) => false,
    | _ => {
      let a = to_number_value(left);
      let b = to_number_value(right);
      !a.is_nan() && !b.is_nan() && a == b
    },
  }
}

const MAX_SAFE_ARRAY_INDEX: f64 = 9_007_199_254_740_992.0;

fn skip_digits(b: &[u8], mut i: usize) -> usize {
  while i < b.len() && b[i].is_ascii_digit() {
    i += 1;
  }
  i
}

fn is_json_number(s: &str) -> bool {
  let b = s.as_bytes();
  let mut i = usize::from(b.first() == Some(&b'-'));
  match b.get(i) {
    | Some(b'0') => i += 1,
    | Some(b'1'..=b'9') => i = skip_digits(b, i),
    | _ => return false,
  }
  if b.get(i) == Some(&b'.') {
    let next = skip_digits(b, i + 1);
    if next == i + 1 {
      return false;
    }
    i = next;
  }
  if matches!(b.get(i), Some(b'e' | b'E')) {
    let exp = i + 1 + usize::from(matches!(b.get(i + 1), Some(b'+' | b'-')));
    let next = skip_digits(b, exp);
    if next == exp {
      return false;
    }
    i = next;
  }
  i == b.len()
}

#[derive(Clone, Debug)]
enum EvalVal<'a> {
  Borrowed(&'a Value),
  Owned(Value),
}

fn eval_val_ref<'a>(v: &'a EvalVal<'a>) -> &'a Value {
  match v {
    | EvalVal::Borrowed(x) => x,
    | EvalVal::Owned(x) => x,
  }
}

fn eval_val_owned(v: EvalVal<'_>) -> Value {
  match v {
    | EvalVal::Borrowed(x) => x.clone(),
    | EvalVal::Owned(x) => x,
  }
}

fn composite_kind(value: &Value) -> Option<CompositeKind> {
  match value {
    | Value::Array(_) => Some(CompositeKind::Array),
    | Value::Object(_) => Some(CompositeKind::Object),
    | _ => None,
  }
}

fn lookup_ref<'a>(map: &'a BTreeMap<String, Value>, key: &str) -> Option<&'a Value> {
  map.get(key).or_else(|| map.iter().find(|(k, _)| cmp_ignore_case(k, key).is_eq()).map(|(_, v)| v))
}

fn loose_equal_eval(left: &EvalVal<'_>, right: &EvalVal<'_>, negate: bool) -> bool {
  let (lv, rv) = (eval_val_ref(left), eval_val_ref(right));
  if let (Some(lk), Some(rk)) = (composite_kind(lv), composite_kind(rv)) {
    let same_ref = match (left, right) {
      | (EvalVal::Borrowed(a), EvalVal::Borrowed(b)) => core::ptr::eq(*a, *b),
      | _ => false,
    };
    return if negate { composite_ref_ne(lk, rk, same_ref) } else { composite_ref_eq(lk, rk, same_ref) };
  }
  let eq = if composite_kind(lv).is_some() || composite_kind(rv).is_some() { false } else { loose_equal_value(lv, rv) };
  if negate {
    !eq
  } else {
    eq
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Token {
  Num(String),
  Str(String),
  Ident(String),
  Op(String),
}

fn scan_number(input: &str, bytes: &[u8], start: usize) -> Result<usize, EvalError> {
  let mut pos = start;
  if bytes[pos] == b'0' && pos + 1 < bytes.len() && matches!(bytes[pos + 1], b'x' | b'o') {
    let is_hex = bytes[pos + 1] == b'x';
    pos += 2;
    let digits = pos;
    while pos < bytes.len() && if is_hex { bytes[pos].is_ascii_hexdigit() } else { matches!(bytes[pos], b'0'..=b'7') } {
      pos += 1;
    }
    if pos == digits || (pos < bytes.len() && (bytes[pos].is_ascii_alphanumeric() || bytes[pos] == b'_')) {
      return Err(EvalError::new(format!("invalid number literal at {:?}", &input[start..])));
    }
    return Ok(pos);
  }
  pos = skip_digits(bytes, pos + usize::from(bytes[pos] == b'-'));
  if pos + 1 < bytes.len() && bytes[pos] == b'.' && bytes[pos + 1].is_ascii_digit() {
    pos = skip_digits(bytes, pos + 1);
  }
  if pos < bytes.len() && matches!(bytes[pos], b'e' | b'E') {
    let exp = pos + 1 + usize::from(pos + 1 < bytes.len() && matches!(bytes[pos + 1], b'+' | b'-'));
    pos = skip_digits(bytes, exp);
    if pos == exp {
      return Err(EvalError::new("invalid exponent in number literal"));
    }
  }
  if pos < bytes.len() && (bytes[pos].is_ascii_alphabetic() || bytes[pos] == b'_') {
    return Err(EvalError::new(format!("invalid number literal at {:?}", &input[start..])));
  }
  Ok(pos)
}

fn scan_string(input: &str, bytes: &[u8], mut pos: usize) -> Result<(String, usize), EvalError> {
  pos += 1;
  let mut out = String::new();
  while pos < bytes.len() {
    if bytes[pos] == b'\'' {
      if pos + 1 < bytes.len() && bytes[pos + 1] == b'\'' {
        out.push('\'');
        pos += 2;
      } else {
        return Ok((out, pos + 1));
      }
    } else {
      let c = input[pos..].chars().next().ok_or_else(|| EvalError::new("unterminated string"))?;
      out.push(c);
      pos += c.len_utf8();
    }
  }
  Err(EvalError::new("unterminated string literal"))
}

fn tokenize(input: &str) -> Result<Vec<Token>, EvalError> {
  let bytes = input.as_bytes();
  let (mut pos, mut tokens) = (0, Vec::new());
  while pos < bytes.len() {
    while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
      pos += 1;
    }
    if pos >= bytes.len() {
      break;
    }
    let ch = bytes[pos];
    if ch == b'\'' {
      let (s, next) = scan_string(input, bytes, pos)?;
      tokens.push(Token::Str(s));
      pos = next;
    } else if ch.is_ascii_digit() || (ch == b'-' && pos + 1 < bytes.len() && bytes[pos + 1].is_ascii_digit()) {
      let end = scan_number(input, bytes, pos)?;
      tokens.push(Token::Num(input[pos..end].to_string()));
      pos = end;
    } else if ch.is_ascii_alphabetic() || ch == b'_' {
      let start = pos;
      pos += 1;
      while pos < bytes.len() && (bytes[pos].is_ascii_alphanumeric() || bytes[pos] == b'_' || bytes[pos] == b'-') {
        pos += 1;
      }
      tokens.push(Token::Ident(input[start..pos].to_string()));
    } else if pos + 1 < bytes.len() && matches!(&bytes[pos..pos + 2], b"&&" | b"||" | b"==" | b"!=" | b"<=" | b">=") {
      tokens.push(Token::Op(input[pos..pos + 2].to_string()));
      pos += 2;
    } else if matches!(ch, b'!' | b'(' | b')' | b'<' | b'>' | b'.' | b',' | b'[' | b']') {
      tokens.push(Token::Op((ch as char).to_string()));
      pos += 1;
    } else {
      let snippet: String = input[pos..].chars().take(20).collect();
      return Err(EvalError::new(format!("cannot read expression at {snippet:?}")));
    }
  }
  Ok(tokens)
}

#[derive(Clone, Debug)]
enum CmpOp {
  Eq,
  Ne,
  Lt,
  Gt,
  Le,
  Ge,
}

#[derive(Clone, Debug)]
enum Expr {
  Literal(Value),
  Ident(String),
  Not(Box<Expr>),
  Compare(CmpOp, Box<Expr>, Box<Expr>),
  And(Box<Expr>, Box<Expr>),
  Or(Box<Expr>, Box<Expr>),
  Prop(Box<Expr>, String),
  Index(Box<Expr>, Box<Expr>),
}

struct Parser {
  tokens: Vec<Token>,
  pos:    usize,
}

impl Parser {
  fn peek(&self) -> Option<&Token> {
    self.tokens.get(self.pos)
  }

  fn peek_op(&self, op: &str) -> bool {
    matches!(self.peek(), Some(Token::Op(s)) if s == op)
  }

  fn take(&mut self) -> Result<Token, EvalError> {
    let tok = self.tokens.get(self.pos).cloned().ok_or_else(|| EvalError::new("unexpected end of expression"))?;
    self.pos += 1;
    Ok(tok)
  }

  fn take_op(&mut self, expected: &str) -> Result<(), EvalError> {
    match self.take()? {
      | Token::Op(s) if s == expected => Ok(()),
      | other => Err(EvalError::new(format!("expected {expected:?}, found {other:?}"))),
    }
  }

  fn parse(&mut self) -> Result<Expr, EvalError> {
    let expr = self.parse_or()?;
    if self.pos != self.tokens.len() {
      return Err(EvalError::new(format!("unexpected {:?}", self.peek())));
    }
    Ok(expr)
  }

  fn parse_or(&mut self) -> Result<Expr, EvalError> {
    let mut expr = self.parse_and()?;
    while self.peek_op("||") {
      self.take_op("||")?;
      expr = Expr::Or(Box::new(expr), Box::new(self.parse_and()?));
    }
    Ok(expr)
  }

  fn parse_and(&mut self) -> Result<Expr, EvalError> {
    let mut expr = self.parse_equality()?;
    while self.peek_op("&&") {
      self.take_op("&&")?;
      expr = Expr::And(Box::new(expr), Box::new(self.parse_equality()?));
    }
    Ok(expr)
  }

  fn parse_equality(&mut self) -> Result<Expr, EvalError> {
    let mut expr = self.parse_relational()?;
    loop {
      let cmp_op = match self.peek() {
        | Some(Token::Op(op)) if op == "==" => CmpOp::Eq,
        | Some(Token::Op(op)) if op == "!=" => CmpOp::Ne,
        | _ => return Ok(expr),
      };
      self.take()?;
      expr = Expr::Compare(cmp_op, Box::new(expr), Box::new(self.parse_relational()?));
    }
  }

  fn parse_relational(&mut self) -> Result<Expr, EvalError> {
    let mut expr = self.parse_unary()?;
    loop {
      let cmp_op = match self.peek() {
        | Some(Token::Op(op)) => match op.as_str() {
          | "<" => CmpOp::Lt,
          | ">" => CmpOp::Gt,
          | "<=" => CmpOp::Le,
          | ">=" => CmpOp::Ge,
          | _ => return Ok(expr),
        },
        | _ => return Ok(expr),
      };
      self.take()?;
      expr = Expr::Compare(cmp_op, Box::new(expr), Box::new(self.parse_unary()?));
    }
  }

  fn parse_unary(&mut self) -> Result<Expr, EvalError> {
    if self.peek_op("!") {
      self.take_op("!")?;
      return Ok(Expr::Not(Box::new(self.parse_unary()?)));
    }
    self.parse_postfix()
  }

  fn parse_postfix(&mut self) -> Result<Expr, EvalError> {
    let (mut expr, mut can_deref) = self.parse_primary()?;
    loop {
      if self.peek_op(".") {
        if !can_deref {
          return Err(EvalError::new("property access on literal is not allowed"));
        }
        self.take_op(".")?;
        let Token::Ident(key) = self.take()? else {
          return Err(EvalError::new("expected property name"));
        };
        expr = Expr::Prop(Box::new(expr), key);
        can_deref = true;
      } else if self.peek_op("[") {
        self.take_op("[")?;
        let index = self.parse_or()?;
        self.take_op("]")?;
        expr = Expr::Index(Box::new(expr), Box::new(index));
        can_deref = true;
      } else {
        return Ok(expr);
      }
    }
  }

  fn parse_primary(&mut self) -> Result<(Expr, bool), EvalError> {
    match self.take()? {
      | Token::Op(s) if s == "(" => {
        let expr = self.parse_or()?;
        self.take_op(")")?;
        Ok((expr, true))
      },
      | Token::Num(raw) => Ok((Expr::Literal(Value::Number(parse_number(&raw)?)), false)),
      | Token::Str(s) => Ok((Expr::Literal(Value::Str(s)), false)),
      | Token::Ident(name) => match name.as_str() {
        | "true" => Ok((Expr::Literal(Value::Bool(true)), false)),
        | "false" => Ok((Expr::Literal(Value::Bool(false)), false)),
        | "null" => Ok((Expr::Literal(Value::Null), false)),
        | _ if self.peek_op("(") => Err(EvalError::new(format!("unsupported function {name:?}"))),
        | _ => Ok((Expr::Ident(name), true)),
      },
      | other => Err(EvalError::new(format!("unexpected token {other:?}"))),
    }
  }
}

fn parse_number(raw: &str) -> Result<f64, EvalError> {
  if let Some((digits, radix)) =
    raw.strip_prefix("0x").map(|s| (s, 16)).or_else(|| raw.strip_prefix("0o").map(|s| (s, 8)))
  {
    return u64::from_str_radix(digits, radix)
      .map(|v| v as f64)
      .map_err(|_| EvalError::new(format!("invalid number {raw:?}")));
  }
  raw.parse::<f64>().map_err(|_| EvalError::new(format!("invalid number {raw:?}")))
}

fn eval_expr<'a>(expr: &Expr, context: &'a BTreeMap<String, Value>) -> Result<EvalVal<'a>, EvalError> {
  match expr {
    | Expr::Literal(v) => Ok(EvalVal::Owned(v.clone())),
    | Expr::Ident(name) => Ok(lookup_ref(context, name).map_or(EvalVal::Owned(Value::Null), EvalVal::Borrowed)),
    | Expr::Not(inner) => Ok(EvalVal::Owned(Value::Bool(!truthy_value(eval_val_ref(&eval_expr(inner, context)?))))),
    | Expr::Compare(op, left, right) => {
      let (lv, rv) = (eval_expr(left, context)?, eval_expr(right, context)?);
      let result = match op {
        | CmpOp::Eq => loose_equal_eval(&lv, &rv, false),
        | CmpOp::Ne => loose_equal_eval(&lv, &rv, true),
        | _ => compare_order(op, eval_val_ref(&lv), eval_val_ref(&rv)),
      };
      Ok(EvalVal::Owned(Value::Bool(result)))
    },
    | Expr::And(left, right) => {
      let lv = eval_expr(left, context)?;
      if select_and_right(truthy_value(eval_val_ref(&lv))) {
        eval_expr(right, context)
      } else {
        Ok(lv)
      }
    },
    | Expr::Or(left, right) => {
      let lv = eval_expr(left, context)?;
      if select_or_right(truthy_value(eval_val_ref(&lv))) {
        eval_expr(right, context)
      } else {
        Ok(lv)
      }
    },
    | Expr::Prop(base, key) => match eval_expr(base, context)? {
      | EvalVal::Borrowed(Value::Object(m)) => {
        Ok(lookup_ref(m, key).map_or(EvalVal::Owned(Value::Null), EvalVal::Borrowed))
      },
      | EvalVal::Owned(Value::Object(m)) => Ok(EvalVal::Owned(lookup_ref(&m, key).cloned().unwrap_or(Value::Null))),
      | _ => Ok(EvalVal::Owned(Value::Null)),
    },
    | Expr::Index(base, index) => {
      let (bv, iv) = (eval_expr(base, context)?, eval_expr(index, context)?);
      Ok(member(bv, eval_val_ref(&iv)))
    },
  }
}

fn compare_order(op: &CmpOp, left: &Value, right: &Value) -> bool {
  let ord = match (left, right) {
    | (Value::Str(a), Value::Str(b)) => Some(cmp_ignore_case(a, b)),
    | _ => to_number_value(left).partial_cmp(&to_number_value(right)),
  };
  matches!(
    (op, ord),
    (CmpOp::Lt, Some(core::cmp::Ordering::Less))
      | (CmpOp::Gt, Some(core::cmp::Ordering::Greater))
      | (CmpOp::Le, Some(core::cmp::Ordering::Less | core::cmp::Ordering::Equal))
      | (CmpOp::Ge, Some(core::cmp::Ordering::Greater | core::cmp::Ordering::Equal))
  )
}

fn object_index_key(key: &Value) -> Option<String> {
  match key {
    | Value::Null => Some(String::new()),
    | Value::Bool(b) => Some(if *b { "true" } else { "false" }.into()),
    | Value::Number(n) if n.is_nan() => Some("NaN".into()),
    | Value::Number(n) if *n == 0.0 => Some("0".into()),
    | Value::Number(n) if n.is_infinite() => Some(if n.is_sign_positive() { "Infinity" } else { "-Infinity" }.into()),
    | Value::Number(n) => Some(format!("{n}")),
    | Value::Str(s) => Some(s.clone()),
    | Value::Array(_) | Value::Object(_) => None,
  }
}

fn array_index(key: &Value) -> Option<usize> {
  let n = to_number_value(key);
  if !n.is_finite() || n < 0.0 || n >= MAX_SAFE_ARRAY_INDEX {
    return None;
  }
  usize::try_from(n as u64).ok()
}

fn member<'a>(value: EvalVal<'a>, key: &Value) -> EvalVal<'a> {
  match value {
    | EvalVal::Borrowed(Value::Object(m)) => {
      object_index_key(key).and_then(|k| lookup_ref(m, &k)).map_or(EvalVal::Owned(Value::Null), EvalVal::Borrowed)
    },
    | EvalVal::Owned(Value::Object(m)) => {
      EvalVal::Owned(object_index_key(key).and_then(|k| lookup_ref(&m, &k).cloned()).unwrap_or(Value::Null))
    },
    | EvalVal::Borrowed(Value::Array(items)) => {
      array_index(key).and_then(|i| items.get(i)).map_or(EvalVal::Owned(Value::Null), EvalVal::Borrowed)
    },
    | EvalVal::Owned(Value::Array(items)) => {
      EvalVal::Owned(array_index(key).and_then(|i| items.get(i).cloned()).unwrap_or(Value::Null))
    },
    | _ => EvalVal::Owned(Value::Null),
  }
}

/// Evaluates `expression` (with or without its `${{ }}` wrapper) in `context`.
pub fn evaluate(expression: &str, context: &BTreeMap<String, Value>) -> Result<Value, EvalError> {
  let trimmed = expression.trim();
  let body =
    if let Some(inner) = trimmed.strip_prefix("${{").and_then(|s| s.strip_suffix("}}")) { inner } else { trimmed };
  let tokens = tokenize(body)?;
  let mut parser = Parser { tokens, pos: 0 };
  let ast = parser.parse()?;
  eval_expr(&ast, context).map(eval_val_owned)
}

/// Evaluates `expression` and converts the result using GitHub Actions truthiness.
pub fn eval_bool(expression: &str, context: &BTreeMap<String, Value>) -> Result<bool, EvalError> {
  Ok(truthy_value(&evaluate(expression, context)?))
}
