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
    | Value::Number(n) => !n.is_nan() && *n != 0.0,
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
    | Value::Str(s) => {
      let trimmed = s.trim();
      if trimmed.is_empty() {
        0.0
      } else {
        trimmed.parse::<f64>().unwrap_or(f64::NAN)
      }
    },
    | Value::Array(_) | Value::Object(_) => f64::NAN,
  }
}

/// GitHub Actions loose equality on concrete [`Value`]s.
pub fn loose_equal_value(left: &Value, right: &Value) -> bool {
  match (left, right) {
    | (Value::Str(a), Value::Str(b)) => a.eq_ignore_ascii_case(b),
    | (Value::Array(_), _) | (_, Value::Array(_)) | (Value::Object(_), _) | (_, Value::Object(_)) => false,
    | _ => {
      let a = to_number_value(left);
      let b = to_number_value(right);
      !a.is_nan() && !b.is_nan() && a == b
    },
  }
}

const TWO_POW_64: f64 = 18_446_744_073_709_551_616.0;
const MAX_SAFE_ARRAY_INDEX: f64 = 9_007_199_254_740_992.0;

fn value_to_string(value: &Value) -> String {
  match value {
    | Value::Null => String::new(),
    | Value::Bool(b) => if *b { "true" } else { "false" }.to_string(),
    | Value::Number(n) => {
      if n.is_finite() && *n >= 0.0 && *n < TWO_POW_64 && (*n as u64) as f64 == *n {
        format!("{}", *n as u64)
      } else if n.is_finite() && *n >= (i64::MIN as f64) && *n < 0.0 && (*n as i64) as f64 == *n {
        format!("{}", *n as i64)
      } else {
        format!("{n}")
      }
    },
    | Value::Str(s) => s.clone(),
    | Value::Array(_) => "Array".to_string(),
    | Value::Object(_) => "Object".to_string(),
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Token {
  Num(String),
  Str(String),
  Ident(String),
  Op(String),
}

fn tokenize(input: &str) -> Result<Vec<Token>, EvalError> {
  let bytes = input.as_bytes();
  let mut pos = 0;
  let mut tokens = Vec::new();
  while pos < bytes.len() {
    while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
      pos += 1;
    }
    if pos >= bytes.len() {
      break;
    }
    let ch = bytes[pos];
    if ch == b'\'' {
      pos += 1;
      let mut out = String::new();
      let mut closed = false;
      while pos < bytes.len() {
        if bytes[pos] == b'\'' {
          if pos + 1 < bytes.len() && bytes[pos + 1] == b'\'' {
            out.push('\'');
            pos += 2;
          } else {
            pos += 1;
            closed = true;
            break;
          }
        } else {
          let rest = &input[pos..];
          let c = rest.chars().next().ok_or_else(|| EvalError::new("unterminated string"))?;
          out.push(c);
          pos += c.len_utf8();
        }
      }
      if !closed {
        return Err(EvalError::new("unterminated string literal"));
      }
      tokens.push(Token::Str(out));
    } else if ch.is_ascii_digit() {
      let start = pos;
      while pos < bytes.len() && bytes[pos].is_ascii_digit() {
        pos += 1;
      }
      if pos + 1 < bytes.len() && bytes[pos] == b'.' && bytes[pos + 1].is_ascii_digit() {
        pos += 1;
        while pos < bytes.len() && bytes[pos].is_ascii_digit() {
          pos += 1;
        }
      }
      tokens.push(Token::Num(input[start..pos].to_string()));
    } else if ch.is_ascii_alphabetic() || ch == b'_' {
      let start = pos;
      pos += 1;
      while pos < bytes.len() && (bytes[pos].is_ascii_alphanumeric() || bytes[pos] == b'_' || bytes[pos] == b'-') {
        pos += 1;
      }
      tokens.push(Token::Ident(input[start..pos].to_string()));
    } else if pos + 1 < bytes.len() && matches!(&bytes[pos..pos + 2], b"&&" | b"||" | b"==" | b"!=" | b"<=" | b">=") {
      let op = core::str::from_utf8(&bytes[pos..pos + 2]).map_err(|_| EvalError::new("invalid operator"))?;
      tokens.push(Token::Op(op.to_string()));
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
  Call(String, Vec<Expr>),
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
      let right = self.parse_and()?;
      expr = Expr::Or(Box::new(expr), Box::new(right));
    }
    Ok(expr)
  }

  fn parse_and(&mut self) -> Result<Expr, EvalError> {
    let mut expr = self.parse_comparison()?;
    while self.peek_op("&&") {
      self.take_op("&&")?;
      let right = self.parse_comparison()?;
      expr = Expr::And(Box::new(expr), Box::new(right));
    }
    Ok(expr)
  }

  fn parse_comparison(&mut self) -> Result<Expr, EvalError> {
    let left = self.parse_unary()?;
    if let Some(Token::Op(op)) = self.peek().cloned() {
      let cmp = match op.as_str() {
        | "==" => Some(CmpOp::Eq),
        | "!=" => Some(CmpOp::Ne),
        | "<" => Some(CmpOp::Lt),
        | ">" => Some(CmpOp::Gt),
        | "<=" => Some(CmpOp::Le),
        | ">=" => Some(CmpOp::Ge),
        | _ => None,
      };
      if let Some(cmp_op) = cmp {
        self.take()?;
        let right = self.parse_unary()?;
        return Ok(Expr::Compare(cmp_op, Box::new(left), Box::new(right)));
      }
    }
    Ok(left)
  }

  fn parse_unary(&mut self) -> Result<Expr, EvalError> {
    if self.peek_op("!") {
      self.take_op("!")?;
      let inner = self.parse_unary()?;
      return Ok(Expr::Not(Box::new(inner)));
    }
    self.parse_postfix()
  }

  fn parse_postfix(&mut self) -> Result<Expr, EvalError> {
    let mut expr = self.parse_primary()?;
    loop {
      if self.peek_op(".") {
        if matches!(expr, Expr::Literal(Value::Number(_))) {
          return Err(EvalError::new("property access on numeric literal is not allowed"));
        }
        self.take_op(".")?;
        let key = match self.take()? {
          | Token::Ident(name) => name,
          | other => return Err(EvalError::new(format!("expected property name, found {other:?}"))),
        };
        expr = Expr::Prop(Box::new(expr), key);
      } else if self.peek_op("[") {
        self.take_op("[")?;
        let index = self.parse_or()?;
        self.take_op("]")?;
        expr = Expr::Index(Box::new(expr), Box::new(index));
      } else {
        break;
      }
    }
    Ok(expr)
  }

  fn parse_primary(&mut self) -> Result<Expr, EvalError> {
    match self.take()? {
      | Token::Op(s) if s == "(" => {
        let expr = self.parse_or()?;
        self.take_op(")")?;
        Ok(expr)
      },
      | Token::Num(raw) => {
        let num = raw.parse::<f64>().map_err(|_| EvalError::new(format!("invalid number {raw:?}")))?;
        Ok(Expr::Literal(Value::Number(num)))
      },
      | Token::Str(s) => Ok(Expr::Literal(Value::Str(s))),
      | Token::Ident(name) => match name.as_str() {
        | "true" => Ok(Expr::Literal(Value::Bool(true))),
        | "false" => Ok(Expr::Literal(Value::Bool(false))),
        | "null" => Ok(Expr::Literal(Value::Null)),
        | _ if self.peek_op("(") => self.parse_call(name),
        | _ => Ok(Expr::Ident(name)),
      },
      | other => Err(EvalError::new(format!("unexpected token {other:?}"))),
    }
  }

  fn parse_call(&mut self, name: String) -> Result<Expr, EvalError> {
    self.take_op("(")?;
    let mut args = Vec::new();
    if !self.peek_op(")") {
      args.push(self.parse_or()?);
      while self.peek_op(",") {
        self.take_op(",")?;
        args.push(self.parse_or()?);
      }
    }
    self.take_op(")")?;
    validate_call_signature(&name, args.len())?;
    Ok(Expr::Call(name, args))
  }
}

fn validate_call_signature(name: &str, arity: usize) -> Result<(), EvalError> {
  if name.eq_ignore_ascii_case("format") {
    if arity < 1 {
      return Err(EvalError::new("format() requires a template argument"));
    }
    return Ok(());
  }
  if name.eq_ignore_ascii_case("contains") {
    if arity != 2 {
      return Err(EvalError::new(format!("contains() requires 2 arguments, found {arity}")));
    }
    return Ok(());
  }
  if name.eq_ignore_ascii_case("startsWith") {
    if arity != 2 {
      return Err(EvalError::new(format!("startsWith() requires 2 arguments, found {arity}")));
    }
    return Ok(());
  }
  Err(EvalError::new(format!("unsupported function {name:?}")))
}

fn eval_expr(expr: &Expr, context: &BTreeMap<String, Value>) -> Result<Value, EvalError> {
  match expr {
    | Expr::Literal(v) => Ok(v.clone()),
    | Expr::Ident(name) => Ok(context.get(name).cloned().unwrap_or(Value::Null)),
    | Expr::Not(inner) => Ok(Value::Bool(!truthy_value(&eval_expr(inner, context)?))),
    | Expr::Compare(op, left, right) => {
      let lv = eval_expr(left, context)?;
      let rv = eval_expr(right, context)?;
      let result = match op {
        | CmpOp::Eq => loose_equal_value(&lv, &rv),
        | CmpOp::Ne => !loose_equal_value(&lv, &rv),
        | CmpOp::Lt | CmpOp::Gt | CmpOp::Le | CmpOp::Ge => compare_order(op, &lv, &rv),
      };
      Ok(Value::Bool(result))
    },
    | Expr::And(left, right) => {
      let lv = eval_expr(left, context)?;
      if truthy_value(&lv) {
        eval_expr(right, context)
      } else {
        Ok(lv)
      }
    },
    | Expr::Or(left, right) => {
      let lv = eval_expr(left, context)?;
      if truthy_value(&lv) {
        Ok(lv)
      } else {
        eval_expr(right, context)
      }
    },
    | Expr::Prop(base, key) => {
      let bv = eval_expr(base, context)?;
      match bv {
        | Value::Object(map) => Ok(map.get(key).cloned().unwrap_or(Value::Null)),
        | _ => Ok(Value::Null),
      }
    },
    | Expr::Index(base, index) => {
      let bv = eval_expr(base, context)?;
      let iv = eval_expr(index, context)?;
      member(&bv, &iv)
    },
    | Expr::Call(name, arg_exprs) => {
      let mut args = Vec::with_capacity(arg_exprs.len());
      for arg in arg_exprs {
        args.push(eval_expr(arg, context)?);
      }
      eval_call(name, &args)
    },
  }
}

fn compare_order(op: &CmpOp, left: &Value, right: &Value) -> bool {
  if let (Value::Str(a), Value::Str(b)) = (left, right) {
    let ord = a.to_ascii_lowercase().cmp(&b.to_ascii_lowercase());
    return match op {
      | CmpOp::Lt => ord.is_lt(),
      | CmpOp::Gt => ord.is_gt(),
      | CmpOp::Le => ord.is_le(),
      | CmpOp::Ge => ord.is_ge(),
      | _ => false,
    };
  }
  let (a, b) = (to_number_value(left), to_number_value(right));
  match op {
    | CmpOp::Lt => a < b,
    | CmpOp::Gt => a > b,
    | CmpOp::Le => a <= b,
    | CmpOp::Ge => a >= b,
    | _ => false,
  }
}

fn eval_call(name: &str, args: &[Value]) -> Result<Value, EvalError> {
  if name.eq_ignore_ascii_case("format") {
    let Some((first, rest)) = args.split_first() else {
      return Err(EvalError::new("format() requires a template argument"));
    };
    let template = value_to_string(first);
    return Ok(Value::Str(eval_format(&template, rest)?));
  }
  if name.eq_ignore_ascii_case("contains") {
    if args.len() != 2 {
      return Err(EvalError::new(format!("contains() requires 2 arguments, found {}", args.len())));
    }
    let found = match &args[0] {
      | Value::Array(items) => items.iter().any(|el| loose_equal_value(el, &args[1])),
      | other => value_to_string(other).to_ascii_lowercase().contains(&value_to_string(&args[1]).to_ascii_lowercase()),
    };
    return Ok(Value::Bool(found));
  }
  if name.eq_ignore_ascii_case("startsWith") {
    if args.len() != 2 {
      return Err(EvalError::new(format!("startsWith() requires 2 arguments, found {}", args.len())));
    }
    let search = value_to_string(&args[0]).to_ascii_lowercase();
    let prefix = value_to_string(&args[1]).to_ascii_lowercase();
    return Ok(Value::Bool(search.starts_with(&prefix)));
  }
  Err(EvalError::new(format!("unsupported function {name:?}")))
}

fn member(value: &Value, key: &Value) -> Result<Value, EvalError> {
  match (value, key) {
    | (Value::Object(map), Value::Str(k)) => Ok(map.get(k).cloned().unwrap_or(Value::Null)),
    | (Value::Object(_), other) => Err(EvalError::new(format!("unsupported object index {other:?}"))),
    | (Value::Array(items), Value::Number(n)) => {
      if !n.is_finite() || *n < 0.0 || *n >= MAX_SAFE_ARRAY_INDEX || (*n as u64) as f64 != *n {
        return Err(EvalError::new(format!("unsupported array index {n}")));
      }
      let idx = usize::try_from(*n as u64).map_err(|_| EvalError::new(format!("array index out of range {n}")))?;
      Ok(items.get(idx).cloned().unwrap_or(Value::Null))
    },
    | (Value::Array(_), other) => Err(EvalError::new(format!("unsupported array index {other:?}"))),
    | _ => Ok(Value::Null),
  }
}

fn eval_format(template: &str, args: &[Value]) -> Result<String, EvalError> {
  let bytes = template.as_bytes();
  let mut out = String::new();
  let mut i = 0;
  while i < bytes.len() {
    if bytes[i] == b'{' {
      if i + 1 < bytes.len() && bytes[i + 1] == b'{' {
        out.push('{');
        i += 2;
        continue;
      }
      let mut j = i + 1;
      while j < bytes.len() && bytes[j] != b'}' {
        j += 1;
      }
      if j >= bytes.len() {
        return Err(EvalError::new("unclosed format placeholder"));
      }
      let inner = &template[i + 1..j];
      if inner.is_empty() || !inner.bytes().all(|b| b.is_ascii_digit()) {
        return Err(EvalError::new(format!("invalid format placeholder {{{inner}}}")));
      }
      let idx =
        inner.parse::<usize>().map_err(|_| EvalError::new(format!("invalid format placeholder index {{{inner}}}")))?;
      let arg = args.get(idx).ok_or_else(|| EvalError::new(format!("undefined format placeholder {{{idx}}}")))?;
      out.push_str(&value_to_string(arg));
      i = j + 1;
      continue;
    }
    if bytes[i] == b'}' {
      if i + 1 < bytes.len() && bytes[i + 1] == b'}' {
        out.push('}');
        i += 2;
        continue;
      }
      return Err(EvalError::new("unmatched closing brace in format template"));
    }
    let ch = template[i..].chars().next().ok_or_else(|| EvalError::new("unexpected end of format template"))?;
    out.push(ch);
    i += ch.len_utf8();
  }
  Ok(out)
}

/// Evaluates `expression` (with or without its `${{ }}` wrapper) in `context`.
pub fn evaluate(expression: &str, context: &BTreeMap<String, Value>) -> Result<Value, EvalError> {
  let trimmed = expression.trim();
  let body =
    if let Some(inner) = trimmed.strip_prefix("${{").and_then(|s| s.strip_suffix("}}")) { inner } else { trimmed };
  let tokens = tokenize(body)?;
  let mut parser = Parser { tokens, pos: 0 };
  let ast = parser.parse()?;
  eval_expr(&ast, context)
}

/// Evaluates `expression` and converts the result using GitHub Actions truthiness.
pub fn eval_bool(expression: &str, context: &BTreeMap<String, Value>) -> Result<bool, EvalError> {
  Ok(truthy_value(&evaluate(expression, context)?))
}
