// SPDX-License-Identifier: Apache-2.0
//! The declarations of one `.qnt` file that coverage needs: types, state variables and actions.

use std::collections::{BTreeMap, BTreeSet};

use crate::qnt_imports::{extract_direct_imports, lex_quint, Token};

/// A Quint type as far as it says where sum-type values sit inside a state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Ty {
  Named { name: String, args: Vec<Ty> },
  Record(BTreeMap<String, Ty>),
  Map(Box<Ty>, Box<Ty>),
  Tuple(Vec<Ty>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum TypeDecl {
  Alias(Ty),
  /// Variant names with the type of their payload.
  Sum(BTreeMap<String, Option<Ty>>),
}

#[derive(Debug, Default)]
pub(super) struct SpecSource {
  pub(super) imports:      Vec<String>,
  pub(super) types:        BTreeMap<String, TypeDecl>,
  /// A file with several modules may declare one variable name with several types.
  pub(super) vars:         BTreeMap<String, Vec<Ty>>,
  pub(super) actions:      BTreeSet<String>,
  /// The identifiers of each alternative of each `any { .. }`, with the action that holds it.
  pub(super) alternatives: Vec<Alternative>,
}

#[derive(Debug)]
pub(super) struct Alternative {
  pub(super) owner:  String,
  pub(super) idents: Vec<String>,
}

impl SpecSource {
  pub(super) fn parse(path: &str, text: &str) -> Result<Self, String> {
    let imports = extract_direct_imports(path, text)?;
    let tokens = lex_quint(text).ok_or_else(|| format!("cannot lex Quint source `{path}`"))?;
    let mut source = Self { imports, ..Self::default() };
    let mut cursor = Cursor { tokens: &tokens, at: 0 };
    while let Some(token) = cursor.next() {
      let Token::Ident(keyword) = token else { continue };
      let parsed = match keyword.as_str() {
        | "type" => source.type_decl(&mut cursor),
        | "var" => source.var_decl(&mut cursor),
        | "action" => source.action_decl(&mut cursor),
        | _ => Some(()),
      };
      parsed.ok_or_else(|| format!("cannot read a `{keyword}` declaration in `{path}`"))?;
    }
    Ok(source)
  }

  fn type_decl(&mut self, cursor: &mut Cursor<'_>) -> Option<()> {
    let name = cursor.ident()?;
    if cursor.eat("[") {
      cursor.list("]")?;
    }
    if !cursor.eat("=") {
      return Some(());
    }
    let decl = cursor.type_body()?;
    match (self.types.get_mut(&name), decl) {
      | (Some(TypeDecl::Sum(known)), TypeDecl::Sum(more)) => known.extend(more),
      | (Some(_), _) => {},
      | (None, decl) => {
        self.types.insert(name, decl);
      },
    }
    Some(())
  }

  fn var_decl(&mut self, cursor: &mut Cursor<'_>) -> Option<()> {
    let name = cursor.ident()?;
    if !cursor.eat(":") {
      return None;
    }
    let ty = cursor.ty()?;
    let known = self.vars.entry(name).or_default();
    if !known.contains(&ty) {
      known.push(ty);
    }
    Some(())
  }

  fn action_decl(&mut self, cursor: &mut Cursor<'_>) -> Option<()> {
    let owner = cursor.ident()?;
    let body = &cursor.tokens[cursor.at..];
    let end = body.iter().position(starts_declaration).unwrap_or(body.len());
    let body = &body[..end];
    for (at, pair) in body.windows(2).enumerate() {
      if is_ident(&pair[0], "any") && is_symbol(&pair[1], "{") {
        let found = split_alternatives(&body[at + 2..]);
        self.alternatives.extend(found.into_iter().map(|idents| Alternative { owner: owner.clone(), idents }));
      }
    }
    self.actions.insert(owner);
    cursor.at += end;
    Some(())
  }
}

/// `val` and `def` are left out, because they also occur inside the body of an action.
fn starts_declaration(token: &Token) -> bool {
  let keywords = ["action", "run", "var", "type", "temporal", "const", "assume", "module", "import", "export"];
  keywords.iter().any(|keyword| is_ident(token, keyword))
}

/// The identifiers of each comma-separated alternative up to the brace that closes the block.
fn split_alternatives(tokens: &[Token]) -> Vec<Vec<String>> {
  let mut alternatives = vec![Vec::new()];
  let mut depth = 0usize;
  for token in tokens {
    match token {
      | Token::Symbol(symbol) => match symbol.as_str() {
        | "{" | "(" | "[" => depth += 1,
        | "}" | ")" | "]" if depth == 0 => break,
        | "}" | ")" | "]" => depth -= 1,
        | "," if depth == 0 => alternatives.push(Vec::new()),
        | _ => {},
      },
      | Token::Ident(name) => alternatives.last_mut().into_iter().for_each(|idents| idents.push(name.clone())),
      | _ => {},
    }
  }
  alternatives
}

fn is_ident(token: &Token, name: &str) -> bool {
  matches!(token, Token::Ident(ident) if ident == name)
}

fn is_symbol(token: &Token, name: &str) -> bool {
  matches!(token, Token::Symbol(symbol) if symbol == name)
}

struct Cursor<'a> {
  tokens: &'a [Token],
  at:     usize,
}

impl<'a> Cursor<'a> {
  fn next(&mut self) -> Option<&'a Token> {
    let token = self.tokens.get(self.at)?;
    self.at += 1;
    Some(token)
  }

  fn peeks(&self, symbol: &str) -> bool {
    self.tokens.get(self.at).is_some_and(|token| is_symbol(token, symbol))
  }

  fn eat(&mut self, symbol: &str) -> bool {
    let found = self.peeks(symbol);
    self.at += usize::from(found);
    found
  }

  fn ident(&mut self) -> Option<String> {
    match self.next()? {
      | Token::Ident(name) => Some(name.clone()),
      | _ => None,
    }
  }

  /// A name without the module that qualifies it.
  fn unqualified(&mut self) -> Option<String> {
    let mut name = self.ident()?;
    while self.eat("::") {
      name = self.ident()?;
    }
    Some(name)
  }

  /// The right side of `type X =`: a sum when it has a `|` or a payload, otherwise an alias.
  fn type_body(&mut self) -> Option<TypeDecl> {
    let start = self.at;
    let mut is_sum = self.eat("|");
    if matches!(self.tokens.get(self.at), Some(Token::Ident(_))) {
      let mut variants = BTreeMap::new();
      loop {
        let name = self.ident()?;
        let payload = if self.eat("(") { Some(tuple(self.list(")")?)) } else { None };
        is_sum |= payload.is_some() || self.peeks("|");
        variants.insert(name, payload);
        if !self.eat("|") {
          break;
        }
      }
      if is_sum {
        return Some(TypeDecl::Sum(variants));
      }
    }
    self.at = start;
    self.ty().map(TypeDecl::Alias)
  }

  fn ty(&mut self) -> Option<Ty> {
    let from = if self.eat("{") {
      self.record()?
    } else if self.eat("(") {
      tuple(self.list(")")?)
    } else {
      let name = self.unqualified()?;
      let args = if self.eat("[") { self.list("]")? } else { Vec::new() };
      Ty::Named { name, args }
    };
    if self.eat("->") {
      return Some(Ty::Map(Box::new(from), Box::new(self.ty()?)));
    }
    Some(from)
  }

  fn list(&mut self, close: &str) -> Option<Vec<Ty>> {
    let mut items = Vec::new();
    while !self.eat(close) {
      items.push(self.ty()?);
      if !self.eat(",") && !self.peeks(close) {
        return None;
      }
    }
    Some(items)
  }

  fn record(&mut self) -> Option<Ty> {
    let mut fields = BTreeMap::new();
    while !self.eat("}") {
      let name = self.ident()?;
      if !self.eat(":") {
        return None;
      }
      fields.insert(name, self.ty()?);
      if !self.eat(",") && !self.peeks("}") {
        return None;
      }
    }
    Some(Ty::Record(fields))
  }
}

/// One type in parentheses is that type.
fn tuple(mut items: Vec<Ty>) -> Ty {
  if items.len() == 1 {
    items.remove(0)
  } else {
    Ty::Tuple(items)
  }
}
