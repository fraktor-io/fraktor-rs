// SPDX-License-Identifier: Apache-2.0
//! The declarations of one `.qnt` file that coverage needs: types, state variables and actions.

use std::{
  collections::{BTreeMap, BTreeSet},
  mem,
};

use crate::qnt_imports::{extract_direct_imports, lex_quint, parse_import_export, Token};

/// A Quint type as far as it says where sum-type values sit inside a state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Ty {
  /// `path` is `[X, T]` for `X::T`.
  Named {
    path: Vec<String>,
    args: Vec<Ty>,
  },
  Record(BTreeMap<String, Ty>),
  Map(Box<Ty>, Box<Ty>),
  Tuple(Vec<Ty>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct TypeDecl {
  /// `a` of `type Box[a] = ..`.
  pub(super) params: Vec<String>,
  pub(super) body:   TypeBody,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum TypeBody {
  Alias(Ty),
  /// Variant names with the type of their payload.
  Sum(BTreeMap<String, Option<Ty>>),
}

/// The names that a clause brings into scope without a qualifier.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Opened {
  Nothing,
  All,
  One(String),
}

/// An `import` or `export` clause of a module.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Import {
  /// The file of `from "..."`; without it the module is in the same file.
  pub(super) file:     Option<String>,
  pub(super) module:   String,
  pub(super) alias:    Option<String>,
  pub(super) opened:   Opened,
  pub(super) exported: bool,
}

#[derive(Debug, Default)]
pub(super) struct Module {
  pub(super) name:         String,
  pub(super) imports:      Vec<Import>,
  pub(super) types:        BTreeMap<String, TypeDecl>,
  pub(super) vars:         BTreeMap<String, Ty>,
  pub(super) actions:      BTreeSet<String>,
  /// Each alternative of each `any { .. }`.
  pub(super) alternatives: Vec<Alternative>,
}

#[derive(Debug, Default)]
pub(super) struct SpecSource {
  /// The files that the clauses of all modules name.
  pub(super) imports: Vec<String>,
  pub(super) modules: Vec<Module>,
}

#[derive(Debug)]
pub(super) struct Alternative {
  /// The action that holds the block.
  pub(super) owner: String,
  /// The names in it, `[r, push]` for `r::push`.
  pub(super) names: Vec<Vec<String>>,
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
        | "module" => source.module_decl(&mut cursor),
        | "import" | "export" => source.import_decl(path, &mut cursor),
        | "type" => source.type_decl(&mut cursor),
        | "var" => source.var_decl(&mut cursor),
        | "action" => source.action_decl(&mut cursor),
        | _ => Some(()),
      };
      parsed.ok_or_else(|| format!("cannot read a `{keyword}` declaration in `{path}`"))?;
    }
    Ok(source)
  }

  fn module_decl(&mut self, cursor: &mut Cursor<'_>) -> Option<()> {
    let name = cursor.ident()?;
    self.modules.push(Module { name, ..Module::default() });
    Some(())
  }

  /// Reads the clause whose keyword the cursor has just passed.
  fn import_decl(&mut self, path: &str, cursor: &mut Cursor<'_>) -> Option<()> {
    let start = cursor.at - 1;
    let (end, found) = parse_import_export(path, cursor.tokens, start)?;
    let exported = is_ident(&cursor.tokens[start], "export");
    let module = cursor.ident()?;
    cursor.skip_parentheses();
    let opened = if !cursor.eat(".") {
      Opened::Nothing
    } else if cursor.eat("*") {
      Opened::All
    } else {
      Opened::One(cursor.ident()?)
    };
    let has_alias = cursor.tokens.get(cursor.at).is_some_and(|token| is_ident(token, "as"));
    let alias = if has_alias { cursor.tokens.get(cursor.at + 1).and_then(ident_of) } else { None };
    cursor.at = end;
    let file = found.map(|(_, file)| file);
    self.modules.last_mut()?.imports.push(Import { file, module, alias, opened, exported });
    Some(())
  }

  fn type_decl(&mut self, cursor: &mut Cursor<'_>) -> Option<()> {
    let name = cursor.ident()?;
    let mut params = Vec::new();
    if cursor.eat("[") {
      while !cursor.eat("]") {
        params.push(cursor.ident()?);
        if !cursor.eat(",") && !cursor.peeks("]") {
          return None;
        }
      }
    }
    if !cursor.eat("=") {
      return Some(());
    }
    let body = cursor.type_body()?;
    self.modules.last_mut()?.types.insert(name, TypeDecl { params, body });
    Some(())
  }

  fn var_decl(&mut self, cursor: &mut Cursor<'_>) -> Option<()> {
    let name = cursor.ident()?;
    if !cursor.eat(":") {
      return None;
    }
    let ty = cursor.ty()?;
    self.modules.last_mut()?.vars.insert(name, ty);
    Some(())
  }

  fn action_decl(&mut self, cursor: &mut Cursor<'_>) -> Option<()> {
    let owner = cursor.ident()?;
    let module = self.modules.last_mut()?;
    let body = &cursor.tokens[cursor.at..];
    let end = body.iter().position(starts_declaration).unwrap_or(body.len());
    let body = &body[..end];
    for (at, pair) in body.windows(2).enumerate() {
      if is_ident(&pair[0], "any") && is_symbol(&pair[1], "{") {
        let found = split_alternatives(&body[at + 2..]);
        module.alternatives.extend(found.into_iter().map(|names| Alternative { owner: owner.clone(), names }));
      }
    }
    module.actions.insert(owner);
    cursor.at += end;
    Some(())
  }
}

/// `val` and `def` are left out, because they also occur inside the body of an action.
fn starts_declaration(token: &Token) -> bool {
  let keywords = ["action", "run", "var", "type", "temporal", "const", "assume", "module", "import", "export"];
  keywords.iter().any(|keyword| is_ident(token, keyword))
}

/// The names in each comma-separated alternative up to the brace that closes the block.
fn split_alternatives(tokens: &[Token]) -> Vec<Vec<Vec<String>>> {
  let mut alternatives: Vec<Vec<Vec<String>>> = vec![Vec::new()];
  let mut depth = 0usize;
  let mut qualified = false;
  for token in tokens {
    let after_qualifier = mem::replace(&mut qualified, is_symbol(token, "::"));
    match token {
      | Token::Symbol(symbol) => match symbol.as_str() {
        | "{" | "(" | "[" => depth += 1,
        | "}" | ")" | "]" if depth == 0 => break,
        | "}" | ")" | "]" => depth -= 1,
        | "," if depth == 0 => alternatives.push(Vec::new()),
        | _ => {},
      },
      | Token::Ident(name) => {
        let Some(names) = alternatives.last_mut() else { continue };
        match names.last_mut() {
          | Some(path) if after_qualifier => path.push(name.clone()),
          | _ => names.push(vec![name.clone()]),
        }
      },
      | _ => {},
    }
  }
  alternatives
}

fn is_ident(token: &Token, name: &str) -> bool {
  matches!(token, Token::Ident(ident) if ident == name)
}

fn ident_of(token: &Token) -> Option<String> {
  match token {
    | Token::Ident(name) => Some(name.clone()),
    | _ => None,
  }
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
    ident_of(self.next()?)
  }

  /// A name after the instances that qualify it.
  fn path(&mut self) -> Option<Vec<String>> {
    let mut path = vec![self.ident()?];
    while self.eat("::") {
      path.push(self.ident()?);
    }
    Some(path)
  }

  /// Skips `(N = 3)`, the constants of an instance.
  fn skip_parentheses(&mut self) {
    let mut depth = 0usize;
    while self.peeks("(") || depth > 0 {
      depth += usize::from(self.peeks("("));
      depth -= usize::from(self.peeks(")"));
      self.at += 1;
    }
  }

  /// The right side of `type X =`: a sum when it has a `|` or a payload, otherwise an alias.
  fn type_body(&mut self) -> Option<TypeBody> {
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
        return Some(TypeBody::Sum(variants));
      }
    }
    self.at = start;
    self.ty().map(TypeBody::Alias)
  }

  fn ty(&mut self) -> Option<Ty> {
    let from = if self.eat("{") {
      self.record()?
    } else if self.eat("(") {
      tuple(self.list(")")?)
    } else {
      let path = self.path()?;
      let args = if self.eat("[") { self.list("]")? } else { Vec::new() };
      Ty::Named { path, args }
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
