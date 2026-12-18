// SPDX-License-Identifier: Apache-2.0
#![no_std]

/// Language of a Markdown file: `*.ja.md` is Japanese, any other `*.md` is English.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lang {
  En,
  Ja,
}

/// What a relative link points at, decided from the resolved target path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Target {
  /// A directory or a non-Markdown file.
  Other,
  /// A Markdown file in the given language.
  Markdown(Lang),
}

/// Facts about one relative link in a tracked Markdown file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Link {
  pub source:      Lang,
  pub target:      Target,
  /// The resolved target is tracked.
  pub tracked:     bool,
  /// An English target `foo.md` has a tracked `foo.ja.md`.
  pub ja_sibling:  bool,
  /// The target is the source's own counterpart (`foo.md` and `foo.ja.md` in one directory).
  pub counterpart: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
  Valid,
  Missing,
  JaToEn,
  EnToJa,
}

/// Rejects broken links and cross-language links other than the language switcher.
pub fn verdict(link: Link) -> Verdict {
  if !link.tracked {
    return Verdict::Missing;
  }
  if link.counterpart {
    return Verdict::Valid;
  }
  match (link.source, link.target) {
    | (Lang::Ja, Target::Markdown(Lang::En)) if link.ja_sibling => Verdict::JaToEn,
    | (Lang::En, Target::Markdown(Lang::Ja)) => Verdict::EnToJa,
    | _ => Verdict::Valid,
  }
}

impl Verdict {
  /// Stable code printed by the CLI and named by the Quint spec.
  pub fn code(self) -> &'static str {
    match self {
      | Verdict::Valid => "valid",
      | Verdict::Missing => "missing",
      | Verdict::JaToEn => "ja-to-en",
      | Verdict::EnToJa => "en-to-ja",
    }
  }
}
