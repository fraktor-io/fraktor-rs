// SPDX-License-Identifier: Apache-2.0

//! HOCON 1.0 character classification per `HOCON.md` (v1.4.9).

/// Classification of a Unicode code point under HOCON 1.0 lexical rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CharClass {
  /// Non-newline whitespace listed in `HOCON.md` "Whitespace": Unicode `Zs`, `Zl`, `Zp`,
  /// the byte-order mark (`0xFEFF`), `0x09`, `0x0B..=0x0D`, and `0x1C..=0x1F`.
  Whitespace,
  /// Line feed (`0x0A`), the sole HOCON newline separator.
  Newline,
  /// Character forbidden in unquoted text (`$ " { } [ ] : = , + # \` ^ ? ! @ * & \`).
  ForbiddenInUnquoted,
  /// Any other Unicode code point.
  Ordinary,
}

impl CharClass {
  /// Classifies a Unicode scalar code point into its HOCON character class.
  ///
  /// The classification is total and assigns each code point to exactly one variant.
  pub fn classify(code_point: u32) -> Self {
    match code_point {
      | 0x0A => Self::Newline,
      | 0x09 | 0x0B | 0x0C | 0x0D | 0x1C | 0x1D | 0x1E | 0x1F | 0x20 | 0xA0 | 0x1680 | 0x2000 | 0x2001 | 0x2002
      | 0x2003 | 0x2004 | 0x2005 | 0x2006 | 0x2007 | 0x2008 | 0x2009 | 0x200A | 0x2028 | 0x2029 | 0x202F | 0x205F
      | 0x3000 | 0xFEFF => Self::Whitespace,
      | 0x21 | 0x22 | 0x23 | 0x24 | 0x26 | 0x2A | 0x2B | 0x2C | 0x3A | 0x3D | 0x3F | 0x40 | 0x5B | 0x5C | 0x5D
      | 0x5E | 0x60 | 0x7B | 0x7D => Self::ForbiddenInUnquoted,
      | _ => Self::Ordinary,
    }
  }

  /// Returns `true` when the class is HOCON whitespace (including newline `0x0A`).
  pub fn is_hocon_whitespace(self) -> bool {
    matches!(self, Self::Whitespace | Self::Newline)
  }

  /// Returns `true` when the class is the HOCON newline separator (`0x0A`).
  pub fn is_newline(self) -> bool {
    matches!(self, Self::Newline)
  }

  /// Returns `true` when the class is forbidden inside unquoted text.
  pub fn is_forbidden_in_unquoted(self) -> bool {
    matches!(self, Self::ForbiddenInUnquoted)
  }

  /// Returns `true` when a code point of this class may appear inside an unquoted string.
  ///
  /// Only `Ordinary` code points may appear in an unquoted string; `ForbiddenInUnquoted`,
  /// `Whitespace`, and `Newline` are excluded per `HOCON.md`.
  pub fn can_appear_in_unquoted(self) -> bool {
    matches!(self, Self::Ordinary)
  }
}
