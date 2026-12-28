// SPDX-License-Identifier: Apache-2.0

//! HOCON 1.0 field, array-element, and key-value separator classification per `HOCON.md`.

use crate::text::CharClass;

/// Classification of a HOCON separator between container items or between a key and value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FieldSeparator {
  /// Explicit comma (`,`) separating adjacent object fields or array elements.
  Comma,
  /// Implied comma from an ASCII line feed (`0x0A`) separating adjacent items.
  Newline,
  /// Explicit key-value separator (`:` or `=`).
  KeyValue,
  /// Implied key-value separator before an opening brace (`{`), as in `foo { ... }`.
  ImpliedBrace,
  /// Neither an item separator nor a key-value separator.
  None,
}

impl FieldSeparator {
  /// Classifies a Unicode code point as an object-field / array-element separator.
  ///
  /// Only `,` (`0x2C`) and ASCII line feed `\n` (`0x0A`) separate items; non-newline whitespace
  /// and all other code points return [`FieldSeparator::None`].
  pub fn classify_item_separator(code_point: u32) -> Self {
    if code_point == 0x2C {
      Self::Comma
    } else if CharClass::classify(code_point).is_newline() {
      Self::Newline
    } else {
      Self::None
    }
  }

  /// Returns `true` when either an explicit comma or at least one newline appeared between items.
  pub fn separates_fields(saw_comma: bool, saw_newline: bool) -> bool {
    saw_comma || saw_newline
  }

  /// Classifies a leading ASCII byte after an object key as a key-value separator.
  ///
  /// `:` and `=` are explicit key-value separators, `{` is an implied key-value separator, and
  /// all other bytes return [`FieldSeparator::None`].
  pub fn classify_key_value_separator(byte: u8) -> Self {
    match byte {
      | b':' | b'=' => Self::KeyValue,
      | b'{' => Self::ImpliedBrace,
      | _ => Self::None,
    }
  }

  /// Returns `true` when this separator splits adjacent object fields or array elements.
  pub fn is_item_separator(self) -> bool {
    matches!(self, Self::Comma | Self::Newline)
  }

  /// Returns `true` when this separator validly joins an object key and its value.
  pub fn is_key_value_separator(self) -> bool {
    matches!(self, Self::KeyValue | Self::ImpliedBrace)
  }
}
