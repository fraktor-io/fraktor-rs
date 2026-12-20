// SPDX-License-Identifier: Apache-2.0

#[cfg(test)]
#[path = "sequence_codec_test.rs"]
mod tests;

/// Encodes and decodes one sequence element as a single line of text for persistence.
pub trait SequenceCodec: Sized {
  /// Formats this item as a single line containing no newline or carriage-return characters.
  #[must_use]
  fn encode_line(&self) -> String;

  /// Parses one previously encoded line back into an item.
  ///
  /// # Errors
  ///
  /// Returns an explanatory error message when `line` cannot be decoded.
  fn decode_line(line: &str) -> Result<Self, String>;
}

impl SequenceCodec for bool {
  fn encode_line(&self) -> String {
    self.to_string()
  }

  fn decode_line(line: &str) -> Result<Self, String> {
    line.parse::<Self>().map_err(|err| format!("invalid bool `{line}`: {err}"))
  }
}

impl SequenceCodec for u8 {
  fn encode_line(&self) -> String {
    self.to_string()
  }

  fn decode_line(line: &str) -> Result<Self, String> {
    line.parse::<Self>().map_err(|err| format!("invalid u8 `{line}`: {err}"))
  }
}

impl SequenceCodec for u16 {
  fn encode_line(&self) -> String {
    self.to_string()
  }

  fn decode_line(line: &str) -> Result<Self, String> {
    line.parse::<Self>().map_err(|err| format!("invalid u16 `{line}`: {err}"))
  }
}

impl SequenceCodec for u32 {
  fn encode_line(&self) -> String {
    self.to_string()
  }

  fn decode_line(line: &str) -> Result<Self, String> {
    line.parse::<Self>().map_err(|err| format!("invalid u32 `{line}`: {err}"))
  }
}

impl SequenceCodec for u64 {
  fn encode_line(&self) -> String {
    self.to_string()
  }

  fn decode_line(line: &str) -> Result<Self, String> {
    line.parse::<Self>().map_err(|err| format!("invalid u64 `{line}`: {err}"))
  }
}

impl SequenceCodec for usize {
  fn encode_line(&self) -> String {
    self.to_string()
  }

  fn decode_line(line: &str) -> Result<Self, String> {
    line.parse::<Self>().map_err(|err| format!("invalid usize `{line}`: {err}"))
  }
}

impl SequenceCodec for i32 {
  fn encode_line(&self) -> String {
    self.to_string()
  }

  fn decode_line(line: &str) -> Result<Self, String> {
    line.parse::<Self>().map_err(|err| format!("invalid i32 `{line}`: {err}"))
  }
}

impl SequenceCodec for i64 {
  fn encode_line(&self) -> String {
    self.to_string()
  }

  fn decode_line(line: &str) -> Result<Self, String> {
    line.parse::<Self>().map_err(|err| format!("invalid i64 `{line}`: {err}"))
  }
}

impl SequenceCodec for Vec<u8> {
  fn encode_line(&self) -> String {
    let mut out = String::with_capacity(4 + self.len() * 2);
    out.push_str("hex:");
    for byte in self {
      out.push_str(&format!("{byte:02x}"));
    }
    out
  }

  fn decode_line(line: &str) -> Result<Self, String> {
    let Some(hex) = line.strip_prefix("hex:") else {
      return Err(format!("expected `hex:` prefix, got `{line}`"));
    };
    let (pairs, remainder) = hex.as_bytes().as_chunks::<2>();
    if !remainder.is_empty() {
      return Err(format!("odd hex digit count in `{line}`"));
    }
    let mut out = Vec::with_capacity(pairs.len());
    for pair in pairs {
      let pair_str = str::from_utf8(pair).map_err(|err| format!("invalid utf-8 in hex `{line}`: {err}"))?;
      let byte = u8::from_str_radix(pair_str, 16).map_err(|err| format!("invalid hex byte `{pair_str}`: {err}"))?;
      out.push(byte);
    }
    Ok(out)
  }
}

impl SequenceCodec for String {
  fn encode_line(&self) -> String {
    let hex_bytes = self.as_bytes().to_vec().encode_line();
    format!("utf8:{}", &hex_bytes[4..])
  }

  fn decode_line(line: &str) -> Result<Self, String> {
    let Some(hex) = line.strip_prefix("utf8:") else {
      return Err(format!("expected `utf8:` prefix, got `{line}`"));
    };
    let bytes = Vec::<u8>::decode_line(&format!("hex:{hex}"))?;
    Self::from_utf8(bytes).map_err(|err| format!("invalid utf-8 string `{line}`: {err}"))
  }
}
