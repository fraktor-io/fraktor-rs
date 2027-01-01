//! Names `pekkoSource` in prose.

/// The entry "pekkoSource" of the MDC.
#[doc = "pekkoSource"]
const TAGS: &str = "pekkoTags";

fn log(mdc: &Map) {
  println!("pekkoSource={}", mdc.get(MdcKeys::SOURCE));
  mdc.get("PekkoSource");
  mdc.get(" pekkoSource");
  mdc.bytes(b"pekkoSource");
}

#[cfg(test)]
mod tests {
  const SOURCE: &str = "pekkoSource";
}
