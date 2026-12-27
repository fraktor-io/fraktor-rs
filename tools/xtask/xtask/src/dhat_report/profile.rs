// SPDX-License-Identifier: Apache-2.0
//! A heap profile in version 2 of dhat's JSON format.

use serde::Deserialize;

/// The only version of the format that this program knows.
const VERSION: u64 = 2;

/// The mode in which dhat records allocations. Its ad hoc mode has other units and no peaks.
const MODE: &str = "rust-heap";

#[derive(Deserialize)]
struct RawProfile {
  #[serde(rename = "dhatFileVersion")]
  version: u64,
  mode:    String,
  pps:     Vec<RawPoint>,
  ftbl:    Vec<String>,
}

/// A program point. Its frames are indices into the frame table, the innermost first.
#[derive(Deserialize)]
struct RawPoint {
  tb:  u64,
  tbk: u64,
  mb:  u64,
  mbk: u64,
  gb:  u64,
  gbk: u64,
  eb:  u64,
  ebk: u64,
  fs:  Vec<usize>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Heap {
  pub bytes:  u64,
  pub blocks: u64,
}

/// What one call stack allocated.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Site {
  pub total:    Heap,
  /// The largest live heap of this call stack alone.
  pub own_peak: Heap,
  /// Live when the heap of the whole process was largest.
  pub at_peak:  Heap,
  pub at_end:   Heap,
  /// The frames, the innermost first.
  pub frames:   Vec<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Profile {
  pub name:  String,
  pub sites: Vec<Site>,
}

impl RawPoint {
  fn site(self, table: &[String]) -> Result<Site, String> {
    let frame = |index: usize| table.get(index).cloned().ok_or_else(|| format!("frame {index} is not in ftbl"));
    let heap = |bytes, blocks| Heap { bytes, blocks };
    Ok(Site {
      total:    heap(self.tb, self.tbk),
      own_peak: heap(self.mb, self.mbk),
      at_peak:  heap(self.gb, self.gbk),
      at_end:   heap(self.eb, self.ebk),
      frames:   self.fs.into_iter().map(frame).collect::<Result<_, _>>()?,
    })
  }
}

impl Profile {
  pub fn parse(name: &str, text: &str) -> Result<Self, String> {
    let raw: RawProfile = serde_json::from_str(text).map_err(|error| format!("not a dhat heap profile: {error}"))?;
    if raw.version != VERSION || raw.mode != MODE {
      let (version, mode) = (raw.version, raw.mode);
      return Err(format!("version {version} in mode {mode:?}; expected version {VERSION} in mode {MODE:?}"));
    }
    let sites = raw.pps.into_iter().map(|point| point.site(&raw.ftbl)).collect::<Result<_, _>>()?;
    Ok(Self { name: name.into(), sites })
  }

  pub fn sum(&self, heap: fn(&Site) -> Heap) -> Heap {
    self
      .sites
      .iter()
      .map(heap)
      .fold(Heap::default(), |sum, heap| Heap { bytes: sum.bytes + heap.bytes, blocks: sum.blocks + heap.blocks })
  }
}
