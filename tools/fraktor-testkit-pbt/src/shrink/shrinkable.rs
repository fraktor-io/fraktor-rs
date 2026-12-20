// SPDX-License-Identifier: Apache-2.0

#[cfg(test)]
#[path = "shrinkable_test.rs"]
mod tests;

/// Produces strictly simpler candidate values for shrinking a failing test input.
///
/// Candidates should be ordered from most aggressive shrink (closest to a minimal value)
/// to least aggressive, and must form a strictly well-founded relation so shrinking
/// always terminates.
pub trait Shrinkable: Clone {
  /// Returns strictly simpler candidate values derived from `self`.
  #[must_use]
  fn shrink_candidates(&self) -> Vec<Self>;
}

fn shrink_unsigned_u64(value: u64) -> Vec<u64> {
  if value == 0 {
    return Vec::new();
  }
  let mut candidates = vec![0];
  let half = value / 2;
  if half > 0 {
    candidates.push(half);
  }
  let mut step = half;
  while step > 0 {
    let candidate = value - step;
    if candidate > 0 && !candidates.contains(&candidate) {
      candidates.push(candidate);
    }
    step /= 2;
  }
  candidates
}

fn shrink_signed_i64(value: i64) -> Vec<i64> {
  if value == 0 {
    return Vec::new();
  }
  let mut candidates = vec![0];
  if value < 0 {
    let positive = value.saturating_neg();
    if positive != value && !candidates.contains(&positive) {
      candidates.push(positive);
    }
  }
  let mut step = value / 2;
  while step != 0 {
    let candidate = value - step;
    if candidate != 0 && candidate != value && !candidates.contains(&candidate) {
      candidates.push(candidate);
    }
    step /= 2;
  }
  let toward_zero = if value > 0 { value - 1 } else { value + 1 };
  if toward_zero != 0 && !candidates.contains(&toward_zero) {
    candidates.push(toward_zero);
  }
  candidates
}

impl Shrinkable for bool {
  fn shrink_candidates(&self) -> Vec<Self> {
    if *self {
      vec![false]
    } else {
      Vec::new()
    }
  }
}

impl Shrinkable for u8 {
  fn shrink_candidates(&self) -> Vec<Self> {
    shrink_unsigned_u64(u64::from(*self)).into_iter().map(|v| v as u8).collect()
  }
}

impl Shrinkable for u16 {
  fn shrink_candidates(&self) -> Vec<Self> {
    shrink_unsigned_u64(u64::from(*self)).into_iter().map(|v| v as u16).collect()
  }
}

impl Shrinkable for u32 {
  fn shrink_candidates(&self) -> Vec<Self> {
    shrink_unsigned_u64(u64::from(*self)).into_iter().map(|v| v as u32).collect()
  }
}

impl Shrinkable for u64 {
  fn shrink_candidates(&self) -> Vec<Self> {
    shrink_unsigned_u64(*self)
  }
}

impl Shrinkable for usize {
  fn shrink_candidates(&self) -> Vec<Self> {
    let Ok(as_u64) = u64::try_from(*self) else {
      return Vec::new();
    };
    shrink_unsigned_u64(as_u64).into_iter().filter_map(|v| usize::try_from(v).ok()).collect()
  }
}

impl Shrinkable for i32 {
  fn shrink_candidates(&self) -> Vec<Self> {
    shrink_signed_i64(i64::from(*self)).into_iter().filter_map(|v| i32::try_from(v).ok()).collect()
  }
}

impl Shrinkable for i64 {
  fn shrink_candidates(&self) -> Vec<Self> {
    shrink_signed_i64(*self)
  }
}

impl Shrinkable for String {
  fn shrink_candidates(&self) -> Vec<Self> {
    let chars: Vec<char> = self.chars().collect();
    if chars.is_empty() {
      return Vec::new();
    }
    let mut candidates = vec![String::new()];
    if chars.len() > 1 {
      let mid = chars.len() / 2;
      let left: String = chars[..mid].iter().collect();
      let right: String = chars[mid..].iter().collect();
      if !left.is_empty() && !candidates.contains(&left) {
        candidates.push(left);
      }
      if !right.is_empty() && !candidates.contains(&right) {
        candidates.push(right);
      }
    }
    for skip in 0..chars.len() {
      let shortened: String =
        chars.iter().enumerate().filter_map(|(idx, ch)| if idx == skip { None } else { Some(*ch) }).collect();
      if !candidates.contains(&shortened) {
        candidates.push(shortened);
      }
    }
    candidates
  }
}

impl<T: Shrinkable> Shrinkable for Option<T> {
  fn shrink_candidates(&self) -> Vec<Self> {
    let Some(inner) = self else {
      return Vec::new();
    };
    let mut candidates = vec![None];
    for simpler in inner.shrink_candidates() {
      candidates.push(Some(simpler));
    }
    candidates
  }
}

impl<T: Shrinkable> Shrinkable for Vec<T> {
  fn shrink_candidates(&self) -> Vec<Self> {
    if self.is_empty() {
      return Vec::new();
    }
    let mut candidates = vec![Vec::new()];
    if self.len() > 1 {
      let mid = self.len() / 2;
      candidates.push(self[..mid].to_vec());
      candidates.push(self[mid..].to_vec());
    }
    for skip in 0..self.len() {
      let mut shortened = Vec::with_capacity(self.len() - 1);
      shortened.extend_from_slice(&self[..skip]);
      shortened.extend_from_slice(&self[skip + 1..]);
      candidates.push(shortened);
    }
    for index in 0..self.len() {
      for simpler in self[index].shrink_candidates() {
        let mut modified = self.clone();
        modified[index] = simpler;
        candidates.push(modified);
      }
    }
    candidates
  }
}
