use std::sync::Mutex;

pub type Permuted<A = Permuted, B = Permuted, C = Permuted, D = Permuted, E = Permuted, F = Permuted, G = Permuted, H = Permuted, I = Permuted, J = Permuted> = (A, B, C, D, E, F, G, H, I, J);

pub type Wide<
  W0 = Wide<u32>,
  W1 = Wide<u32, u32>,
  W2 = Wide<u32, u32, u32>,
  W3 = Wide<u32, u32, u32, u32>,
  W4 = Wide<u32, u32, u32, u32, u32>,
  W5 = Wide<u32, u32, u32, u32, u32, u32>,
  W6 = Wide<u32, u32, u32, u32, u32, u32, u32>,
  W7 = Wide<u32, u32, u32, u32, u32, u32, u32, u32>,
  W8 = Wide<u32, u32, u32, u32, u32, u32, u32, u32, u32>,
  W9 = Wide<u32, u32, u32, u32, u32, u32, u32, u32, u32, u32>,
  W10 = Wide<u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32>,
  W11 = Wide<u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32>,
  W12 = Wide<u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32>,
  W13 = Wide<u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32>,
  W14 = Wide<u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32>,
  W15 = Wide<u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32>,
  W16 = Wide<u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32>,
  W17 = Wide<u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32>,
  W18 = Wide<u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32>,
  W19 = Wide<u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32>,
  W20 = Wide<u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32>,
  W21 = Wide<u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32>,
  W22 = Wide<u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32>,
  W23 = Wide<u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32, u32>,
  W24 = u32,
> = (W0, W1, W2, W3, W4, W5, W6, W7, W8, W9, W10, W11, W12, W13, W14, W15, W16, W17, W18, W19, W20, W21, W22, W23, W24);

pub struct Expanded {
  permuted: Mutex<Permuted>,
  wide: Mutex<Wide>,
}

impl Expanded {
  pub fn set_permuted(&self, value: Permuted) {
    *self.permuted.lock().unwrap() = value;
  }

  pub fn set_wide(&self, value: Wide) {
    *self.wide.lock().unwrap() = value;
  }
}
