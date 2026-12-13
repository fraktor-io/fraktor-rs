use std::sync::{Arc, Mutex};

pub trait EventSink {}

pub type T = Arc<dyn EventSink>;
pub type Slot<T> = Option<T>;

pub struct Shadowed {
  value: Mutex<Slot<u32>>,
}

impl Shadowed {
  pub fn set(&self) {
    *self.value.lock().unwrap() = Some(1);
  }
}

pub struct Param<T> {
  param: Mutex<Option<T>>,
}

impl<T> Param<T> {
  pub fn set(&self, value: T) {
    *self.param.lock().unwrap() = Some(value);
  }
}

pub type Ignore<U> = u32;

pub struct Ignored {
  ignored: Mutex<Ignore<Box<dyn EventSink>>>,
}

impl Ignored {
  pub fn set(&self) {
    *self.ignored.lock().unwrap() = 1;
  }
}

pub struct Direct {
  direct: Mutex<Option<T>>,
}

impl Direct {
  pub fn set(&self, sink: T) {
    *self.direct.lock().unwrap() = Some(sink);
  }
}

pub type Wrapped<U> = Option<U>;

pub struct Through {
  through: Mutex<Wrapped<Box<dyn EventSink>>>,
}

impl Through {
  pub fn set(&self, sink: Box<dyn EventSink>) {
    *self.through.lock().unwrap() = Some(sink);
  }
}

pub type A0 = u32;
pub type A1 = (A0, A0);
pub type A2 = (A1, A1);
pub type A3 = (A2, A2);
pub type A4 = (A3, A3);
pub type A5 = (A4, A4);
pub type A6 = (A5, A5);
pub type A7 = (A6, A6);
pub type A8 = (A7, A7);
pub type A9 = (A8, A8);
pub type A10 = (A9, A9);
pub type A11 = (A10, A10);
pub type A12 = (A11, A11);
pub type A13 = (A12, A12);
pub type A14 = (A13, A13);
pub type A15 = (A14, A14);
pub type A16 = (A15, A15);
pub type A17 = (A16, A16);
pub type A18 = (A17, A17);
pub type A19 = (A18, A18);
pub type A20 = (A19, A19);
pub type A21 = (A20, A20);
pub type A22 = (A21, A21);
pub type A23 = (A22, A22);
pub type A24 = (A23, A23);

pub struct Deep {
  deep: Mutex<A24>,
}

impl Deep {
  pub fn set(&self, value: A24) {
    *self.deep.lock().unwrap() = value;
  }
}

pub type Defaulted<T = Box<dyn EventSink>> = Option<T>;

pub struct DefaultArgument {
  defaulted: Mutex<Defaulted>,
  overridden: Mutex<Defaulted<u32>>,
}

impl DefaultArgument {
  pub fn reset(&self) {
    *self.defaulted.lock().unwrap() = None;
  }

  pub fn reset_overridden(&self) {
    *self.overridden.lock().unwrap() = None;
  }
}

pub const N: usize = 2;
pub type Array<const L: usize, T> = [T; L];

pub struct ConstArgument {
  bare: Mutex<Array<N, Box<dyn EventSink>>>,
  braced: Mutex<Array<{ N }, Box<dyn EventSink>>>,
}

impl ConstArgument {
  pub fn set_bare(&self, value: Array<N, Box<dyn EventSink>>) {
    *self.bare.lock().unwrap() = value;
  }

  pub fn set_braced(&self, value: Array<{ N }, Box<dyn EventSink>>) {
    *self.braced.lock().unwrap() = value;
  }
}

pub type Recursive<T = Recursive> = T;

pub struct Looping {
  looping: Mutex<Recursive>,
}

impl Looping {
  pub fn reset(&self, value: Recursive) {
    *self.looping.lock().unwrap() = value;
  }
}

pub type Grow<
  P0 = u8,
  P1 = (P0),
  P2 = (P0, P1),
  P3 = (P0, P1, P2),
  P4 = (P0, P1, P2, P3),
  P5 = (P0, P1, P2, P3, P4),
  P6 = (P0, P1, P2, P3, P4, P5),
  P7 = (P0, P1, P2, P3, P4, P5, P6),
  P8 = (P0, P1, P2, P3, P4, P5, P6, P7),
  P9 = (P0, P1, P2, P3, P4, P5, P6, P7, P8),
  P10 = (P0, P1, P2, P3, P4, P5, P6, P7, P8, P9),
  P11 = (P0, P1, P2, P3, P4, P5, P6, P7, P8, P9, P10),
  P12 = (P0, P1, P2, P3, P4, P5, P6, P7, P8, P9, P10, P11),
  P13 = (P0, P1, P2, P3, P4, P5, P6, P7, P8, P9, P10, P11, P12),
  P14 = (P0, P1, P2, P3, P4, P5, P6, P7, P8, P9, P10, P11, P12, P13),
  P15 = (P0, P1, P2, P3, P4, P5, P6, P7, P8, P9, P10, P11, P12, P13, P14),
  P16 = (P0, P1, P2, P3, P4, P5, P6, P7, P8, P9, P10, P11, P12, P13, P14, P15),
  P17 = (P0, P1, P2, P3, P4, P5, P6, P7, P8, P9, P10, P11, P12, P13, P14, P15, P16),
  P18 = (P0, P1, P2, P3, P4, P5, P6, P7, P8, P9, P10, P11, P12, P13, P14, P15, P16, P17),
  P19 = (P0, P1, P2, P3, P4, P5, P6, P7, P8, P9, P10, P11, P12, P13, P14, P15, P16, P17, P18),
  P20 = (P0, P1, P2, P3, P4, P5, P6, P7, P8, P9, P10, P11, P12, P13, P14, P15, P16, P17, P18, P19),
  P21 = (P0, P1, P2, P3, P4, P5, P6, P7, P8, P9, P10, P11, P12, P13, P14, P15, P16, P17, P18, P19, P20),
  P22 = (P0, P1, P2, P3, P4, P5, P6, P7, P8, P9, P10, P11, P12, P13, P14, P15, P16, P17, P18, P19, P20, P21),
  P23 = (P0, P1, P2, P3, P4, P5, P6, P7, P8, P9, P10, P11, P12, P13, P14, P15, P16, P17, P18, P19, P20, P21, P22),
  P24 = (P0, P1, P2, P3, P4, P5, P6, P7, P8, P9, P10, P11, P12, P13, P14, P15, P16, P17, P18, P19, P20, P21, P22, P23),
> = P24;

pub struct Grown {
  grown: Mutex<Grow>,
}

impl Grown {
  pub fn reset(&self, value: Grow) {
    *self.grown.lock().unwrap() = value;
  }
}
