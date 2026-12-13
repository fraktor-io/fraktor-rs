/// One of `cases.total`, `cases.ported` and `cases.passing`.
///
/// Python checks these with `type(v) is int`, so `True` is `NotInteger` and a
/// missing field and `null` are both `Missing`.
#[derive(Clone, Copy, Debug)]
pub enum Count {
  Missing,
  NotInteger,
  Value(i64),
}

impl Count {
  /// `value is not None and not _is_int(value)` in `_check_counts`.
  pub fn is_non_null_non_integer(self) -> bool {
    match self {
      | Count::NotInteger => true,
      | _ => false,
    }
  }

  pub fn is_negative(self) -> bool {
    match self {
      | Count::Value(v) => v < 0,
      | _ => false,
    }
  }

  /// `rollup.is_zero`: the integer 0, not `False` and not a missing field.
  pub fn is_zero(self) -> bool {
    match self {
      | Count::Value(v) => v == 0,
      | _ => false,
    }
  }
}
