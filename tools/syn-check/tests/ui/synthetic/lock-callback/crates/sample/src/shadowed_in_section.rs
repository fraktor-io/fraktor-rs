// A binding that hides a parameter of the function in a `with` section is another value.
pub struct Counter {
  count: LockCell<u32>,
  counts: LockCell<Vec<u32>>,
}

impl Counter {
  pub fn is_zero<T: Eq>(&self, value: T) -> bool {
    self.count.with(|value| *value == 0)
  }

  pub fn copied<T: Clone>(&self, value: T) -> u32 {
    self.count.with(|value| value.clone())
  }

  pub fn holds_zero<T: Eq>(&self, value: T) -> bool {
    self.counts.with(|counts| counts.iter().any(|value| value.eq(&0)))
  }

  pub fn taken<K: core::hash::Hash>(&self, key: K, table: &LockCell<Table>) {
    table.with(|table| {
      let key = table.first_number();
      table.remove(&key);
    });
  }

  pub fn is_the_parameter<T: Eq>(&self, value: T, cell: &LockCell<T>) -> bool {
    cell.with(|held| *held == value) // reported
  }

  pub fn is_hidden_later<T: Eq>(&self, value: T, cell: &LockCell<T>) -> bool {
    cell.with(|held| {
      let same = *held == value; // reported
      let value = 0;
      same && value == 0
    })
  }
}
