// 試験のファイルは対象外。
use spin::Mutex;

pub fn run(lock: &Mutex<u32>, f: impl Fn(u32)) {
  let guard = lock.lock();
  f(*guard);
}
