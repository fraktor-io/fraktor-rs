// #1424 エッジケース回帰フィクスチャ（モジュール修飾ヘルパ・async ヘルパ・型別名参照・
// 早期 ?・match スクルーティニー・.ok()/.err()・局所変数代入・let _ 場所読み・同名 push 本体）。
use spin::Mutex;

struct Rejected;

struct LockCell<T>(Mutex<T>);

impl<T> LockCell<T> {
  pub fn with<R>(&self, _section: impl FnOnce(&mut T) -> R) -> R {
    todo!()
  }
}

type Id<T> = T;
type SystemTerminationCallback = Box<dyn FnOnce() + Send + 'static>;

mod keep_mod {
  pub fn helper<F>(cb: F) -> F {
    cb
  }
}

mod drop_mod {
  pub fn helper<F>(cb: F) {
    drop(cb);
  }
}

async fn save_async<F: FnOnce()>(cb: F) {
  drop(cb);
}

struct DroppingPush;

impl DroppingPush {
  fn push(&mut self, cb: SystemTerminationCallback) {
    drop(cb);
  }
}

struct ReturningCallbacks {
  pending: Option<Vec<SystemTerminationCallback>>,
}

impl ReturningCallbacks {
  fn register(&mut self, callback: SystemTerminationCallback) -> Result<(), (Rejected, SystemTerminationCallback)> {
    match &mut self.pending {
      | Some(v) => {
        v.push(callback);
        Ok(())
      },
      | None => Err((Rejected, callback)),
    }
  }
}

struct State {
  returning: ReturningCallbacks,
  dropping_push: DroppingPush,
}

struct Holder {
  inner: LockCell<State>,
}

impl Holder {
  // 修飾名 keep_mod::helper は返すので安全（drop_mod::helper と混ざらない）
  pub fn qualified_keep<F: FnOnce()>(&self, callback: F) -> F {
    self.inner.with(|_| keep_mod::helper(callback))
  }

  // 修飾名 drop_mod::helper は落とすので違反
  pub fn qualified_drop<F: FnOnce()>(&self, callback: F) {
    self.inner.with(|_| drop_mod::helper(callback));
  }

  // async fn が返す Future を外へ返すので安全
  pub fn async_helper_returned<F: FnOnce()>(&self, callback: F) -> impl core::future::Future<Output = ()> {
    self.inner.with(|_| save_async(callback))
  }

  // Id<&dyn Fn()> は参照なので安全
  pub fn aliased_ref_safe(&self, callback: Id<&'static dyn Fn()>) {
    self.inner.with(|_| drop(callback));
  }

  // Id<Box<dyn FnOnce() + Send>> は所有なので違反
  pub fn aliased_owned_drops(&self, callback: Id<Box<dyn FnOnce() + Send>>) {
    self.inner.with(|_| drop(callback));
  }

  // callback() の戻り値はクロージャ自身ではないので安全
  pub fn call_result_not_closure(&self, callback: impl Fn() -> String) {
    let text = callback();
    self.inner.with(|_| drop(text));
  }

  // let _ = () が直前の boxed の由来を消さないこと：違反
  pub fn let_wild_preserves_origin<F: FnOnce() + Send + 'static>(&self, callback: F) {
    let boxed: SystemTerminationCallback = Box::new(callback);
    let _ = ();
    self.inner.with(|_| drop(boxed));
  }

  // 外側で別型の値にシャドウされたら対象外：安全
  pub fn outer_shadowed_safe<F: FnOnce()>(&self, callback: F) {
    drop(callback);
    let callback = String::new();
    self.inner.with(|_| drop(callback));
  }

  // ? で早期終了すると boxed が区間内で落ちる：違反
  pub fn try_early_exit_drops<F: FnOnce() + Send + 'static>(
    &self,
    callback: F,
    check: Result<(), Rejected>,
  ) -> Result<SystemTerminationCallback, Rejected> {
    self.inner.with(|_| {
      let boxed: SystemTerminationCallback = Box::new(callback);
      check?;
      Ok(boxed)
    })
  }

  // match スクルーティニーから腕の束縛へ引き継いで返す：安全
  pub fn match_scrutinee_returns<F: FnOnce()>(&self, callback: F) -> Option<F> {
    self.inner.with(|_| match Some(callback) {
      | Some(cb) => Some(cb),
      | None => None,
    })
  }

  // match スクルーティニーを Some(_) で捨てる：違反
  pub fn match_scrutinee_drops<F: FnOnce()>(&self, callback: F) -> Option<F> {
    self.inner.with(|_| match Some(callback) {
      | Some(_) => None,
      | None => None,
    })
  }

  // Err 側に callback を返すヘルパに .ok() を呼ぶと Err 側が落ちる：違反
  pub fn err_returned_then_ok_drops<F: FnOnce() + Send + 'static>(&self, callback: F) -> Option<()> {
    self.inner.with(|s| s.returning.register(Box::new(callback)).ok())
  }

  // 区間内のローカル変数への代入は格納ではない：違反
  pub fn assign_to_section_local_drops<F: FnOnce()>(&self, callback: F) {
    self.inner.with(|_| {
      let _slot;
      _slot = callback;
    });
  }

  // 同ファイルの DroppingPush::push は本体を優先して違反にする
  pub fn same_file_dropping_push<F: FnOnce() + Send + 'static>(&self, callback: F) {
    self.inner.with(|s| s.dropping_push.push(Box::new(callback)));
  }

  // let _ = callback; は移動しないので安全
  pub fn wildcard_place_read_safe<F: FnOnce()>(&self, callback: F) {
    self.inner.with(|_| {
      let _ = callback;
    });
    callback();
  }
}
