// #1424: #1414 のシフトレフト。利用者の閉包（F: Fn..、impl Fn..、Box<dyn Fn..>）を
// 値で LockCell::with の閉包へ持ち込み、どれかの道で持たせも返しもしない形を報告する。
use alloc::sync::Arc;

use spin::Mutex;

pub struct Rejected;

pub struct LockCell<T>(Mutex<T>);

impl<T> LockCell<T> {
  pub fn with<R>(&self, _section: impl FnOnce(&mut T) -> R) -> R {
    todo!()
  }
}

type SystemTerminationCallback = Box<dyn FnOnce() + Send + 'static>;

pub struct CallbacksBefore {
  pending: Option<Vec<SystemTerminationCallback>>,
}

impl CallbacksBefore {
  fn register_drop(&mut self, callback: SystemTerminationCallback) -> Result<(), Rejected> {
    match &mut self.pending {
      | Some(callbacks) => {
        callbacks.push(callback);
        Ok(())
      },
      | None => Err(Rejected),
    }
  }
}

pub struct CallbacksAfter {
  pending: Option<Vec<SystemTerminationCallback>>,
}

impl CallbacksAfter {
  fn register_return(
    &mut self,
    callback: SystemTerminationCallback,
  ) -> Result<(), (Rejected, SystemTerminationCallback)> {
    match &mut self.pending {
      | Some(callbacks) => {
        callbacks.push(callback);
        Ok(())
      },
      | None => Err((Rejected, callback)),
    }
  }
}

pub struct Inner {
  before: CallbacksBefore,
  after: CallbacksAfter,
  closed: bool,
  pending: Option<Vec<SystemTerminationCallback>>,
  list: Vec<SystemTerminationCallback>,
  wrapped: Vec<Arc<Mutex<Option<SystemTerminationCallback>>>>,
}

pub struct SharedTables {
  inner: LockCell<Inner>,
}

impl SharedTables {
  // #1414 修正前と同型（executor_value.rs:2107-2112 + :562-570）：違反
  pub fn register_system_termination_before<F>(&self, callback: F) -> Result<(), Rejected>
  where
    F: FnOnce() + Send + 'static,
  {
    self.inner.with(|s| s.before.register_drop(Box::new(callback)))
  }

  // #1414 修正後と同型（拒否の腕で callback を返す）：安全
  pub fn register_system_termination_after<F>(
    &self,
    callback: F,
  ) -> Result<(), (Rejected, SystemTerminationCallback)>
  where
    F: FnOnce() + Send + 'static,
  {
    self.inner.with(|s| s.after.register_return(Box::new(callback)))
  }

  // ヘルパは callback を返すが、with の中で .is_ok() が捨てて落とす：違反
  pub fn register_discarded_in_with<F>(&self, callback: F) -> bool
  where
    F: FnOnce() + Send + 'static,
  {
    self.inner.with(|s| s.after.register_return(Box::new(callback)).is_ok())
  }

  // ヘルパが返した callback を .err() で with の外へ返す：安全
  pub fn register_returned_via_err<F>(&self, callback: F) -> bool
  where
    F: FnOnce() + Send + 'static,
  {
    let boxed: SystemTerminationCallback = Box::new(callback);
    let refused = self.inner.with(|s| s.after.register_return(boxed).err());
    let accepted = refused.is_none();
    drop(refused);
    accepted
  }

  // with の中の match の片腕で落とす：違反
  pub fn inline_match_drops<F>(&self, callback: F) -> Result<(), Rejected>
  where
    F: FnOnce() + Send + 'static,
  {
    self.inner.with(|s| match &mut s.pending {
      | Some(callbacks) => {
        callbacks.push(Box::new(callback));
        Ok(())
      },
      | None => Err(Rejected),
    })
  }

  // with の中の match の拒否腕で返す：安全
  pub fn inline_match_returns<F>(&self, callback: F) -> Result<(), (Rejected, F)>
  where
    F: FnOnce() + Send + 'static,
  {
    self.inner.with(|s| match &mut s.pending {
      | Some(callbacks) => {
        callbacks.push(Box::new(callback));
        Ok(())
      },
      | None => Err((Rejected, callback)),
    })
  }

  // with の中の早い return で落とす：違反
  pub fn inline_early_return_drops(&self, callback: impl FnOnce() + Send + 'static) -> Result<(), Rejected> {
    self.inner.with(|s| {
      if s.closed {
        return Err(Rejected);
      }
      s.list.push(Box::new(callback));
      Ok(())
    })
  }

  // with の中の早い return で返す：安全
  pub fn inline_early_return_keeps(
    &self,
    callback: impl FnOnce() + Send + 'static,
  ) -> Result<(), (Rejected, SystemTerminationCallback)> {
    self.inner.with(|s| {
      let boxed: SystemTerminationCallback = Box::new(callback);
      if s.closed {
        return Err((Rejected, boxed));
      }
      s.list.push(boxed);
      Ok(())
    })
  }

  // Box<dyn FnOnce() + Send> 引数を with の中で落とす：違反
  pub fn boxed_param_drops(&self, callback: Box<dyn FnOnce() + Send + 'static>) -> Result<(), Rejected> {
    self.inner.with(|s| {
      if s.closed {
        return Err(Rejected);
      }
      s.list.push(callback);
      Ok(())
    })
  }

  // すべての道で push して持たせる（register_termination と同型）：安全
  pub fn unconditional_push<F>(&self, callback: F)
  where
    F: FnOnce() + Send + 'static,
  {
    let wrapped = Arc::new(Mutex::new(Some(Box::new(callback) as SystemTerminationCallback)));
    self.inner.with(|s| s.wrapped.push(wrapped));
  }

  // 参照の閉包は with を抜けても落ちない：安全
  pub fn borrowed_closure<F: Fn()>(&self, _callback: &F) -> bool {
    self.inner.with(|s| s.closed)
  }

  // with に持ち込まず外で使うだけ：安全
  pub fn not_captured<F: FnOnce()>(&self, callback: F) {
    let closed = self.inner.with(|s| s.closed);
    if !closed {
      callback();
    }
  }

  // with の引数で同じ名前を隠している：安全
  pub fn shadowed_in_with<F: FnOnce()>(&self, callback: F) {
    let _ = self.inner.with(|callback| callback.closed);
    drop(callback);
  }
}
