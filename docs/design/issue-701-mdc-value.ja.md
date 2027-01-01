# #701：MDC の値の型

[English](./issue-701-mdc-value.md) | 日本語

> 状態：オーナーが案 A（`Mdc` を `BTreeMap<String, MdcValue>` に置き換える）を採用した（2026-12-04）。案 A と案 B の比較の試作は使い捨てのブランチ `proto/issue-701-a`・`proto/issue-701-b` にあり、push していない。

[Issue #701](https://github.com/fraktor-io/fraktor-rs/issues/701)

## 原典

- `type MDC = Map[String, Any]`（`actor/src/main/scala/org/apache/pekko/event/Logging.scala:1176`）。値は任意の型である。
- LoggerSpec の Ticket 3671（`actor-tests/src/test/scala/org/apache/pekko/event/LoggerSpec.scala:241-281`）は、`w.mdc("requestId") == 1` と `w.mdc("currentMsgLength") == 22` で、値を整数として照合する。
- 消費側の `Slf4jLogger.withMdc`（`slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:135-140`）は、`String.valueOf(v)` で文字列にしてから渡す。

## 今の fraktor

`Mdc` は `BTreeMap<String, String>` の別名（`crates/actor/bundle/src/kernel/actor/Logging.rs:21`）で、値は文字列に限られる。次の4つの公開面がこの型を通る。

1. `LogEvent::mdc(&self) -> &Mdc`
2. `Warning::with_cause(cause, log_source, log_class, message, mdc: Mdc)`
3. `LogPublisher::set_mdc(&mut self, mdc: Option<&Mdc>)`
4. `empty_mdc() -> Mdc`

## 案 A：`MdcValue`

`Mdc = BTreeMap<String, MdcValue>` にする。4つの公開面の字面は変わらないが、`Mdc` の中身が変わる。

```rust
pub struct MdcValue {
  value: Arc<dyn Any + Send + Sync>,   // crate::kernel::sync::Arc
  eq: fn(&(dyn Any + Send + Sync), &(dyn Any + Send + Sync)) -> bool,
  fmt: fn(&(dyn Any + Send + Sync), &mut fmt::Formatter<'_>) -> fmt::Result,
}

impl MdcValue {
  pub fn new<T: Any + PartialEq + fmt::Debug + Send + Sync>(value: T) -> Self;
  pub fn opaque<T: Any + Send + Sync>(value: T) -> Self;
  pub fn downcast_ref<T: Any>(&self) -> Option<&T>;
  pub fn is<T: Any>(&self) -> bool;
}
// Clone、PartialEq、Debug
// From<&str>・From<String>（どちらも String として持つ）、From<i32>・From<i64>・From<u32>・From<u64>・From<usize>・From<bool>・From<f64>
```

### (1) no_std のまま、共有と複製の契約を満たす型境界

- 今の契約は次の3つである。
  - イベントは `Clone` である（`Warning`、`Error`、`Info`、`Debug` が `#[derive(Clone)]`）。
  - イベントは `Send + Sync` で、ほかのスレッドの購読者へ届く。
  - `LogPublisher::set_mdc` は渡された map を複製して持つ。後から元の map を変えても、公開済みのイベントには届かない。
- `MdcValue` は値を `Arc<dyn Any + Send + Sync>` で持つ。`Clone` は参照の複製で、値は複製しない。値は不変なので、複製した map を変えても、ほかの map の値は変わらない。キーの追加と削除は map ごとなので、複製の契約は今と同じである。
- 境界は `T: Any + Send + Sync`（`Any` は `'static` を含む）にする。`Arc` は kernel の決まりどおり `crate::kernel::sync::Arc` を使い、`Arc::from(Box::new(v) as Box<dyn Any + Send + Sync>)` で作る。`alloc` だけで足りるので、`no_std` と `thumbv7em` でそのまま使える。
- 比較と `Debug` は、作るときに型ごとの関数ポインタを覚えておく。`dyn Any` からは比較も表示もできないためである。関数ポインタは `Send + Sync` なので、境界は増えない。

### (2) 比較や `Debug` が使えない型の扱い

- 試作で、比較が対称でないことが見つかった。`new(1_i32) == opaque(1_i32)` が真で、逆順が偽になった。比較の方式を左辺の値だけで選んでいたためである。本実装では、比較の方式（値か同一性か）を値ごとに持ち、方式が違えば常に偽にする。方式が同じなら、`new` は同じ型の `PartialEq` で、`opaque` は同じ割り当てかどうかで比べる。対称律と推移律は、`opaque` では常に成り立ち、`new` では中の型の `PartialEq` が満たす範囲で成り立つ。回帰試験は `tests/mdc_value_test.rs` にある。

- `MdcValue::new` は `T: PartialEq + Debug` を求める。型が同じで値が等しいときに等しい。表示は `T` の `Debug` である。
- `MdcValue::opaque` は、比較も `Debug` も持たない型のための入口である。原典の `Any` に入る値のうち、`equals` も `toString` も上書きしないクラスに当たる。比較は参照の同一性（`Arc::ptr_eq`）にする。Java の `Object.equals` の既定が同一性だからである。表示は `core::any::type_name::<T>()` にする。`Object.toString` の既定がクラス名を出すのに合わせる。
- 型が違う値どうしは等しくない。Scala の `==` は `1 == 1L` を真にするが、Rust では `i32` と `i64` を別の型として扱う。この差は設計上の選択として記録し、数値の型をそろえる正規化はしない。
- 消費側が文字列を要るとき（slf4j の `String.valueOf` に当たるもの）のために、`Display` の表示を覚える入口（例：`MdcValue::display`）を足すかどうかは、今のところ消費側が無いので見送る。足すときは別 issue にする。#3996 からは `MdcValue` 自体が `Display` を持ち、どの logger もその文字列を書く。文字列はそのまま、無い文字列は `null`、ほかの値は `Debug` の文字列である。

### (3) 既存の文字列の呼び出しを移すときの差分

src の中で `Mdc` の値を文字列として読む箇所は無い。移すのはテストだけである。

| 場所 | 今 | 案 A |
|:---|:---|:---|
| `tests/log_publisher_format_test.rs:104` | `Mdc::from([("messageLength".to_owned(), "3".to_owned())])` | `Mdc::from([("messageLength".to_owned(), MdcValue::from(3_i32))])`（原典の `ActorWithMDC.java` は長さを整数で入れる） |
| `tests/logging_adapter_test.rs:242-243` の `length_mdc` | 値を `String` で入れる | 値を `MdcValue::from(length)`（整数）で入れる。呼び出し側の `"8"` などは `8` になる |
| `tests/logger_spec.rs` の `ActorWithMdc::mdc` | `self.req_id.to_string()`、`cmim.len().to_string()` | `MdcValue::from(self.req_id)`、`MdcValue::from(cmim.len() as i32)` |
| `tests/diagnostic_actor_logging_test.rs` | `self.delivery.to_string()` と文字列の照合 | `MdcValue::from(self.delivery)` と `downcast_ref::<u32>()` |
| `Logging.rs` | `pub type Mdc = BTreeMap<String, String>` | `pub type Mdc = BTreeMap<String, MdcValue>`。`MdcValue` は `Logging/mdc_value.rs`（1型1ファイル） |

`empty_mdc`、`LogEvent::mdc`、`Warning::with_cause`、`LogPublisher::set_mdc` は、本体を変えずにそのまま新しい `Mdc` を通す。`scripts/pub_api_diff.py` の差分は、裁定のあとに実装 PR へ付ける。

## 試験の条件

裁定のあと、RED を先に書く。

1. 原典の 1 と 22 が整数として届く。Ticket 3671 で `mdc["requestId"].downcast_ref::<i32>() == Some(&1)`、`mdc["currentMsgLength"].downcast_ref::<i32>() == Some(&22)` を照合する。照合できたら Ticket 3671 を移植済みに数え、`tests_not_counted` から外す。
2. 文字列の "1" と型で区別できる。`MdcValue::from("1") != MdcValue::from(1_i32)`、`MdcValue::from("1").downcast_ref::<i32>() == None` を照合する。
3. 利用側の独自の型も持てる。`PartialEq + Debug` を持つ独自の型を `new` で入れて、`downcast_ref` で取り出せること。持たない型を `opaque` で入れて、同じ値の複製どうしは等しく、別に作った値とは等しくないこと。

負の対照は2つである。`From<i32>` が文字列にして持つ変異で条件 1 と 2 が落ち、`opaque` の比較を常に真にする変異で条件 3 が落ちることを確かめる。

## 案 B と案 C

- 案 B：閉じた列挙（文字列、整数、浮動小数、真偽値）。条件 1 と 2 は満たすが、条件 3（独自の型）は満たさない。
- 案 C：直さずに「環境の違い」として閉じる。条件 1 から 3 のどれも満たさない。
