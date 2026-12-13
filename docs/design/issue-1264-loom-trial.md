# #1264 loom の試行：ロックと待ちの総当たりで過去の並行バグを捕まえられるか

## 結論

- loom が届くのは、port の正規の経路を通るロック（`LockFactory` が作る `LockCell`）と、execution host の待ちの signal だけである。kernel の非試験のコードで `LockCell` は 14 か所、port を通らない直の `spin::Mutex` は 30 ファイル 73 か所ある。
- #1264 を起こすきっかけになった 7 件（#1229、#1191、#1257、#1175、#1150、#1142、#983）には、どれも届かなかった。port を通らない `spin::Mutex`・atomic・`Arc` の所にあるか、系の全体が要るためである。候補だった #1191（`GatedExecutor` の permit）と #1229（`CoordinatedShutdown` の `driver`）も、`spin::Mutex` を直に使う（後述）。
- 捕まえたのは、main に入っていない直す前の版 1 件だけである。PR #1250 のレビューの段階で見つかり、同じ PR の a79cb2f で直したバグで、「容量 0 の有界の列で、送り手が空きを待ち続ける」ものである。直す前の `wait_for_room` を負の対照に置くと、loom は 6 回目の実行で deadlock として退ける。今の実装は全通りで通る。このバグは単一スレッドのユニット試験でも捕まる。
- 製品のコードは変えていない。`cfg(loom)` を書いたのは試験の crate（`tools/kernel-loom-tests`）だけである。
- 直の `spin::Mutex` を port 経由に寄せ、`RawLock` に試しの取得を足す作業は #1286 で扱う（#1191・#1229 の箇所から）。
- 必須の CI には入れない。広げるかは、下の「広げる候補」と手間を見て決める。

## 何を作ったか

| ファイル | 役目 |
|---|---|
| `tools/kernel-loom-tests/Cargo.toml` | ワークスペースを持つ独立の crate。kernel のソースを `kernel_src`（`tools/kernel-source-tests` と同じ symlink）で自分の lib として組む。`loom = "0.7"`。`cfg(loom)` は `check-cfg` で宣言する |
| `src/loom_lock_factory.rs` | port の `LockFactory` と `RawLock` を `loom::sync::Mutex` で実装する |
| `src/bounded_wait.rs` | 本物の `Mailbox` と `BlockingBoundedQueue` を `LoomLockFactory` で組み、筋書きを2つ置く。負の対照の `QueueBeforeA79cb2f`（a79cb2f の前の `wait_for_room`）もここに置く |
| `tests/bounded_wait_loom.rs` | loom の execution host（`define_execution_host!`）と試験 3 件。host の signal は `loom::sync::{Mutex, Condvar}` を使う |

実行は次のとおり。`--cfg loom` を付けないと試験は空になる。

```sh
RUSTFLAGS="--cfg loom" cargo test --release --manifest-path tools/kernel-loom-tests/Cargo.toml -- --nocapture --test-threads=1
```

試験の crate が kernel のソースを自分の lib として組むので、`pub(crate)` の `Mailbox` に直接触れる。kernel のユニット試験（`#[cfg(test)]` のモジュール）は `[lib] test = false` で組まない。それらは `tools/kernel-source-tests` が流す。execution host は `tests/` の試験のコードで定義するので、`links` は要らない（`scripts/check_execution_host_definers.py` の試験のコードの扱い）。

## 結果

macOS（Apple silicon）、`--release`、`-j2` で 3 回測った。

| 試験 | 版 | 結果 | loom の実行の回数 | 時間 |
|---|---|---|---|---|
| `a_sender_on_a_queue_of_capacity_zero_is_refused_in_every_order_with_the_close` | 今の実装 | 全通り通る | 4 | 0.3〜0.5 ms |
| `loom_finds_the_sender_left_waiting_by_the_queue_before_a79cb2f`（負の対照） | a79cb2f の前 | deadlock で退ける | 6 回目で失敗 | 0.5〜1.0 ms |
| `every_envelope_ends_once_when_a_waiting_sender_meets_a_take_and_a_close` | 今の実装 | 全通り通る | 6429 | 0.54〜0.78 s |

ビルドは、空の `target` から 24 秒だった（kernel のソースと loom を含む）。

回数は loom の実行（スレッドの切り替えの選び方 1 通り）の数で、状態の数ではない。loom は切り替えの回数に上限を置かず（`LOOM_MAX_PREEMPTIONS` を設けない既定）、同じ結果になる順序を省いて探す。そのため「全通り」は、loom の切り替えの点（loom のロック・condvar・スレッドの開始と終了）の間の順序すべてを指す。

### 捕まえたバグ（a79cb2f）

送り手が容量 0 の列に申し出て `Full` を受け取り、門を出る。そのあと送り手が待ちの一覧に入る前に、mailbox が閉じて待っている送り手を起こす。送り手はまだ一覧にいないので起こされない。直す前の `wait_for_room` は、容量 0 でも空きを待つ。そのため送り手は、誰も鳴らさない signal を待ち続ける。製品では待ち時間（最長 1 秒の区切り）が切れるまで眠る。

loom の host には時計が無く、待ちは signal でしか終わらない。そのため「待ち時間でしか終わらない待ち」は、全スレッドが止まった状態（deadlock）として出る。loom が報告した状態は `threads = [(Id(0), Blocked), (Id(1), Blocked)]` だった。主スレッドは送り手の `join` で止まり、送り手は condvar で止まっている。

このバグは、a79cb2f で足したユニット試験 `a_queue_of_capacity_zero_never_waits` でも捕まる。その試験は、1 スレッドで直接 `wait_for_room` を呼んで経過時間を見る。loom の試験は、閉じる処理が申し出と待ちの間に入る順序を自分で見つけ、時間に頼らずに失敗を出す。

### 2 つ目の筋書きの大きさ

満杯（容量 1）の列に送り手が待ち、消費側が 1 件取り、mailbox が閉じる。3 スレッドで 6429 回の実行になった。各封筒が「取られた」「閉じたときに抜かれた」「送り手に返された」のどれか 1 つで終わることを確かめる。ロックの数（門 1、列 1、signal 1 つずつ）と操作の数で順序の数が増える。この大きさなら 1 秒に収まる。

## 相性：no_std・spin::Mutex・atomic・Arc

| 同期の道具 | kernel での使われ方 | loom で差し替えられるか |
|---|---|---|
| `LockCell`（port の `LockFactory` が作る `RawLock`） | mailbox の門、各種の列（`UnboundedQueue`、`BoundedQueue`、`BlockingBoundedQueue` ほか）、`ManualExecutor`、`LiveActors` など、`LockCell::new` は非試験で 14 か所 | できる。`LoomLockFactory` を渡すだけで、製品の変更は要らない |
| 待ちの signal（`ExecutionHost::new_wait_signal`） | `BlockingBoundedQueue` の送り手の待ち | できる。試験の host が loom の condvar で signal を作る |
| `spin::Mutex` を直に | `GatedExecutor` の permit（#1191 の箇所）、`CoordinatedShutdown` の `driver` と `reason`（#1229 の箇所）、イベントバスほか。非試験で 30 ファイル 73 か所 | できない。loom はこのロックを見ないので、そこではスレッドを切り替えない。持ち手が loom のロックの所で切り替えられた後に別のスレッドが `spin::Mutex::lock` を呼ぶと、回り続けて戻らない見込みである（未測） |
| `portable_atomic` | mailbox の `processing`・`started`、`GatedExecutor` の `holder` ほか | できない。値は正しく読めるが、loom はそこで順序を分けない |
| `Arc`・`Weak`（`kernel::sync` の別名） | 共有の値すべて | 差し替えていない。loom 0.7.3 の `Arc` は参照数の増減ごとに切り替えの点を置く（`rt/arc.rs` の `branch`）。そのため drop の順序に関わるバグ（#1142、#983 の形）には効く見込みがある。ただし別名は `target_has_atomic` で選ぶだけで port を通らないので、差し替えには `cfg(loom)` の迂回が要る |
| `no_std` | kernel は `no_std`＋`alloc` | 支障なし。試験の crate が `cfg(loom)` のときだけ `std` を入れる |

loom のスレッドは 1 つの OS スレッドの上で動く。`std::thread::current().id()` と `std::thread_local!` は、loom のどのスレッドでも同じ値になった（`ThreadId(2)` と同じアドレスを実測）。そのため `kernel-test-host` のような「std のスレッドで文脈を名指す」host は、loom の下では全スレッドを 1 つの文脈とみなす。permit の再入の判定（#688）を loom で調べるには、host の `context_id` を `loom::thread_local!` で数え直す必要がある。今回の host は `None`（文脈を区別しない）を返す。

## #1191 と #1229 を対象にしなかった理由

- #1191 の箇所（`GatedExecutor::take_permit`）は、`spin::Mutex<()>` の `try_lock` を直に使う。port の `RawLock` には `try_lock` が無い。loom で調べるには、`RawLock` に試しの取得を足して permit をそこへ移すか、`kernel/sync.rs` に `cfg(loom)` の別名を置くかが要る。前者は port の変更、後者は port を通らない迂回で、どちらもこの試行の範囲を越える。そのうえ再現には系の全体（executor、mailbox、testkit）が要り、ロックの数から見て順序の数が大きすぎる見込みである（未測）。
- #1229 は open で、直した版がまだ無い。通知元が mutex を持ったまま `wake` を呼ぶと、同じスレッドで poll が同じ mutex を取って止まる。この止まり方は 1 スレッドで決まって起きるので、順序の総当たりは要らない。`driver` も `spin::Mutex` を直に使う。

## 手間

- crate の雛形（Cargo.toml、lib、symlink）：`tools/kernel-source-tests` を写せば済む。
- `LoomLockFactory` と loom の host：合わせて 100 行ほど。ほかの箇所でもそのまま使える。
- 筋書き 1 つ：本物の型を組んで 20〜30 行。負の対照は、直す前の関数を試験の側に写して trait の実装に差し込む。`MessageQueue` のように公開の trait で差し込めるときは、製品に手を入れずに済む。
- つまずいた点：`Mailbox` の操作は `MailboxCell` の実装を要求する（実行しないセル `NoCell` を置いた）。`Envelope` は `Debug` を持たないので `expect` が使えない。

## 広げる候補

port の `LockFactory` か host の signal を通る箇所なら、同じ形ですぐ書ける。

1. `BlockingBoundedQueue` の残り：消費側が待ちの一覧を取り出してから鳴らすまでの間に閉じる順序（PR #1250 で CodeRabbit が挙げ、遅れだけと判断したもの）。遅れを「待ち時間でしか終わらない待ち」として見るなら、loom で順序を確かめられる。
2. `ManualExecutor` の列と `MailboxRun` の受け渡し（`LockCell` と `try_schedule` の `fetch_or`）。`fetch_or` は `portable_atomic` なので、その手前と後ろの `LockCell` だけが切り替えの点になる。
3. `UnboundedQueue`・`BoundedQueue`・`ControlAwareQueue` の、門の中の申し出と閉じる処理の並び。

`spin::Mutex` を直に使う 73 か所（permit、`CoordinatedShutdown`、イベントバスなど）は、`LockCell` へ移したものから順に対象に入る。移す作業は #1286 で扱う。移すかどうかは、ロックの種類を port に任せるという設計（`kernel/sync.rs` の doc）の問題で、loom のためだけに決めることではない。

## 必須 CI に入れない理由

試行で、広げるかが決まっていない（#1264 の「やらないこと」）。試験は速い（1 秒未満）ので、入れるなら `kernel-no-std` の job に 1 ステップ足す形が軽い。
