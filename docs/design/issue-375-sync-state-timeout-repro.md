# #375　固定 main の再現結果

基点は `91de2a376d78b57736d2475ae1a225f6640de729`。この SHA の git archive を一時ディレクトリに展開し、既存の回帰試験ファイルの末尾に下記2例だけを加えた。どちらも同期 API を呼ぶ。初期状態1のデータは7、状態2のみ既定期限を登録し、初期予約はない。

|実行|Pekko に合わせた期待|固定 main の実測|
|---|---|---|
|issue375_finite|省略で状態2へ移った直後 active。50 ms 進めた後の状態2のデータは8|直後 inactive、50 ms後は状態2・データ7。失敗|
|issue375_over|既定値が上限+1 ns。状態2・データ7を反映した後に caller が checkMaxDelay で panic|状態2・データ7、panic は None。失敗|
|既存 omitted_timeout_does_not_arm_the_destination_default|#370 時点の期待は inactive、50 ms 後も7|1件成功|

Rust の集計は再現例0成功・2失敗、対照1成功。別の一時コピーに保存版 5114e7e のモデルを取り出し、`quint test --backend=typescript test_fsm_ref.qnt` で全23件成功。この23件は保存版の実測。改訂した CI モデルの実測は[設計書](issue-375-sync-state-timeout.md)に記録した。

## 再現手順

リポジトリのルートから以下を実行する。再現例は設計コミット ca45791e の Git オブジェクトから抽出する。両 SHA がローカルにあれば、固定 main を checkout した状態からも実行できる。

```sh
set -euo pipefail
R=$PWD
T=$(mktemp -d) || exit 1
cd "${T:?}"
git -C "$R" archive 91de2a376d78b57736d2475ae1a225f6640de729 | tar -xf -
git -C "$R" show ca45791e16526a179ea61b55f4a9f2c671cecf23:docs/design/issue-375-sync-state-timeout-repro.md > original-report.md
awk '/^```rust$/{f=1;next} /^```$/{f=0} f' original-report.md >> crates/actor-testkit/bundle/tests/test_fsm_ref_regression_test.rs
export CARGO_TARGET_DIR="$T/target"
cargo test -j4 -p fraktor-testkit --test test_fsm_ref_regression_test omitted_timeout_does_not_arm_the_destination_default -- --exact
cargo test -j4 -p fraktor-testkit --test test_fsm_ref_regression_test issue375_ -- --test-threads=1
```

最後のコマンドは固定 main では終了コード101となる。

```rust
#[test]
fn issue375_finite() {
  let mut system = ActorSystem::new(SPEC_SYSTEM_NAME, Arc::new(ChannelBoundary::new()));
  let clock = ManualClock::new();
  system.set_clock(Arc::new(clock.clone()));
  let fsm = TestFsmRef::new(&mut system, || {
    let mut machine = Fsm::new();
    machine.start_with(1u8, 7u32);
    machine.when(1, |_, _, _, _| Some(FsmState::stay()));
    machine.when_with_state_timeout(2, Some(Duration::from_millis(50)), |_, _, event, data| {
      Some(FsmState::stay().using(data + u32::from(event.is::<StateTimeout>())))
    });
    machine
  });
  fsm.set_state(Some(2), None, None);
  let active = fsm.is_state_timer_active();
  clock.advance(Duration::from_millis(50));
  system.run_until_idle();
  assert_eq!((active, fsm.state_name(), fsm.state_data()), (true, 2, 8));
}
#[test]
fn issue375_over() {
  let mut system = ActorSystem::new(SPEC_SYSTEM_NAME, Arc::new(ChannelBoundary::new()));
  let clock = ManualClock::new();
  system.set_clock(Arc::new(clock.clone()));
  let fsm = TestFsmRef::new(&mut system, || {
    let mut machine = Fsm::new();
    machine.start_with(1u8, 7u32);
    machine.when(1, |_, _, _, _| Some(FsmState::stay()));
    machine.when_with_state_timeout(2, Some(OVER), |_, _, event, data| {
      Some(FsmState::stay().using(data + u32::from(event.is::<StateTimeout>())))
    });
    machine
  });
  let panic = catch_unwind(AssertUnwindSafe(|| fsm.set_state(Some(2), None, None))).err().map(panic_text);
  assert_eq!((fsm.state_name(), fsm.state_data(), panic), (2, 7, Some(too_far("FSM state timeout"))));
}
```
