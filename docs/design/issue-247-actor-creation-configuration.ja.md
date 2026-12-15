# #247 アクター生成時の dispatcher・mailbox 名の検証

[English](./issue-247-actor-creation-configuration.md) | 日本語

classic actor の生成時に、指定した dispatcher と mailbox がそのシステムで使えるかを検証する。どちらも不正なら dispatcher の誤りを先に返す。名前付き生成は名前・親の状態・重複に対する既存の判定を通した後、予約と Create の配送前に構成を検査する。構成拒否の直後に同じ名前で正しい Props を渡せる。

## 公開 API と移行

オーナー裁定により、名前付きの `ActorContext::actor_of(&mut self, props: Props, name: &str)` は `Result<ActorRef, ActorCreationError>` を返す。以前のエラー型は `InvalidActorNameException`。継承する親の監督戦略、停止中の親の拒否、停止通知後の名前解放は従来どおり。親は子の生成を呼び出した箇所で `InvalidName` と `Configuration` を判別できる。

| 入口 | 拒否の伝わり方 |
|---|---|
| ActorSystem::actor_of_named / try_actor_of | 既存の Result に ActorCreationError を返す。named の None は無効な名前、try の None は自動採番 |
| ActorContext::actor_of | Result に ActorCreationError を返す。親停止、名前構文、重複の既存優先順を保つ |
| WeakActorSystem::try_spawn_child / test-support の weak・context の try_spawn_test_actor | 既存の Result に ActorCreationError を返す。test actor の未起動 supervisor は従来の panic |
| ActorSystem::actor_of / WeakActorSystem::spawn_child / ActorContext::actor_of_with_strategy | 戻り型は ActorRef。拒否時は呼び出し箇所で panic。明示した戦略の既存の優先順位を保つ |

各例は独立した呼び出し箇所を示す。名前を保持する記録型にも同じ変更を適用する。

```rust
// 旧: let result: Result<ActorRef, InvalidActorNameException> = ctx.actor_of(props, name);
let result: Result<ActorRef, ActorCreationError> = ctx.actor_of(props, name);
```

型付き map_err の引数を新しい enum にし、アプリ側のエラーに両方の原因を保存する。

```rust
enum StartError {
    Name(InvalidActorNameException),
    Config(ConfigurationException),
}

let result = ctx.actor_of(props, name).map_err(|error: ActorCreationError| match error {
    ActorCreationError::InvalidName(cause) => StartError::Name(cause),
    ActorCreationError::Configuration(cause) => StartError::Config(cause),
});
```

旧型を返す関数から `?` で伝播していた場合、呼び出し側まで戻り型を広げる。外部のエラー型を使う境界なら上例の変換後に `?` を適用する。

```rust
fn start(ctx: &mut ActorContext<'_>, props: Props, name: &str)
    -> Result<(), ActorCreationError>
{
    let _child = ctx.actor_of(props, name)?;
    Ok(())
}
```

`ActorCreationError::is<T>()` は内側のエラーの型を調べる。型付きコレクション・メソッドポインタを使う場合も宣言のエラー型を更新する。型消去後の downcast では外側の enum が見える。

## 受理する設定名

SupervisorMiscSpec の原典が明示定義するのは dispatcher の2名である。pinned-dispatcher は PinnedDispatcher、test-dispatcher は空の定義で既定 Dispatcher の設定を継承する。worker は前者を3人、後者を1人が使う。全員が mailbox を省略する。移植試験は FraktorSpec::with_dispatchers でこの2名を定義する。ほかのシステムで使う場合も登録が必要になる。[SupervisorMiscSpec.scala L29–67](https://github.com/apache/pekko/blob/9fbd2283/actor-tests/src/test/scala/org/apache/pekko/actor/SupervisorMiscSpec.scala#L29-L67)

- dispatcher は省略・空文字・明示既定 ID、Dispatchers の登録名、DispatchSettings の定義とその定義に解決できる別名を受理する。別名の循環・深さ超過・参照先欠落は構成エラー。同じ名前が Dispatchers にあっても壊れた別名が優先される。
- mailbox は省略・空文字、DispatchSettings の登録名、同等な無制限 FIFO を提供する `pekko.actor.default-mailbox`、`unbounded`、`pekko.actor.mailbox.unbounded-queue-based` を受理する。容量欄が空の登録も定義済みとして扱う。
- 未登録の `pekko.actor.internal-dispatcher`、`pekko.actor.default-blocking-io-dispatcher`、親を示す `..` に原典の専用実行器・親継承は提供しない。設定済み `bounded`、`bounded-capacity:N`、`pekko.actor.mailbox.bounded-queue-based`、同名前空間の deque 系・control-aware 系・logger-queue も組み込みとしては拒む。通常 enqueue の上限・待機、先頭挿入、制御メッセージの優先、終了時ログ排出には別の実装が必要である。アプリが定義した容量設定と Pekko の特殊キューは区別する。[reference.conf L639–781](https://github.com/apache/pekko/blob/9fbd2283/actor/src/main/resources/reference.conf#L639-L781)
- Pekko は未知 mailbox の原因例外を外側の ConfigurationException に保持する。この候補は未知の名前・未対応名とも名前と path を含む ConfigurationException を返し、原因チェーンを構造化しない。匿名子の診断では path の末尾に $generated を使う。[ActorRefProvider.scala L711–725](https://github.com/apache/pekko/blob/9fbd2283/actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala#L711-L725)

## 容量の現行優先順

設定検証後も spawn_at は Props に記録した生の dispatcher と mailbox を resolve_capacities に渡す。DispatchSettings がなければ両方 Unlimited。指定された名前だけをそれぞれの定義表で引き、dispatcher の別名を解決する。Dispatchers の種別登録だけでは容量を供給しない。[固定 main の生成処理](https://github.com/fraktor-io/fraktor-rs/blob/6e6d9a856bf073417fb5ea41146ec9f82a3e5412/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L2158-L2164)・[容量解決](https://github.com/fraktor-io/fraktor-rs/blob/6e6d9a856bf073417fb5ea41146ec9f82a3e5412/crates/fraktor-actor/src/kernel/actor/dispatch_settings/dispatch_settings_value.rs#L152-L175)

| 求める値 | 最初に値がある欄を使う順序 |
|---|---|
| mailbox 容量、mailbox が None | dispatcher 定義の mailbox_capacity → Unlimited |
| mailbox 容量、mailbox が Some | 指定 mailbox 定義の mailbox_capacity → Unlimited |
| stash 容量 | 指定 mailbox 定義の stash_capacity → 指定 dispatcher 定義の stash_capacity → Unlimited |

明示の Unlimited はその時点で確定する。空文字は存在検証では未指定とみなすが、容量検索では従来の Some("") を保つ。たとえば dispatcher の容量が (3, 5) で空文字 mailbox の登録がなければ、mailbox 省略は (3, 5)、空文字を明示した結果は (Unlimited, 5) となる。

## 別論点となる既定容量の追加適用

省略・空文字 dispatcher から実効既定 ID の容量を引く変更、stash の末尾に既定 mailbox の値を追加する変更、明示既定 mailbox の stash に dispatcher 優先の特例を加える変更は #247 の対象外。既定 ID を上書きした system の overflow と dead letter の発生条件が変わるため、別判断には双方の既定容量を異なる値にした比較が必要になる。[Mailboxes.scala L314–320](https://github.com/apache/pekko/blob/9fbd2283/actor/src/main/scala/org/apache/pekko/dispatch/Mailboxes.scala#L314-L320)

## 残差とクローズの提案

固定公開試験22件は生成入口での拒否、両 variant、同名再試行、未対応名と戦略の扱いを検査する。既存対照65件には SupervisorMiscSpec と bounded stash の既存動作が含まれる。これらは #247 が求める未定義名の拒否と既存利用の継続を裏づける。取り込みの検査が通り、起動担当が上記の専用実行器・特殊 mailbox・容量解決などの残差の追跡先を確定した段階で、#247 のクローズを提案する。それまでは差一覧の #247 を open とし、台帳の互換達成件数は加算しない。
