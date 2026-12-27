# nekobus

サービス間通信と、`static` に置く状態・設定。

| crate | 内容 |
|---|---|
| `nekobus` | `Service` / `Ctx`。NATS とプロセス内通信を同じ書き方で使う |
| `nekobus-state` | `Var<T>`(メモリ上の状態)と `Shared<T>`(TOML の設定) |

```toml
[dependencies]
nekobus = { git = "https://github.com/Nekozuki0509/nekobus" }
# NATS を使わないなら
# nekobus = { git = "https://github.com/Nekozuki0509/nekobus", default-features = false }
nekobus-state = { git = "https://github.com/Nekozuki0509/nekobus" }
```

## 通信

```rust,ignore
use nekobus::{NATS_URL, Service};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut service = Service::local("main"); // NATS を使うなら Service::nats("main", NATS_URL).await?
    service.handle("double", |_ctx, x: u32| async move { Ok(x * 2) });
    service.spawn(|ctx| async move {
        let y: u32 = ctx.call("main", "double", &21u32).await?;
        println!("{y}");
        Ok(())
    });
    service.run().await
}
```

| 送る側 | 受ける側 | 宛先 | 相手が落ちていたら |
|---|---|---|---|
| `call` / `call_timeout` | `handle` | 1サービス | `CallError::Unreachable` |
| `send` | `handle_job` | 1サービス | 起動後に届く |
| `emit` | `on_event` | 全サービス | 届かない |
| `emit_durable` | `on_durable_event` | 全サービス | 起動後に届く |

- `call` の待ち時間は10秒。長い処理は `call_timeout` を使う。`Timeout` は「実行されたか分からない」。
- `ordered_jobs()` でジョブを届いた順に1件ずつ処理する。
- `Service::add` で部品(`Module`)を載せる。
- プロセス内通信では何も保存しない。

## 状態・設定

```rust,ignore
static CONFIG: Shared<Config> = Shared::toml("config.toml");
static COUNT: Var<u32> = Var::new(0);

let name = CONFIG.get().name.clone();
CONFIG.update(|c| c.name = "x".into())?; // 保存してから反映
```

## テスト

```sh
cargo test
nats-server -a 127.0.0.1 -js -sd ./nats-data &
NEKOBUS_TEST_NATS=nats://127.0.0.1:4222 cargo test
```
