# nekobus

サービス間通信と、`static` に置く状態・設定。

| crate | 内容 |
|---|---|
| `nekobus` | `Service` / `Ctx`。NATS とプロセス内通信を同じ書き方で使う |
| `nekobus-state` | `Var<T>`(メモリ上の状態)と `Shared<T>`(TOML の設定) |
| `nekobus-db` | モジュールごとの SurrealDB への接続 |

```toml
[dependencies]
nekobus = { git = "https://github.com/Nekozuki0509/nekobus" }
# NATS を使わないなら
# nekobus = { git = "https://github.com/Nekozuki0509/nekobus", default-features = false }
nekobus-state = { git = "https://github.com/Nekozuki0509/nekobus" }
```

## 通信

中身は MessagePack で送る。serde の型ならそのまま使え、`serde_json::Value` や `flatten` も送れる。項目を足すときは `#[serde(default)]` を付ける。

```rust,ignore
use nekobus::{Service, nats_url};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut service = Service::local("main"); // NATS を使うなら Service::nats("myproj", "main", &nats_url()).await?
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
- `nats_url()` は環境変数 `NEKOBUS_NATS_URL` を読む(既定 `nats://127.0.0.1:4222`)。
- `Service::nats` の1つ目の引数は、NATS 上の名前の先頭に付けるプロジェクト名。値が違うサービスには届かない。
- `ordered_jobs()` でジョブを届いた順に1件ずつ処理する。
- `Service::add` で部品(`Module`)を載せる。
- プロセス内通信では何も保存しない。

### 型に宛先を結びつける

名前と応答の型を、送る型に一度だけ書いておく。打ち間違いや型の取り違えがコンパイルエラーになる。

```rust,ignore
use nekobus::{Rpc, ServiceName};

enum Name { Example }
impl ServiceName for Name {
    fn name(&self) -> &'static str {
        match self { Self::Example => "example" }
    }
}

#[derive(Serialize, Deserialize)]
struct Double(u32);
impl Rpc for Double {
    const SERVICE: &'static dyn ServiceName = &Name::Example;
    const OP: &'static str = "double";
    type Res = u32;
}

service.serve(|_ctx, Double(x)| async move { Ok(x * 2) });
let y = ctx.request(&Double(21)).await?; // u32
```

| trait | 送る側 | 受ける側 | 対応する文字列版 |
|---|---|---|---|
| `Rpc` | `request` | `serve` | `call` / `handle` |
| `Job` | `submit` | `serve_job` | `send` / `handle_job` |
| `Event` | `publish` | `subscribe` | `emit` / `on_event`(`DURABLE = true` なら `emit_durable` / `on_durable_event`) |

## 状態・設定

```rust,ignore
static CONFIG: Shared<Config> = Shared::toml("config.toml");
static COUNT: Var<u32> = Var::new(0);

let name = CONFIG.get().name.clone();
CONFIG.update(|c| c.name = "x".into())?; // 保存してから反映
```

## DB

プロジェクト名を Namespace、モジュール名を、データベース名とそのデータベース専用のユーザー名にする。返るのは SurrealDB のクライアントそのもの。

```toml
nekobus-db = { git = "https://github.com/Nekozuki0509/nekobus" }
```

```rust,ignore
let db = nekobus_db::connect("myproj", "werewolf").await?;
```

接続先は環境変数 `NEKOBUS_DB_URL`(既定 `ws://127.0.0.1:8000`)、`NEKOBUS_DB_PASSWORD`。設定ファイルから読むなら `nekobus_db::Config` を使う。

モジュールを足すときは、root で一度だけユーザーを作る(名前に `-` があるときは `` ` `` で囲む)。

```sql
DEFINE NAMESPACE IF NOT EXISTS myproj;
USE NS myproj;
DEFINE DATABASE IF NOT EXISTS werewolf;
USE DB werewolf;
DEFINE USER werewolf ON DATABASE PASSWORD '...' ROLES EDITOR;
```

型に `SurrealValue` を derive するときは `#[surreal(crate = "nekobus_db::surrealdb::types")]` を付ける。

## テスト

```sh
cargo test
nats-server -a 127.0.0.1 -js -sd ./nats-data &
NEKOBUS_TEST_NATS=nats://127.0.0.1:4222 cargo test
# DB: `surreal start --user root --pass root memory` を起動してから
NEKOBUS_TEST_DB=ws://127.0.0.1:8000 cargo test -p nekobus-db
```
