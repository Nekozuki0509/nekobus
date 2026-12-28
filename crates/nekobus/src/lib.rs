//! サービス間通信。NATS と、NATS なしのプロセス内通信を同じ書き方で使う。
//!
//! | 送る側           | 受ける側              | 宛先       | 相手が落ちていたら       |
//! |------------------|-----------------------|------------|--------------------------|
//! | `call()`         | `handle()`            | 1サービス  | 即エラー(返事あり)     |
//! | `send()`         | `handle_job()`        | 1サービス  | 起動後に届く             |
//! | `emit()`         | `on_event()`          | 全サービス | 届かない                 |
//! | `emit_durable()` | `on_durable_event()`  | 全サービス | 起動後に届く             |
//!
//! プロセス内通信では何も保存しないので、プロセスを落とすと未処理分は消える。
//! NATS を使う場合は JetStream を有効にする: `nats-server -a 127.0.0.1 -js -sd ./nats-data`
//!
//! `tracing` の警告とエラー、パニックは、[`SERVICE_REPORT`] のイベントとしても流れる。

mod codec;
mod ctx;
mod error;
mod local;
#[cfg(feature = "nats")]
mod nats;
mod node;
mod report;
mod service;
mod typed;

pub use ctx::Ctx;
pub use error::CallError;
pub use local::LocalBus;
pub use report::{Report, SERVICE_REPORT, Severity};
pub use service::{Module, Service};
pub use typed::{Event, Job, Rpc, ServiceName};

/// 既定の接続先。
pub const NATS_URL: &str = "nats://127.0.0.1:4222";

/// 環境変数 `NEKOBUS_NATS_URL`。なければ [`NATS_URL`]。
pub fn nats_url() -> String {
    std::env::var("NEKOBUS_NATS_URL").unwrap_or_else(|_| NATS_URL.into())
}

/// 全サービスが起動時に自動で出すイベント。
pub const SERVICE_STARTED: &str = "service.started";

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ServiceStarted {
    pub service: String,
    /// 同じサービスを複数起動したときの区別用(プロセス ID)
    pub instance: u32,
}
