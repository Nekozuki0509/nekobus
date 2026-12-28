//! 1サービス分のハンドラ表。通信方式に依存しない。

use std::{
    collections::HashMap,
    sync::{
        Arc, OnceLock, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use futures::future::BoxFuture;
use tokio::sync::mpsc;

use crate::{CallError, Ctx};

pub(crate) type Reply = Result<Vec<u8>, String>;
pub(crate) type Handler = Arc<dyn Fn(Ctx, Bytes) -> BoxFuture<'static, Reply> + Send + Sync>;

pub(crate) enum JobOutcome {
    Done,
    Retry(String),
    Drop(String),
}
pub(crate) type JobHandler =
    Arc<dyn Fn(Ctx, Bytes) -> BoxFuture<'static, JobOutcome> + Send + Sync>;

pub(crate) const MAX_DELIVER: u32 = 10;
pub(crate) const RETRY_DELAY: Duration = Duration::from_secs(5);

#[derive(Default)]
pub(crate) struct Registry {
    pub ops: HashMap<String, Handler>,
    pub jobs: HashMap<String, JobHandler>,
    pub events: HashMap<String, Vec<JobHandler>>,
    pub durable: HashMap<String, Vec<JobHandler>>,
}

pub(crate) struct Node {
    pub name: String,
    prefix: OnceLock<String>,
    pub registry: RwLock<Registry>,
    /// ジョブを届いた順に1件ずつ処理する
    pub ordered: AtomicBool,
    queue: OnceLock<mpsc::UnboundedSender<BoxFuture<'static, ()>>>,
}

impl Node {
    pub fn new(name: &str) -> Arc<Self> {
        assert!(
            !name.is_empty() && !name.contains(['.', '*', '>', ' ']),
            "invalid service name: {name}"
        );
        Arc::new(Self {
            name: name.to_string(),
            prefix: OnceLock::new(),
            registry: RwLock::default(),
            ordered: AtomicBool::new(false),
            queue: OnceLock::new(),
        })
    }

    pub fn set_prefix(&self, prefix: &str) {
        assert!(
            !prefix.is_empty()
                && prefix.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
                // `x` のイベント用 stream と `x_event` のジョブ用 stream が同じ名前になる
                && !prefix.ends_with("_event"),
            "invalid prefix: {prefix}"
        );
        assert!(self.prefix.set(prefix.to_string()).is_ok(), "prefix set twice: {}", self.name);
    }

    #[cfg(feature = "nats")]
    pub fn prefix(&self) -> &str {
        self.prefix.get().map_or(crate::DEFAULT_PREFIX, String::as_str)
    }

    pub fn op(&self, op: &str) -> Option<Handler> {
        self.registry.read().unwrap().ops.get(op).cloned()
    }

    /// 自分のプロセス内のハンドラを呼ぶ。時間切れになっても処理は続く。
    pub async fn call_local(
        &self,
        ctx: Ctx,
        op: &str,
        payload: Bytes,
        timeout: Duration,
    ) -> Result<Vec<u8>, CallError> {
        let label = format!("{}.{op}", self.name);
        let Some(handler) = self.op(op) else {
            return Err(CallError::Unreachable(format!("unknown op: {label}")));
        };
        let task = tokio::spawn(handler(ctx, payload));
        match tokio::time::timeout(timeout, task).await {
            Err(_) => Err(CallError::Timeout(label)),
            Ok(Err(e)) => Err(CallError::Remote(format!("{label}: {e}"))),
            Ok(Ok(reply)) => reply.map_err(|e| CallError::Remote(format!("{label}: {e}"))),
        }
    }

    /// プロセス内ジョブを実行する(失敗したら再試行)。
    pub fn run_local_job(&self, ctx: Ctx, handler: JobHandler, payload: Bytes, label: String) {
        let job: BoxFuture<'static, ()> = Box::pin(async move {
            for attempt in 1..=MAX_DELIVER {
                match handler(ctx.clone(), payload.clone()).await {
                    JobOutcome::Done => return,
                    JobOutcome::Drop(e) => return eprintln!("[{label}] dropped: {e}"),
                    JobOutcome::Retry(e) => eprintln!("[{label}] failed ({attempt}): {e}"),
                }
                if attempt < MAX_DELIVER {
                    tokio::time::sleep(RETRY_DELAY).await;
                }
            }
        });
        if !self.ordered.load(Ordering::Relaxed) {
            tokio::spawn(job);
            return;
        }
        let queue = self.queue.get_or_init(|| {
            let (tx, mut rx) = mpsc::unbounded_channel::<BoxFuture<'static, ()>>();
            tokio::spawn(async move {
                while let Some(job) = rx.recv().await {
                    job.await;
                }
            });
            tx
        });
        let _ = queue.send(job);
    }
}
