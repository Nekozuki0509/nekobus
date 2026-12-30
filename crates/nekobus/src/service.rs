use std::{sync::Arc, sync::atomic::Ordering};

use crate::codec;
use bytes::Bytes;
use futures::{FutureExt, future::BoxFuture};
use serde::{Serialize, de::DeserializeOwned};
use tokio::task::JoinSet;

use crate::{
    Ctx, LocalBus, SERVICE_STARTED, ServiceStarted,
    ctx::Transport,
    node::{Handler, JobHandler, JobOutcome, Node},
};

/// `Service` に載せる部品。
pub trait Module {
    fn install(self, service: &mut Service);
}

type Task = Box<dyn FnOnce(Ctx) -> BoxFuture<'static, anyhow::Result<()>> + Send>;

type Before = Box<dyn FnOnce(&mut Service) + Send>;

/// 1プロセスに1つ。自分の処理も部品も、すべてここに載せる。
pub struct Service {
    ctx: Ctx,
    before: Vec<Before>,
    tasks: Vec<Task>,
}

/// 終了する理由を伝えてから返す。
async fn give_up(error: anyhow::Error) -> anyhow::Error {
    tracing::error!("終了します: {error:#}");
    crate::report::flush().await;
    error
}

fn job_handler<Req, F, Fut>(f: F) -> JobHandler
where
    Req: DeserializeOwned + Send + 'static,
    F: Fn(Ctx, Req) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
{
    let f = Arc::new(f);
    Arc::new(move |ctx, payload: Bytes| {
        let f = f.clone();
        Box::pin(async move {
            let req: Req = match codec::from_slice(&payload) {
                Ok(r) => r,
                Err(e) => return JobOutcome::Drop(format!("bad request: {e}")),
            };
            match f(ctx, req).await {
                Ok(()) => JobOutcome::Done,
                Err(e) => JobOutcome::Retry(format!("{e:#}")),
            }
        })
    })
}

/// TLS の暗号化に使う部品を決める。先に決めてあれば何もしない。
///
/// 依存するクレート(`async-nats`、`surrealdb`)が別々の部品を有効にするので、同じワークスペースでビルドすると2つ入る。
/// 決めておかないと、Discord や DB に TLS でつなぐ時にパニックになる。
///
/// `ring` には耐量子暗号がなく非推奨の印が付いているが、`async-nats` が必ず入れるもので、C のビルドも増えない。
#[cfg_attr(feature = "nats", allow(deprecated))]
fn choose_crypto() {
    #[cfg(feature = "nats")]
    let _ = rustls::crypto::ring::default_provider().install_default();
}

impl Service {
    /// NATS を使わない。
    pub fn local(name: &str) -> Self {
        Self::on_bus(&LocalBus::new(), name)
    }

    /// 同じ `bus` に載せた `Service` 同士がやり取りできる(主にテスト用)。
    pub fn on_bus(bus: &LocalBus, name: &str) -> Self {
        choose_crypto();
        let node = Node::new(name);
        bus.join(node.clone());
        Self { ctx: Ctx { node, transport: Transport::Local(bus.clone()) }, before: Vec::new(), tasks: Vec::new() }
    }

    /// `prefix` は NATS 上の名前の先頭に付けるプロジェクト名。同じ値のサービス同士だけがやり取りできる。
    ///
    /// # Panics
    /// `prefix` が英数字・`_`・`-` 以外を含む場合と、`_event` で終わる場合。
    #[cfg(feature = "nats")]
    pub async fn nats(prefix: &str, name: &str, url: &str) -> anyhow::Result<Self> {
        choose_crypto();
        Ok(Self::from_client(prefix, name, async_nats::connect(url).await?))
    }

    /// 接続済みのクライアントを使う。引数と panic の条件は [`Service::nats`] と同じ。
    #[cfg(feature = "nats")]
    pub fn from_client(prefix: &str, name: &str, client: async_nats::Client) -> Self {
        choose_crypto();
        crate::nats::check_prefix(prefix);
        let transport = Transport::Nats { client, prefix: prefix.into() };
        Self { ctx: Ctx { node: Node::new(name), transport }, before: Vec::new(), tasks: Vec::new() }
    }

    pub fn ctx(&self) -> Ctx {
        self.ctx.clone()
    }

    pub fn name(&self) -> &str {
        self.ctx.name()
    }

    pub fn add(&mut self, module: impl Module) -> &mut Self {
        module.install(self);
        self
    }

    /// `run` の直前、受信を始める前に行う登録。部品が、それまでに集めた内容を確定するために使う。
    pub fn before_run(&mut self, f: impl FnOnce(&mut Self) + Send + 'static) -> &mut Self {
        self.before.push(Box::new(f));
        self
    }

    /// `run` で受信の準備ができた後に動かす処理。`Err` を返すと `run` も終わる。
    pub fn spawn<F, Fut>(&mut self, f: F) -> &mut Self
    where
        F: FnOnce(Ctx) -> Fut + Send + 'static,
        Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        self.tasks.push(Box::new(move |ctx| f(ctx).boxed()));
        self
    }

    /// ジョブを届いた順に1件ずつ処理する。
    pub fn ordered_jobs(&mut self) -> &mut Self {
        self.ctx.node.ordered.store(true, Ordering::Relaxed);
        self
    }

    /// RPC: `call()` で呼ばれ、その場で返事をする。
    pub fn handle<Req, Resp, F, Fut>(&mut self, op: &str, f: F) -> &mut Self
    where
        Req: DeserializeOwned + Send + 'static,
        Resp: Serialize + Send + 'static,
        F: Fn(Ctx, Req) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<Resp>> + Send + 'static,
    {
        let f = Arc::new(f);
        let label = format!("{}.{op}", self.name());
        let handler: Handler = Arc::new(move |ctx, payload: Bytes| {
            let (f, label) = (f.clone(), label.clone());
            Box::pin(async move {
                let reply = async {
                    let req: Req =
                        codec::from_slice(&payload).map_err(|e| format!("bad request: {e}"))?;
                    let resp = f(ctx, req).await.map_err(|e| format!("{e:#}"))?;
                    codec::to_vec(&resp).map_err(|e| format!("encode failed: {e}"))
                };
                // 呼び出し元が無視しても気付けるように、こちら側でも知らせる
                reply.await.inspect_err(|e| tracing::error!("[{label}] {e}"))
            })
        });
        let old = self.ctx.node.registry.write().unwrap().ops.insert(op.to_string(), handler);
        assert!(old.is_none(), "op registered twice: {}.{op}", self.name());
        self
    }

    /// 永続ジョブ: `send()` で送られる。`Err` で再配送。
    pub fn handle_job<Req, F, Fut>(&mut self, op: &str, f: F) -> &mut Self
    where
        Req: DeserializeOwned + Send + 'static,
        F: Fn(Ctx, Req) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        let handler = job_handler(f);
        let node = self.ctx.node.clone();
        let old = node.registry.write().unwrap().jobs.insert(op.to_string(), handler.clone());
        assert!(old.is_none(), "job registered twice: {}.{op}", self.name());
        #[allow(irrefutable_let_patterns)]
        if let Transport::Local(bus) = &self.ctx.transport {
            let waiting = bus.0.pending.lock().unwrap().remove(&(node.name.clone(), op.to_string()));
            // ランタイムの外で登録した場合に備え、実行は run まで遅らせる
            if let Some(waiting) = waiting {
                let label = format!("{}.{op}", node.name);
                self.spawn(move |ctx| async move {
                    for payload in waiting {
                        node.run_local_job(ctx.clone(), handler.clone(), payload, label.clone());
                    }
                    Ok(())
                });
            }
        }
        self
    }

    /// `emit()` されたものを受ける。自分が出したものも届く。
    pub fn on_event<Req, F, Fut>(&mut self, topic: &str, f: F) -> &mut Self
    where
        Req: DeserializeOwned + Send + 'static,
        F: Fn(Ctx, Req) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        let mut registry = self.ctx.node.registry.write().unwrap();
        registry.events.entry(topic.to_string()).or_default().push(job_handler(f));
        drop(registry);
        self
    }

    /// `emit_durable()` されたものを受ける。`Err` で再配送。
    pub fn on_durable_event<Req, F, Fut>(&mut self, topic: &str, f: F) -> &mut Self
    where
        Req: DeserializeOwned + Send + 'static,
        F: Fn(Ctx, Req) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        let mut registry = self.ctx.node.registry.write().unwrap();
        registry.durable.entry(topic.to_string()).or_default().push(job_handler(f));
        drop(registry);
        self
    }

    /// `setup` で準備をしてから動かす。準備の失敗(DB に接続できないなど)も管理者に伝わる。
    ///
    /// ```no_run
    /// # async fn f() -> anyhow::Result<()> {
    /// nekobus::Service::local("bank")
    ///     .run_with(async |service| {
    ///         service.handle("double", |_, x: u32| async move { Ok(x * 2) });
    ///         Ok(())
    ///     })
    ///     .await
    /// # }
    /// ```
    pub async fn run_with(
        mut self,
        setup: impl AsyncFnOnce(&mut Self) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        crate::report::install(&self.ctx);
        if let Err(e) = setup(&mut self).await {
            return Err(give_up(e).await);
        }
        self.run().await
    }

    pub async fn run(self) -> anyhow::Result<()> {
        self.run_until(std::future::pending()).await
    }

    /// `stop` が終わるまで動かす。
    pub async fn run_until(self, stop: impl Future<Output = ()>) -> anyhow::Result<()> {
        crate::report::install(&self.ctx);
        let result = self.drive(stop).await;
        match result {
            Ok(()) => {
                crate::report::flush().await;
                Ok(())
            }
            Err(e) => Err(give_up(e).await),
        }
    }

    async fn drive(mut self, stop: impl Future<Output = ()>) -> anyhow::Result<()> {
        while !self.before.is_empty() {
            for f in std::mem::take(&mut self.before) {
                f(&mut self);
            }
        }
        let Self { ctx, tasks, .. } = self;
        let mut set = JoinSet::new();

        // 受信ループは終わったら異常。部品の処理は Ok なら終わってよい。
        #[cfg(feature = "nats")]
        if let Transport::Nats { client, prefix } = &ctx.transport {
            for receive in crate::nats::subscribe(client.clone(), prefix, ctx.clone()).await? {
                set.spawn(async move {
                    receive.await?;
                    anyhow::bail!("receive loop ended")
                });
            }
        }

        // 受信の準備ができてから知らせる
        ctx.emit(
            SERVICE_STARTED,
            &ServiceStarted { service: ctx.name().to_string(), instance: std::process::id() },
        )
        .await?;

        for task in tasks {
            set.spawn(task(ctx.clone()));
        }

        tokio::pin!(stop);
        loop {
            tokio::select! {
                () = &mut stop => return Ok(()),
                Some(finished) = set.join_next() => finished??,
            }
        }
    }
}
