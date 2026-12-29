//! NATS での送受信。subject と stream の名前は `Service::nats` の `prefix` で始まる。

use crate::codec;
use std::{sync::atomic::Ordering, time::Duration};

use async_nats::{
    Client, Request, RequestErrorKind,
    jetstream::{
        self, AckKind,
        consumer::{AckPolicy, pull},
        stream::{self, RetentionPolicy, StorageType},
    },
};
use bytes::Bytes;
use futures::{StreamExt, future::BoxFuture};

use crate::{
    CallError, Ctx,
    node::{JobHandler, JobOutcome, MAX_DELIVER, RETRY_DELAY, Reply},
    report::{Severity, failed},
};

/// subject と stream の名前に使えるか確かめる。
pub(crate) fn check_prefix(prefix: &str) {
    assert!(
        !prefix.is_empty()
            && prefix.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
            // `x` のイベント用 stream と `x_event` のジョブ用 stream が同じ名前になる
            && !prefix.ends_with("_event"),
        "invalid prefix: {prefix}"
    );
}

type Loop = BoxFuture<'static, anyhow::Result<()>>;

fn transport(e: impl std::fmt::Display) -> CallError {
    CallError::Transport(e.to_string())
}

pub(crate) async fn call(
    client: &Client,
    prefix: &str,
    service: &str,
    op: &str,
    payload: Bytes,
    timeout: Duration,
) -> Result<Vec<u8>, CallError> {
    let label = format!("{service}.{op}");
    let request = Request::new().payload(payload).timeout(Some(timeout));
    let msg = client
        .send_request(format!("{prefix}_call.{label}"), request)
        .await
        .map_err(|e| match e.kind() {
            RequestErrorKind::TimedOut => CallError::Timeout(label.clone()),
            RequestErrorKind::NoResponders => CallError::Unreachable(label.clone()),
            _ => CallError::Transport(format!("{label}: {e}")),
        })?;
    let reply: Reply = crate::ctx::decode(&msg.payload)?;
    reply.map_err(|e| CallError::Internal(format!("{label}: {e}")))
}

pub(crate) async fn send(
    client: &Client,
    prefix: &str,
    service: &str,
    op: &str,
    payload: Bytes,
) -> Result<(), CallError> {
    let js = jetstream::new(client.clone());
    job_stream(&js, prefix).await.map_err(transport)?;
    js.publish(format!("{prefix}_job.{service}.{op}"), payload)
        .await
        .map_err(transport)?
        .await
        .map_err(|e| transport(format!("send {service}.{op}: not stored: {e}")))?;
    Ok(())
}

pub(crate) async fn emit(
    client: &Client,
    prefix: &str,
    topic: &str,
    payload: Bytes,
) -> Result<(), CallError> {
    client.publish(format!("{prefix}_event.{topic}"), payload).await.map_err(transport)?;
    client.flush().await.map_err(transport)
}

pub(crate) async fn emit_durable(
    client: &Client,
    prefix: &str,
    topic: &str,
    payload: Bytes,
) -> Result<(), CallError> {
    let js = jetstream::new(client.clone());
    durable_event_stream(&js, prefix).await.map_err(transport)?;
    js.publish(format!("{prefix}_devent.{topic}"), payload)
        .await
        .map_err(transport)?
        .await
        .map_err(|e| transport(format!("emit_durable {topic}: not stored: {e}")))?;
    Ok(())
}

/// 登録されているハンドラの分だけ購読し、受信ループを返す。
pub(crate) async fn subscribe(
    client: Client,
    prefix: &str,
    ctx: Ctx,
) -> anyhow::Result<Vec<Loop>> {
    let (has_jobs, events, durable) = {
        let r = ctx.node.registry.read().unwrap();
        (
            !r.jobs.is_empty(),
            r.events.keys().cloned().collect::<Vec<_>>(),
            r.durable.keys().cloned().collect::<Vec<_>>(),
        )
    };
    let mut loops = vec![rpc_loop(client.clone(), prefix, ctx.clone()).await?];
    if has_jobs {
        loops.push(job_loop(client.clone(), prefix, ctx.clone()).await?);
    }
    if !events.is_empty() {
        loops.push(event_loop(client.clone(), prefix, ctx.clone(), events).await?);
    }
    if !durable.is_empty() {
        loops.push(durable_loop(client.clone(), prefix, ctx.clone(), durable).await?);
    }
    client.flush().await?;
    Ok(loops)
}

async fn rpc_loop(client: Client, prefix: &str, ctx: Ctx) -> anyhow::Result<Loop> {
    let name = ctx.name().to_string();
    let base = format!("{prefix}_call.{name}.");
    let mut sub = client.queue_subscribe(format!("{base}>"), name.clone()).await?;

    Ok(Box::pin(async move {
        while let Some(msg) = sub.next().await {
            let Some(reply) = msg.reply.clone() else { continue };
            let Some(op) = msg.subject.as_str().strip_prefix(base.as_str()) else { continue };

            let handler = ctx.node.op(op);
            let client = client.clone();
            let ctx = ctx.clone();
            let label = format!("{name}.{op}");
            tokio::spawn(async move {
                let result: Reply = match handler {
                    Some(h) => h(ctx, msg.payload).await,
                    None => Err(format!("unknown op: {label}")),
                };
                if let Ok(bytes) = codec::to_vec(&result)
                    && let Err(e) = client.publish(reply, bytes.into()).await
                {
                    tracing::warn!("[{label}] reply failed: {e}");
                }
            });
        }
        Ok(())
    }))
}

async fn event_loop(
    client: Client,
    prefix: &str,
    ctx: Ctx,
    topics: Vec<String>,
) -> anyhow::Result<Loop> {
    // queue group なし = 全インスタンスに届く
    let mut subs = Vec::new();
    for topic in topics {
        let sub = client.subscribe(format!("{prefix}_event.{topic}")).await?;
        subs.push(sub.map(move |m| (topic.clone(), m)));
    }
    let mut incoming = futures::stream::select_all(subs);

    Ok(Box::pin(async move {
        while let Some((topic, msg)) = incoming.next().await {
            let handlers =
                ctx.node.registry.read().unwrap().events.get(&topic).cloned().unwrap_or_default();
            for handler in handlers {
                let ctx = ctx.clone();
                let payload = msg.payload.clone();
                let label = format!("{}/{topic}", ctx.name());
                tokio::spawn(async move {
                    match handler(ctx, payload).await {
                        JobOutcome::Done => {}
                        JobOutcome::Retry(e) | JobOutcome::Drop(e) => {
                            failed(&label, format_args!("event failed: {e}"), Severity::Error)
                        }
                    }
                });
            }
        }
        Ok(())
    }))
}

/// 全ハンドラを実行して結果に応じて ack する
async fn process(msg: jetstream::Message, handlers: Vec<JobHandler>, ctx: Ctx, label: String) {
    let mut outcome = JobOutcome::Done;
    if handlers.is_empty() {
        outcome = JobOutcome::Drop(format!("no handler: {label}"));
    }
    for handler in handlers {
        match handler(ctx.clone(), msg.payload.clone()).await {
            JobOutcome::Done => {}
            other => outcome = other,
        }
    }
    let ack = match outcome {
        JobOutcome::Done => msg.ack().await,
        JobOutcome::Retry(e) => {
            failed(&label, format_args!("failed, will retry: {e}"), Severity::Warning);
            msg.ack_with(AckKind::Nak(Some(RETRY_DELAY))).await
        }
        JobOutcome::Drop(e) => {
            failed(&label, format_args!("dropped: {e}"), Severity::Error);
            msg.ack_with(AckKind::Term).await
        }
    };
    if let Err(e) = ack {
        failed(&label, format_args!("ack failed: {e}"), Severity::Warning);
    }
}

async fn job_stream(js: &jetstream::Context, prefix: &str) -> anyhow::Result<stream::Stream> {
    let name = format!("{prefix}_stream");
    js.get_or_create_stream(stream::Config {
        name: name.clone(),
        subjects: vec![format!("{prefix}_job.>")],
        // ack されたら消える = 誰か1人が処理するまで残るキュー
        retention: RetentionPolicy::WorkQueue,
        storage: StorageType::File,
        max_age: Duration::from_secs(7 * 24 * 3600),
        duplicate_window: Duration::from_secs(120),
        ..Default::default()
    })
    .await
    .map_err(|e| anyhow::anyhow!("create stream {name}: {e}"))
}

async fn durable_event_stream(
    js: &jetstream::Context,
    prefix: &str,
) -> anyhow::Result<stream::Stream> {
    let name = format!("{prefix}_event_stream");
    js.get_or_create_stream(stream::Config {
        name: name.clone(),
        subjects: vec![format!("{prefix}_devent.>")],
        // その topic を購読している全サービスが ack するまで残る
        retention: RetentionPolicy::Interest,
        storage: StorageType::File,
        max_age: Duration::from_secs(7 * 24 * 3600),
        duplicate_window: Duration::from_secs(120),
        ..Default::default()
    })
    .await
    .map_err(|e| anyhow::anyhow!("create stream {name}: {e}"))
}

async fn job_loop(client: Client, prefix: &str, ctx: Ctx) -> anyhow::Result<Loop> {
    let name = ctx.name().to_string();
    let ordered = ctx.node.ordered.load(Ordering::Relaxed);
    let base = format!("{prefix}_job.{name}.");
    let js = jetstream::new(client);
    let consumer: jetstream::consumer::PullConsumer = job_stream(&js, prefix)
        .await?
        .create_consumer(pull::Config {
            durable_name: Some(name.clone()),
            filter_subject: format!("{base}>"),
            ack_policy: AckPolicy::Explicit,
            ack_wait: Duration::from_secs(60),
            max_deliver: MAX_DELIVER.into(),
            // 1件ずつなら、再配送を含めて順番が保たれる
            max_ack_pending: if ordered { 1 } else { 1000 },
            ..Default::default()
        })
        .await
        .map_err(|e| anyhow::anyhow!("create job consumer {name}: {e}"))?;
    let mut messages = consumer
        .messages()
        .await
        .map_err(|e| anyhow::anyhow!("consume jobs {name}: {e}"))?;

    Ok(Box::pin(async move {
        while let Some(msg) = messages.next().await {
            let msg = match msg {
                Ok(m) => m,
                Err(e) => {
                    tracing::warn!("[{name}] job stream error: {e}");
                    continue;
                }
            };
            let Some(op) = msg.subject.as_str().strip_prefix(base.as_str()) else { continue };
            let handlers =
                ctx.node.registry.read().unwrap().jobs.get(op).cloned().into_iter().collect();
            let label = format!("{name}.{op}");
            let work = process(msg, handlers, ctx.clone(), label);
            if ordered {
                work.await;
            } else {
                tokio::spawn(work);
            }
        }
        Ok(())
    }))
}

async fn durable_loop(
    client: Client,
    prefix: &str,
    ctx: Ctx,
    topics: Vec<String>,
) -> anyhow::Result<Loop> {
    let name = ctx.name().to_string();
    let base = format!("{prefix}_devent.");
    let js = jetstream::new(client);
    // サービスごとに1つの consumer。「なければ作成、あれば更新」なので topic を増やせる。
    let consumer: jetstream::consumer::PullConsumer = durable_event_stream(&js, prefix)
        .await?
        .create_consumer(pull::Config {
            durable_name: Some(name.clone()),
            filter_subjects: topics.iter().map(|t| format!("{base}{t}")).collect(),
            ack_policy: AckPolicy::Explicit,
            ack_wait: Duration::from_secs(60),
            max_deliver: MAX_DELIVER.into(),
            ..Default::default()
        })
        .await
        .map_err(|e| anyhow::anyhow!("create event consumer {name}: {e}"))?;
    let mut messages = consumer
        .messages()
        .await
        .map_err(|e| anyhow::anyhow!("consume events {name}: {e}"))?;

    Ok(Box::pin(async move {
        while let Some(msg) = messages.next().await {
            let msg = match msg {
                Ok(m) => m,
                Err(e) => {
                    tracing::warn!("[{name}] event stream error: {e}");
                    continue;
                }
            };
            let Some(topic) = msg.subject.as_str().strip_prefix(base.as_str()) else { continue };
            let handlers =
                ctx.node.registry.read().unwrap().durable.get(topic).cloned().unwrap_or_default();
            let label = format!("{name}/{topic}");
            tokio::spawn(process(msg, handlers, ctx.clone(), label));
        }
        Ok(())
    }))
}
