use std::{sync::Arc, time::Duration};

use crate::codec;
use bytes::Bytes;
use serde::{Serialize, de::DeserializeOwned};

use crate::{CallError, LocalBus, Report, SERVICE_REPORT, Severity, node::Node};

pub(crate) const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone)]
pub(crate) enum Transport {
    Local(LocalBus),
    #[cfg(feature = "nats")]
    Nats { client: async_nats::Client, prefix: Arc<str> },
}

/// 送受信の窓口。ハンドラの第1引数として渡され、clone して持ち回れる。
#[derive(Clone)]
pub struct Ctx {
    pub(crate) node: Arc<Node>,
    pub(crate) transport: Transport,
}

pub(crate) fn encode(value: &impl Serialize) -> Result<Bytes, CallError> {
    codec::to_vec(value)
        .map(Bytes::from)
        .map_err(|e| CallError::Codec(e.to_string()))
}

pub(crate) fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, CallError> {
    codec::from_slice(bytes).map_err(|e| CallError::Codec(e.to_string()))
}

impl Ctx {
    /// このプロセスのサービス名。
    pub fn name(&self) -> &str {
        &self.node.name
    }

    pub async fn call<Resp: DeserializeOwned>(
        &self,
        service: &str,
        op: &str,
        req: &impl Serialize,
    ) -> Result<Resp, CallError> {
        self.call_timeout(service, op, req, DEFAULT_TIMEOUT).await
    }

    pub async fn call_timeout<Resp: DeserializeOwned>(
        &self,
        service: &str,
        op: &str,
        req: &impl Serialize,
        timeout: Duration,
    ) -> Result<Resp, CallError> {
        let payload = encode(req)?;
        // 自分宛ては通信路を通さない(起動前でも呼べる)
        if service == self.node.name {
            let bytes = self.node.call_local(self.clone(), op, payload, timeout).await?;
            return decode(&bytes);
        }
        match &self.transport {
            Transport::Local(bus) => {
                let node = bus
                    .node(service)
                    .ok_or_else(|| CallError::Unreachable(format!("{service}.{op}")))?;
                let ctx = Ctx { node: node.clone(), transport: self.transport.clone() };
                decode(&node.call_local(ctx, op, payload, timeout).await?)
            }
            #[cfg(feature = "nats")]
            Transport::Nats { client, prefix } => {
                decode(&crate::nats::call(client, prefix, service, op, payload, timeout).await?)
            }
        }
    }

    /// 永続ジョブ。NATS では保存を確認してから返る。
    pub async fn send(&self, service: &str, op: &str, req: &impl Serialize) -> Result<(), CallError> {
        let payload = encode(req)?;
        match &self.transport {
            Transport::Local(bus) => {
                let mut pending = bus.0.pending.lock().unwrap();
                let target = bus.node(service);
                let handler = target
                    .as_ref()
                    .and_then(|n| n.registry.read().unwrap().jobs.get(op).cloned());
                match (target, handler) {
                    (Some(node), Some(handler)) => {
                        let ctx = Ctx { node: node.clone(), transport: self.transport.clone() };
                        node.run_local_job(ctx, handler, payload, format!("{service}.{op}"));
                    }
                    _ => pending
                        .entry((service.to_string(), op.to_string()))
                        .or_default()
                        .push(payload),
                }
                Ok(())
            }
            #[cfg(feature = "nats")]
            Transport::Nats { client, prefix } => crate::nats::send(client, prefix, service, op, payload).await,
        }
    }

    /// イベント。今動いている全サービスに届く(保存されない)。
    pub async fn emit(&self, topic: &str, value: &impl Serialize) -> Result<(), CallError> {
        let payload = encode(value)?;
        match &self.transport {
            Transport::Local(bus) => {
                self.emit_local(bus, topic, payload, false);
                Ok(())
            }
            #[cfg(feature = "nats")]
            Transport::Nats { client, prefix } => crate::nats::emit(client, prefix, topic, payload).await,
        }
    }

    /// 永続イベント。NATS では落ちているサービスにも起動後に届く。
    pub async fn emit_durable(&self, topic: &str, value: &impl Serialize) -> Result<(), CallError> {
        let payload = encode(value)?;
        match &self.transport {
            Transport::Local(bus) => {
                self.emit_local(bus, topic, payload, true);
                Ok(())
            }
            #[cfg(feature = "nats")]
            Transport::Nats { client, prefix } => crate::nats::emit_durable(client, prefix, topic, payload).await,
        }
    }

    /// 警告やエラーではないことを、管理者に伝える。警告とエラーは `tracing::warn!` と `tracing::error!` を使う。
    pub async fn notify(&self, text: impl Into<String>) -> Result<(), CallError> {
        self.emit_durable(SERVICE_REPORT, &Report::new(self, Severity::Info, text.into(), 0)).await
    }

    fn emit_local(&self, bus: &LocalBus, topic: &str, payload: Bytes, durable: bool) {
        for node in bus.nodes() {
            let handlers = {
                let registry = node.registry.read().unwrap();
                let table = if durable { &registry.durable } else { &registry.events };
                table.get(topic).cloned().unwrap_or_default()
            };
            for handler in handlers {
                let ctx = Ctx { node: node.clone(), transport: self.transport.clone() };
                let label = format!("{}/{topic}", node.name);
                let payload = payload.clone();
                if durable {
                    node.run_local_job(ctx, handler, payload, label);
                } else {
                    tokio::spawn(async move {
                        use crate::node::JobOutcome::{Done, Drop, Retry};
                        match handler(ctx, payload).await {
                            Done => {}
                            Retry(e) | Drop(e) => {
                                crate::report::failed(&label, format_args!("event failed: {e}"), Severity::Error)
                            },
                        }
                    });
                }
            }
        }
    }
}
