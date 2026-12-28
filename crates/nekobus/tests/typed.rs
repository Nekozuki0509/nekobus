//! 型に宛先を結びつけた書き方。NATS での確認は `NEKOBUS_TEST_NATS` があるときだけ動く。

use std::time::Duration;

use nekobus::{Ctx, Event, Job, LocalBus, Rpc, Service, ServiceName};
use serde::{Deserialize, Serialize};
use tokio::{sync::mpsc, time::timeout};

enum Name {
    A,
    B,
}

impl ServiceName for Name {
    fn name(&self) -> &'static str {
        match self {
            Self::A => "typed_a",
            Self::B => "typed_b",
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Double(u32);
impl Rpc for Double {
    const SERVICE: &'static dyn ServiceName = &Name::B;
    const OP: &'static str = "double";
    type Res = u32;
}

#[derive(Serialize, Deserialize)]
struct Work(String);
impl Job for Work {
    const SERVICE: &'static dyn ServiceName = &Name::B;
    const OP: &'static str = "work";
}

#[derive(Serialize, Deserialize)]
struct Plain(String);
impl Event for Plain {
    const TOPIC: &'static str = "typed_b.plain";
}

#[derive(Serialize, Deserialize)]
struct Kept(String);
impl Event for Kept {
    const TOPIC: &'static str = "typed_b.kept";
    const DURABLE: bool = true;
}

async fn check(ctx: Ctx, mut b: Service) {
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    let (t1, t2, t3) = (tx.clone(), tx.clone(), tx);
    b.serve(|_, Double(x)| async move { Ok(x * 2) });
    b.serve_job(move |_, Work(s)| {
        let t = t1.clone();
        async move { Ok(t.send(s)?) }
    });
    b.subscribe(move |_, Plain(s)| {
        let t = t2.clone();
        async move { Ok(t.send(s)?) }
    });
    b.subscribe(move |_, Kept(s)| {
        let t = t3.clone();
        async move { Ok(t.send(s)?) }
    });
    let (ready, started) = tokio::sync::oneshot::channel();
    b.spawn(|_| async move {
        let _ = ready.send(());
        Ok(())
    });
    let running = tokio::spawn(b.run());
    timeout(Duration::from_secs(10), started)
        .await
        .unwrap()
        .unwrap();

    // future が Send で、別のタスクから使えることも確かめる
    tokio::spawn(async move {
        assert_eq!(ctx.request(&Double(21)).await, Ok(42));
        // 同じ通信路なので、文字列での指定とも混ぜられる
        assert_eq!(ctx.call::<u32>("typed_b", "double", &4u32).await, Ok(8));
        ctx.submit(&Work("job".into())).await.unwrap();
        ctx.publish(&Plain("plain".into())).await.unwrap();
        ctx.publish(&Kept("kept".into())).await.unwrap();
    })
    .await
    .unwrap();

    let mut got = Vec::new();
    for _ in 0..3 {
        got.push(
            timeout(Duration::from_secs(10), rx.recv())
                .await
                .unwrap()
                .unwrap(),
        );
    }
    got.sort();
    assert_eq!(got, ["job", "kept", "plain"]);
    running.abort();
}

#[tokio::test]
async fn local() {
    let bus = LocalBus::new();
    let a = Service::on_bus(&bus, Name::A.name());
    check(a.ctx(), Service::on_bus(&bus, Name::B.name())).await;
}

#[cfg(feature = "nats")]
#[tokio::test]
async fn over_nats() {
    let Ok(url) = std::env::var("NEKOBUS_TEST_NATS") else {
        return;
    };
    let a = Service::nats("test", Name::A.name(), &url).await.unwrap();
    check(a.ctx(), Service::nats("test", Name::B.name(), &url).await.unwrap()).await;
}

#[test]
#[should_panic(expected = "typed_b.double is not for typed_a")]
fn wrong_service() {
    Service::local(Name::A.name()).serve(|_, Double(x)| async move { Ok(x) });
}
