use std::{sync::Arc, time::Duration};

use nekobus::{CallError, LocalBus, Service};
use tokio::sync::mpsc;

#[tokio::test]
async fn call_self_and_other() {
    let bus = LocalBus::new();
    let mut a = Service::on_bus(&bus, "a");
    let mut b = Service::on_bus(&bus, "b");
    a.handle("double", |_, x: u32| async move { Ok(x * 2) });
    b.handle("fail", |_, (): ()| async move { Err::<(), _>(anyhow::anyhow!("boom")) });
    b.handle("slow", |_, (): ()| async move {
        tokio::time::sleep(Duration::from_secs(5)).await;
        Ok(())
    });

    let ctx = a.ctx();
    assert_eq!(ctx.call::<u32>("a", "double", &21u32).await, Ok(42));
    assert!(matches!(ctx.call::<()>("b", "fail", &()).await, Err(CallError::Internal(e)) if e.contains("boom")));
    assert!(matches!(ctx.call::<()>("none", "x", &()).await, Err(CallError::Unreachable(_))));
    let slow = ctx.call_timeout::<()>("b", "slow", &(), Duration::from_millis(20)).await;
    assert!(matches!(slow, Err(CallError::Timeout(_))));
}

#[tokio::test]
async fn events_and_pending_jobs() {
    let bus = LocalBus::new();
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    let mut a = Service::on_bus(&bus, "a");
    let t = tx.clone();
    a.on_event("hi", move |_, s: String| {
        let t = t.clone();
        async move { Ok(t.send(s)?) }
    });
    let ctx = a.ctx();
    ctx.emit("hi", &"event".to_string()).await.unwrap();
    assert_eq!(rx.recv().await.unwrap(), "event");

    // 受け手がいない間に送ったジョブは、後から載せた受け手に順番どおり届く
    for i in 0..20 {
        ctx.send("b", "job", &i.to_string()).await.unwrap();
    }
    let mut b = Service::on_bus(&bus, "b");
    let t = Arc::new(tx);
    b.ordered_jobs().handle_job("job", move |_, s: String| {
        let t = t.clone();
        async move { Ok(t.send(s)?) }
    });
    let running = tokio::spawn(b.run());
    for i in 0..20 {
        assert_eq!(rx.recv().await.unwrap(), i.to_string());
    }
    running.abort();
}

/// `run` の直前の登録も、受信に間に合う。
#[tokio::test]
async fn before_run() {
    let mut service = Service::local("late");
    service.before_run(|s| {
        s.handle("double", |_, x: u32| async move { Ok(x * 2) });
    });
    let (tx, rx) = tokio::sync::oneshot::channel();
    service.spawn(|ctx| async move {
        let _ = tx.send(ctx.call::<u32>("late", "double", &4u32).await?);
        Ok(())
    });
    tokio::spawn(service.run());
    assert_eq!(rx.await.unwrap(), 8);
}
