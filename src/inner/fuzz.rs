//! WAN frames into a fresh worker receiver with a fresh store, so a crash
//! reproduces from its input alone. Uploads within one input share the store.
use super::*;

pub(crate) fn receive(data: &[u8]) {
    let root = crate::fuzz::scratch();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    runtime.block_on(async {
        let store = crate::store::fuzz::small(&root).unwrap();
        // The vectors' allowed target; dials go to a closed port instead.
        let target = "127.0.0.1:8123".parse().unwrap();
        let mut inner = Inner::configured(vec![target], store, worker::write_timeout());
        inner.upstream.dial = Some("127.0.0.1:9".parse().unwrap());
        inner.ready.store(true, Ordering::Release);
        let inner = &Arc::new(inner);
        let (data_tx, mut data_rx) = mpsc::channel(64);
        let (control_tx, mut control_rx) = mpsc::channel(64);
        tokio::spawn(async move { while data_rx.recv().await.is_some() {} });
        tokio::spawn(async move { while control_rx.recv().await.is_some() {} });
        let mut receiver = Receiver::new(inner.clone(), data_tx, control_tx);
        let mut frames = Frames::default();
        frames.push(data);
        while let Ok(Some(frame)) = frames.next() {
            // Virtual time: a deadline here is a hang, not a refusal.
            match tokio::time::timeout(Duration::from_secs(600), receiver.receive(frame)).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => break,
                Err(_) => panic!("inner receive hung"),
            }
        }
        receiver.abort_uploads();
        inner.writes.close();
        tokio::time::timeout(Duration::from_secs(600), inner.writes.wait())
            .await
            .expect("inner writes hung after abort");
    });
    drop(runtime);
    // run.sh removes the whole scratch directory if a late writer remains.
    let _ = std::fs::remove_dir_all(&root);
}
