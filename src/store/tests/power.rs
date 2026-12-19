//! The victim process mirrors only sync-complete payloads. Directory
//! entries for freshly allocated logs can survive as zero-filled files.
//! SIGKILL alone would leave dirty pages in the kernel's page cache.
use super::*;
use crate::{
    inner::{Inner, Receiver},
    wire::*,
};
use std::{
    io::{BufRead, BufReader, Write as _},
    path::PathBuf,
    process::{Command, Stdio},
};
use tokio::sync::mpsc;

fn image() -> Option<PathBuf> {
    std::env::var_os("OL_POWER_CHILD").map(PathBuf::from)
}

pub(in crate::store) fn durable(path: &Path) {
    if let Some(root) = image() {
        fs::copy(path, root.join(path.file_name().unwrap())).unwrap();
    }
}

pub(in crate::store) fn sync_removals(root: &Path) {
    if let Some(image) = image() {
        for file in fs::read_dir(image).unwrap() {
            let file = file.unwrap();
            if !root.join(file.file_name()).exists() {
                fs::remove_file(file.path()).unwrap();
            }
        }
    }
}

pub(in crate::store) fn cut(point: &str) {
    if std::env::var("OL_POWER_AT").as_deref() != Ok(point) {
        return;
    }
    let root = image().unwrap();
    if !root.join("index.0").exists() {
        return;
    }
    for file in fs::read_dir(root.parent().unwrap().join("live")).unwrap() {
        let file = file.unwrap();
        let path = root.join(file.file_name());
        if !path.exists() && file.path().extension().is_some_and(|e| e == "log") {
            File::create(path)
                .unwrap()
                .set_len(file.metadata().unwrap().len())
                .unwrap();
        }
    }
    println!("cut={point}");
    io::stdout().flush().unwrap();
    loop {
        std::thread::park();
    }
}

fn fixture(root: &Path) {
    let store = simulated(root, 0);
    let body = vec![42; 8192];
    let old = save(&store, 1, &body);
    let peer = save(&store, 2, &body);
    at(&store, 3000);
    let a = child(&store, &old, b"a", true);
    let b = child(&store, &old, b"b", false);
    at(&store, 3350);
    expect(&store, &peer, &body);
    assert_eq!(store.best(&old).unwrap()[..32], b.hash);
    assert_eq!(store.read(1, a.hash).unwrap().len(), 8193);
    store.checkpoint().unwrap();
    store.checkpoint().unwrap();
    at(&store, 3900);
    store.checkpoint().unwrap();
    panic!("missed crash point")
}

async fn verify(root: &Path, seq: u64) {
    let store = simulated(root, 3900);
    let found = store.log.lock().unwrap().recover(store.volume).unwrap();
    assert_eq!(found, seq);
    *store.sequence.lock().unwrap() = found;
    while store.needs_cleanup().unwrap() {
        store.checkpoint_startup().unwrap();
    }
    let body = vec![42; 8192];
    let old = open(1, &body);
    let a = [body.as_slice(), b"a"].concat();
    let b = [body.as_slice(), b"b"].concat();
    assert_eq!(store.read(1, old.hash).unwrap(), body);
    assert_eq!(store.read(1, open(1, &a).hash).unwrap(), a);
    expect(&store, &open(1, &b), &b);
    expect(&store, &open(2, &body), &body);
    assert!(store.read(2, open(1, &b).hash).is_none());
    assert!(
        !store
            .log
            .lock()
            .unwrap()
            .index
            .points
            .contains_key(&(1, old.hash))
    );
    assert_eq!(store.best(&old).unwrap()[..32], open(1, &b).hash);

    // Exercise the actual gate and HTTP/1 writer. A missing predecessor
    // offers BASE or MISS, a surviving COPY must deliver the precise bytes.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = listener.local_addr().unwrap();
    let (seen, mut requests) = mpsc::channel(2);
    let app = axum::Router::new().fallback(move |input: Bytes| {
        let seen = seen.clone();
        async move {
            seen.send(input).await.unwrap();
            "ok"
        }
    });
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let inner = Arc::new(Inner::with_store(vec![target], store));
    inner
        .ready
        .store(true, std::sync::atomic::Ordering::Release);
    let (tx, mut data) = mpsc::channel(16);
    let (control, mut replies) = mpsc::channel(16);
    let mut rx = Receiver::new(inner, tx, control);
    for (id, expected) in [(1, BASE), (2, MISS), (3, READY)] {
        let mut o = open(1, &b);
        o.target = target.into();
        o.base = Base::Named {
            name: if id == 3 { o.hash } else { [0; 32] },
            replace: false,
            selected: id == 2,
        };
        rx.receive(Frame(OPEN, id, o.encode().unwrap()))
            .await
            .unwrap();
        if id == 3 {
            let mut op = vec![1, 0, 0, 0, 0];
            op.extend_from_slice(&(b.len() as u32).to_le_bytes());
            rx.receive(Frame(BODY, id, op.into())).await.unwrap();
            rx.receive(Frame::control(END, id, &[])).await.unwrap();
        }
        let Frame(tag, i, bytes) = replies.recv().await.unwrap();
        assert_eq!((tag, i), (expected, id));
        if tag == BASE {
            assert_eq!(bytes[..32], o.hash);
        }
    }
    assert_eq!(requests.recv().await.unwrap(), b);
    while let Some(Frame(tag, _, bytes)) = data.recv().await {
        if tag == CLOSE {
            assert_eq!(&bytes[..], &[OK]);
            break;
        }
    }
    assert!(requests.try_recv().is_err());
    server.abort();
}

#[tokio::test]
async fn power_loss() {
    if let Some(root) = image() {
        fixture(&root.parent().unwrap().join("live"));
        return;
    }
    for point in ["before", "moved", "checkpointed", "unlinked"] {
        let scratch = Temp::new();
        let live = scratch.0.join("live");
        let image = scratch.0.join("synced");
        fs::create_dir(&live).unwrap();
        fs::create_dir(&image).unwrap();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "store::tests::power::power_loss", "--nocapture"])
            .env("OL_POWER_CHILD", &image)
            .env("OL_POWER_AT", point)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let marker = format!("cut={point}");
        let reached = BufReader::new(child.stdout.take().unwrap())
            .lines()
            .any(|s| s.unwrap().ends_with(&marker));
        child.kill().unwrap();
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(child.wait().unwrap().signal(), Some(9));
        assert!(reached);
        let newest = if matches!(point, "before" | "moved") {
            2
        } else {
            3
        };
        assert_eq!(
            image.join(format!("0000-h{}.log", EPOCH + 3900)).exists(),
            point != "unlinked"
        );
        if point == "moved" {
            assert!(fs::read_dir(&live).unwrap().any(|entry| {
                let file = entry.unwrap();
                let path = image.join(file.file_name());
                fs::read(file.path()).unwrap() != fs::read(path).unwrap()
            }));
        }
        for seq in [newest, newest - 1, 0] {
            let copy = Temp::under(&scratch.0);
            for file in fs::read_dir(&image).unwrap() {
                let file = file.unwrap();
                let name = file.file_name();
                if name.to_str().unwrap().starts_with("index.")
                    && (seq == 0
                        || (seq != newest
                            && name.to_str().unwrap() == format!("index.{}", newest % 2)))
                {
                    continue;
                }
                fs::copy(file.path(), copy.0.join(name)).unwrap();
            }
            tokio::time::timeout(std::time::Duration::from_secs(10), verify(&copy.0, seq))
                .await
                .unwrap();
        }
    }
}
