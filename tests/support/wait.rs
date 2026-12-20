//! Bound every wait on another task so a broken invariant fails at its stage.
//! Under paused time the deadline is virtual and a hang fails at once.
use std::{
    future::Future,
    io::BufRead,
    pin::Pin,
    sync::{Arc, Condvar, Mutex, OnceLock, mpsc::RecvTimeoutError},
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};

/// Longer than any healthy wait in the suite, shorter than a hang.
pub const WAIT: Duration = Duration::from_secs(10);

/// Await `future` for at most [`WAIT`], naming `stage` on a miss.
/// Test-only: the futures are awaited in place, never spawned.
#[allow(async_fn_in_trait)]
pub trait Within: IntoFuture + Sized {
    async fn within(self, stage: &str) -> Self::Output {
        self.within_for(WAIT, stage).await
    }
    async fn within_for(self, limit: Duration, stage: &str) -> Self::Output {
        // Paused time stops while a spawn_blocking task runs, so a stuck
        // blocking task would also stop the virtual deadline: watch real
        // time too.
        tokio::select! {
            biased;
            output = self.into_future() => output,
            _ = tokio::time::sleep(limit) => panic!("timed out after {limit:?} waiting for {stage}"),
            _ = RealTime::after(limit.max(WAIT)) => {
                panic!("timed out after {:?} of real time waiting for {stage}", limit.max(WAIT))
            }
        }
    }
}
impl<F: IntoFuture> Within for F {}

/// A real-time deadline, woken by one watchdog thread per test process.
struct RealTime(Arc<Slot>, bool);
struct Slot {
    at: Instant,
    waker: Mutex<Option<Waker>>,
}
#[derive(Default)]
struct Slots {
    pending: Vec<Arc<Slot>>,
    next: Option<Instant>,
}

impl RealTime {
    fn after(limit: Duration) -> Self {
        let at = Instant::now() + limit;
        let waker = Mutex::new(None);
        Self(Arc::new(Slot { at, waker }), false)
    }
}

impl Future for RealTime {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context) -> Poll<()> {
        if Instant::now() >= self.0.at {
            return Poll::Ready(());
        }
        *self.0.waker.lock().unwrap() = Some(cx.waker().clone());
        if !self.1 {
            self.1 = true;
            let (slots, changed) = watchdog();
            let mut slots = slots.lock().unwrap();
            slots.pending.push(self.0.clone());
            // Deadlines mostly arrive in order: wake the watchdog only
            // for an earlier one, so it scans once per expiry.
            if slots.next.is_none_or(|next| self.0.at < next) {
                changed.notify_one();
            }
        }
        Poll::Pending
    }
}

impl Drop for RealTime {
    fn drop(&mut self) {
        self.0.waker.lock().unwrap().take();
    }
}

fn watchdog() -> &'static (Mutex<Slots>, Condvar) {
    static WATCHDOG: OnceLock<(Mutex<Slots>, Condvar)> = OnceLock::new();
    WATCHDOG.get_or_init(|| {
        std::thread::spawn(|| {
            let (slots, changed) = watchdog();
            let mut slots = slots.lock().unwrap();
            loop {
                let now = Instant::now();
                slots.pending.retain(|slot| {
                    let due = slot.at <= now;
                    if due && let Some(waker) = slot.waker.lock().unwrap().take() {
                        waker.wake();
                    }
                    !due
                });
                slots.next = slots.pending.iter().map(|slot| slot.at).min();
                slots = match slots.next {
                    Some(at) => changed.wait_timeout(slots, at - now).unwrap().0,
                    None => changed.wait(slots).unwrap(),
                };
            }
        });
        Default::default()
    })
}

/// Yield while `busy` holds, failing after [`WAIT`] with `state`.
/// Polls by yielding first so a healthy run keeps its scheduling,
/// then by sleeping so paused time can reach the deadline.
pub async fn wait_while(state: &str, mut busy: impl FnMut() -> bool) {
    async {
        let mut spins = 0;
        while busy() {
            if spins < 1000 {
                spins += 1;
                tokio::task::yield_now().await;
            } else {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    }
    .within(&format!("{state} to end"))
    .await
}

/// Lines of a child's output, read on a thread and taken with a deadline.
pub struct Lines(std::sync::mpsc::Receiver<String>);

impl Lines {
    /// Forward every line to `check` on the reader thread, then queue it.
    pub fn new(
        output: impl std::io::Read + Send + 'static,
        check: impl Fn(&str) + Send + 'static,
    ) -> Self {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for line in std::io::BufReader::new(output).lines() {
                let line = line.unwrap();
                check(&line);
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        Self(rx)
    }

    /// The next line, failing after [`WAIT`] with `stage`.
    pub fn next(&self, stage: &str) -> String {
        match self.0.recv_timeout(WAIT) {
            Ok(line) => line,
            Err(RecvTimeoutError::Timeout) => {
                panic!("timed out after {:?} waiting for {stage}", WAIT)
            }
            Err(RecvTimeoutError::Disconnected) => panic!("output closed before {stage}"),
        }
    }

    /// All remaining output of a child that has exited.
    #[allow(dead_code)]
    pub fn collect(self) -> String {
        let mut lines = Vec::new();
        loop {
            match self.0.recv_timeout(WAIT) {
                Ok(line) => lines.push(line),
                Err(RecvTimeoutError::Disconnected) => return lines.join("\n"),
                Err(RecvTimeoutError::Timeout) => panic!("timeout waiting for end of stderr"),
            }
        }
    }

    /// The first line that contains `text`.
    pub fn find(&self, text: &str) -> String {
        loop {
            let line = self.next(text);
            if line.contains(text) {
                return line;
            }
        }
    }
}
