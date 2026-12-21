//! Plan and drive one upload, including BASE, MISS and STORED. Connection owns h2 and demultiplexing.
use super::{
    Attempt, Because, Cause, Charge, Connection, Delivery, Head, Memory, Meter, Shared, StreamMeter,
};
use crate::{
    Body, Volume,
    budget::Held,
    dedup::{Base, MAX_PARTS, Name, Part, Parts, Plan, Points, point_count, read_parts},
    ensure, invalid, now,
    queue::UPLOAD_BLOCK,
    reason::{Outcome, Reason},
    stream_body,
    upload::{self, Backing, Encoder, Upload},
    wire::*,
};
use bytes::Bytes;
use std::{
    io,
    sync::{Arc, atomic::Ordering::Relaxed},
};
use tokio::{
    sync::{mpsc, oneshot},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

struct Pending {
    open: Open,
    parts: Parts,
    // The caller's existing retry charge travels with the source, even
    // while finishing a cancelled upload or a blocking compression job.
    source: Arc<Backing>,
    // Metadata credit until release, within the tenant's share (uplink.md §8).
    _metadata: Arc<Held>,
}

struct Hint {
    tenant: i64,
    hash: Name,
    points: Points,
    parts: Parts,
    replaced: Option<Name>,
}

impl Pending {
    fn hint(&self) -> Hint {
        Hint {
            tenant: self.open.tenant,
            hash: self.open.hash,
            points: self.open.points.clone(),
            parts: self.parts.clone(),
            replaced: self.open.base.replaced(),
        }
    }
}

// READY and HEADERS both end the resend window. STORED may arrive
// on either side of that boundary, including an empty acknowledgement.
enum UploadState {
    Resend(Pending),
    StoredEarly(Pending),
    Released(Hint, Arc<Held>),
    Complete,
}

impl UploadState {
    fn resend(&self) -> Option<&Pending> {
        match self {
            Self::Resend(p) | Self::StoredEarly(p) => Some(p),
            _ => None,
        }
    }

    fn release(self) -> Self {
        match self {
            Self::Resend(p) => Self::Released(p.hint(), p._metadata),
            Self::StoredEarly(_) => Self::Complete,
            other => other,
        }
    }

    fn stored(self, data: &[u8], shared: &Shared, volume: Volume) -> io::Result<Self> {
        let (hint, _metadata, next) = match self {
            Self::Resend(p) => (p.hint(), None, Self::StoredEarly(p)),
            Self::Released(hint, permit) => (hint, Some(permit), Self::Complete),
            _ => return Err(invalid("unexpected STORED")),
        };
        if !data.is_empty() {
            ensure(data == hint.hash, "STORED digest mismatch")?;
            let mut hints = shared.hints.lock().unwrap();
            if hints.volume == volume {
                let evicted = hints.stored(
                    hint.tenant,
                    hint.hash,
                    hint.points,
                    hint.parts,
                    hint.replaced,
                    now,
                );
                shared.stats.hint_evictions.fetch_add(evicted, Relaxed);
            }
        }
        Ok(next)
    }
}

// Each quoted value contributes glue and at least 64 bytes. Long values
// and the fixed tail cut less often. Include both the Vec and Arc during
// conversion, scatter lookahead, prefix checkpoints and hash state.
// The most parts a body of `size` bytes can scan to.
fn max_parts(size: usize) -> usize {
    MAX_PARTS.min(2 + size / 32)
}

fn scan_bytes(size: usize, positional: bool) -> usize {
    let window = if positional {
        size.min(upload::WINDOW) + upload::check_bytes(size)
    } else {
        0
    };
    (16 << 10) + 4 * max_parts(size) * size_of::<Part>() + 64 * point_count(size) + window
}

// The caller owns the source and any scatter table. The relay retains
// only one handle, the request head, checkpoints and parts.
fn metadata_bytes(head: usize, fields: usize, size: usize, checks: usize, parts: usize) -> usize {
    1024 + head + 192 * fields + 8 * point_count(size) + checks + parts * size_of::<Part>()
}

const HEAD: usize = 64 << 10;
const FIELDS: usize = 128;

// The largest body whose charges fit the pools on their own, whatever its
// content: as many parts as its size allows, a full head, positional reads
// (uplink.md §8: encoding no longer depends on the body size).
pub(super) fn largest_body(limits: Memory) -> usize {
    let fits = |size: usize| {
        let worst = metadata_bytes(
            HEAD,
            FIELDS,
            size,
            upload::check_bytes(size),
            max_parts(size),
        );
        worst <= limits.metadata && scan_bytes(size, true) <= limits.work
    };
    let (mut low, mut high) = (0, crate::dedup::MAX_BODY);
    if fits(high) {
        return high;
    }
    while low < high {
        let mid = low + (high - low).div_ceil(2);
        if fits(mid) { low = mid } else { high = mid - 1 }
    }
    low
}

fn prepare(
    method: http::Method,
    mut a: Attempt,
    attempt: u64,
    size: usize,
    hold: Arc<dyn Send + Sync>,
    shared: &Shared,
    limits: Memory,
) -> Result<Pending, Cause> {
    a.headers.retain(|name, _| {
        !matches!(
            name.as_str(),
            "content-length"
                | "host"
                | "expect"
                | "transfer-encoding"
                | "connection"
                | "upgrade"
                | "te"
        )
    });
    let mut open = Open {
        method,
        tenant: a.tenant,
        attempt,
        session: a.session,
        target: a.target,
        path: a.path,
        size,
        hash: [0; 32],
        headers: a.headers,
        base: Base::None,
        points: Points::default(),
    };
    let head = open.encoded_len().because(Reason::RelayBodyLimit)?;
    let (hash, points, parts, checks) =
        upload::scan_source(&*a.body, size).because(Reason::RelaySource)?;
    open.hash = hash;
    open.points = points;
    let cost = metadata_bytes(
        head,
        open.headers.capacity(),
        size,
        size_of_val(&*checks),
        parts.len(),
    );
    // One holding, so a tenant that holds nothing takes even the largest
    // body's metadata whenever the pool has room (budget::Room).
    let budget = &shared.budget;
    let metadata = budget
        .describing
        .try_take(&budget.metadata, limits.metadata, a.tenant, cost)
        .because(Reason::RelayMetadata)?;
    let metadata = Arc::new(metadata);
    Ok(Pending {
        open,
        parts,
        source: Arc::new(Backing {
            body: a.body,
            checks,
            guard: Arc::new((hold, metadata.clone())),
        }),
        _metadata: metadata,
    })
}

enum Input {
    Initial(http::Method, Attempt, Arc<dyn Send + Sync>, Charge),
    Replay(Pending, Choice),
}

enum Choice {
    Local,
    Suggested(Bytes),
    Whole,
}
enum Prepared {
    Small(Upload, Encoding),
    Large(Plan, u32, Charge),
}

// HashMap buckets (including slack), seen flags, borrowed/decoded
// candidate, op vector and its growth. Keep only ops while awaiting ADMIT.
fn prepare_upload(
    mut pending: Pending,
    choice: Choice,
    id: u64,
    shared: &Shared,
    limits: Memory,
) -> Result<(Pending, Prepared), Cause> {
    let open = &mut pending.open;
    let mut work = shared
        .budget
        .work
        .take(limits.work, 4096 + 32 * pending.parts.len())
        .because(Reason::RelayWork)?;
    let mut reserve_base = |count| {
        work.grow(limits.work, 160 * count)
            .because(Reason::RelayWork)
    };
    let plan = match choice {
        Choice::Local => {
            let candidate = {
                let mut hints = shared.hints.lock().unwrap();
                let candidate = hints.best(open.tenant, &open.points, now());
                if let Some((_, parts)) = &candidate {
                    reserve_base(parts.len())?;
                }
                candidate
            };
            Plan::choose(open.hash, &pending.parts, candidate, false)
        }
        Choice::Suggested(data) => {
            let candidate = if data.is_empty() {
                None
            } else {
                let name = *data
                    .first_chunk()
                    .ok_or_else(|| invalid("truncated BASE name"))
                    .because(Reason::RelayProtocol)?;
                reserve_base((data.len() - 32) / 12)?;
                Some((
                    name,
                    read_parts(&data[32..]).because(Reason::RelayProtocol)?,
                ))
            };
            Plan::choose(open.hash, &pending.parts, candidate, true)
        }
        Choice::Whole => Plan::literal(open.size),
    };
    open.base = plan.base;
    let source = &pending.source;
    let bound = upload::bound(open, source.slices(), &plan).because(Reason::RelayBodyLimit)?;
    work.shrink(2048 + plan.ops.capacity() * size_of::<crate::dedup::Op>());
    if plan.base != Base::Ask && bound as usize > DIRECT_UPLOAD {
        return Ok((pending, Prepared::Large(plan, bound, work)));
    }
    let permit = encoding_credit(shared, limits, &pending, &plan, Some(bound), work)?;
    let upload = Upload::direct(id, &pending.open, source.clone(), plan).map_err(encode_error)?;
    Ok((pending, Prepared::Small(upload, permit)))
}

fn encode_error(error: io::Error) -> Cause {
    if error.get_ref().is_some_and(|e| e.is::<upload::ReadError>()) {
        Cause::new(Reason::RelaySource)
    } else {
        Cause {
            reason: Reason::RelayInternal,
            detail: crate::context(&error, "upload encoding failed"),
        }
    }
}

pub(super) struct Encoding {
    pub(super) _wire: Option<crate::budget::Held>,
    pub(super) work: Charge,
}

// Work for one encoder: a compressed literal, OPEN staging and one growing
// block (the zstd context is per thread). A small upload also takes its
// whole encoded bound up front, within its tenant's share.
fn encoding_credit(
    shared: &Shared,
    limits: Memory,
    pending: &Pending,
    plan: &Plan,
    bound: Option<u32>,
    mut work: Charge,
) -> Result<Encoding, Cause> {
    let wire = bound
        .map(|bound| {
            shared.budget.encoding.try_take(
                &shared.budget.encoded,
                limits.encoded,
                pending.open.tenant,
                bound as usize + 64,
            )
        })
        .transpose()
        .because(Reason::RelayEncoded)?;
    let scratch = if plan.lit >= 256 {
        256 << 10
    } else {
        128 << 10
    };
    let open = pending.open.encoded_len().because(Reason::RelayBodyLimit)?;
    let window = if plan.base == Base::Ask {
        0
    } else {
        pending.source.scratch(pending.open.size)
    };
    work.grow(limits.work, window + scratch + 4 * open + 2 * UPLOAD_BLOCK)
        .because(Reason::RelayWork)?;
    Ok(Encoding { _wire: wire, work })
}

struct Grant {
    failed: oneshot::Sender<Cause>,
    open: Open,
    source: Arc<Backing>,
    plan: Plan,
    bound: u32,
    permit: Encoding,
    budget: crate::budget::Budget,
    limit: usize,
}

// The same h2 stream carries a compact OPEN, waits for ADMIT on the
// downlink, then carries the real OPEN and upload. Dropping the grant on
// FULL ends the stream without taking encoded credit or starting zstd.
fn reserve_body(
    meter: StreamMeter,
    reserve: Frame,
    grant: oneshot::Receiver<Grant>,
    cancel: CancellationToken,
    stop: CancellationToken,
) -> Body {
    stream_body(async_stream::try_stream! {
        let id = reserve.1;
        let bytes=reserve.bytes();
        if !meter.emit(bytes.len(), false, None) {return}
        meter.first(true);
        yield bytes;
        let Ok(grant) = grant.await else { return };
        let Grant {open,source,plan,bound,permit,budget,limit,failed}=grant;
        // Stream the body: each block holds encoded credit, within the
        // tenant's share, only until h2 has written it (uplink.md §8).
        let blocking = !source.checks.is_empty();
        let (encoded, mut encoder) = Encoder::new(id, &open, source, plan)?;
        let header = Frame::encoded_len(id, 8 + encoded.len());
        let rest = (bound as usize).checked_sub(header).ok_or_else(|| invalid("OPEN exceeds RESERVE"))?;
        let permit = Arc::new(permit.work);
        let first = crate::held_bytes(upload::open_frame(id, rest, 0, &encoded)?, permit.clone());
        if !meter.emit(first.len(),false,None) {return}
        yield first;
        tokio::task::yield_now().await;
        if stop.is_cancelled() {return}
        if cancel.is_cancelled() {
            let bytes=Frame::control(CANCEL,id,&[]).bytes();
            if !meter.emit(bytes.len(),false,None) {return}
            yield bytes;
        }
        loop {
            if stop.is_cancelled() {return}
            // At most one job in flight. Keep work credit even if h2
            // drops the stream while a source read is blocked. A blocking
            // job encodes a batch, an in-memory body one block inline.
            let result = if blocking {
                let held = permit.clone();
                let (budget, tenant, stop) = (budget.clone(), open.tenant, stop.clone());
                let job = tokio::task::spawn_blocking(move || {
                    let result = encode_batch(&mut encoder, &budget, limit, tenant, BATCH, &stop);
                    (encoder, result, held)
                }).await;
                let Ok((next, result, _held)) = job else {
                    let _ = failed.send(Cause::new(Reason::RelayInternal));
                    return
                };
                encoder = next;
                result
            } else {
                encode_batch(&mut encoder, &budget, limit, open.tenant, 0, &stop)
            };
            let Batch { ready, waiting, done, error } = result;
            // Hand over every credited block before waiting for credit:
            // their credit returns only once h2 has written them. A read
            // or encode failure is reported after the blocks before it,
            // as when h2 polled for each block.
            for (block, wire) in ready {
                if stop.is_cancelled() {return}
                if !meter.emit(0,false,Some(&block)) {return}
                yield crate::held_bytes(block.bytes,(wire,permit.clone()));
            }
            if let Some(error) = error {
                let _ = failed.send(encode_error(error));
                return
            }
            if let Some(block) = waiting {
                if stop.is_cancelled() {return}
                let wire = tokio::select! {
                    wire = budget.encoding.take(&budget.encoded, limit, open.tenant, block.bytes.len().min(limit)) => wire,
                    _ = stop.cancelled() => return,
                };
                if !meter.emit(0,false,Some(&block)) {return}
                yield crate::held_bytes(block.bytes,(wire,permit.clone()));
            }
            if done {break}
        }
    })
}

// Encoded bytes one blocking job may hand over: the outer's stream window.
// With h2's send buffer this is what uplink.md §8 counts per upload.
const BATCH: usize = 256 << 10;

// Blocks in source order: those holding their own encoded credit, then at
// most one that found none and must wait for it once the others are out,
// or the failure that ended the batch.
struct Batch {
    ready: Vec<(upload::Block, Held)>,
    waiting: Option<upload::Block>,
    done: bool,
    error: Option<io::Error>,
}

// Encode blocks until `most` bytes hold credit (at least one block), the
// pool or the tenant's share refuses one, END is out or encoding fails.
// Never waits for credit: a waiting block would hold the credited ones
// from h2.
fn encode_batch(
    encoder: &mut Encoder,
    budget: &crate::budget::Budget,
    limit: usize,
    tenant: i64,
    most: usize,
    stop: &CancellationToken,
) -> Batch {
    let mut batch = Batch {
        ready: Vec::new(),
        waiting: None,
        done: false,
        error: None,
    };
    let mut bytes = 0;
    while !stop.is_cancelled() {
        let block = match encoder.next() {
            Ok(Some(block)) => block,
            Ok(None) => {
                batch.done = true;
                break;
            }
            Err(error) => {
                batch.error = Some(error);
                break;
            }
        };
        let n = block.bytes.len();
        match budget
            .encoding
            .try_take(&budget.encoded, limit, tenant, n.min(limit))
        {
            Ok(wire) => batch.ready.push((block, wire)),
            Err(_) => {
                batch.waiting = Some(block);
                break;
            }
        }
        bytes += n;
        if bytes >= most {
            break;
        }
    }
    batch
}

pub(super) fn upload_body(
    meter: StreamMeter,
    id: u64,
    upload: Upload,
    mut permit: Encoding,
    token: CancellationToken,
    stop: Option<CancellationToken>,
) -> Body {
    stream_body(async_stream::try_stream! {
        // Blocks can outlive the producer in h2. Share one reservation
        // with all slices, releasing the codec before the first yield.
        permit.work.shrink(1024 + upload.body.capacity()*size_of::<upload::Block>() + upload.body.len()*96
            + if upload.body.len()==1 {UPLOAD_BLOCK} else {0});
        let permit=Arc::new(permit);
        let stopped = || stop.as_ref().is_some_and(CancellationToken::is_cancelled);
        if stopped() {return}
        if upload.body.len()==1 && upload.open.len()+upload.body[0].bytes.len()<UPLOAD_BLOCK && !token.is_cancelled(){
            // A typical hit fits in one DATA. Do not make the outer
            // wait for a second TLS record to finish that request.
            let bytes=crate::held_bytes([&upload.open[..], &upload.body[0].bytes[..]].concat(),permit);
            if !meter.emit(upload.open.len(),false,Some(&upload.body[0])) {return}
            meter.first(false);
            yield bytes;
            return;
        }
        let open=crate::held_bytes(upload.open,permit.clone());
        if !meter.emit(open.len(),upload.body.is_empty(),None) {return}
        meter.first(false);
        yield open;
        // Let the h2 writer flush OPEN before polling a large body.
        if upload.body.len()>1 {tokio::task::yield_now().await;}
        // Inline only here: a raw literal's header and borrowed bytes can
        // span consecutive chunks. Later cancellations use the control stream.
        if stopped() {return}
        if token.is_cancelled() && !upload.body.is_empty(){
            let bytes=Frame::control(CANCEL,id,&[]).bytes();
            if !meter.emit(bytes.len(),false,None) {return}
            yield bytes;
        }
        for block in upload.body{
            if stopped() {return}
            if !meter.emit(0,false,Some(&block)) {return}
            yield crate::held_bytes(block.bytes,permit.clone())
        }
    })
}

// The outer's capacity refusal before release, its own or the inner's.
pub(super) fn refusal(data: &[u8]) -> Result<Cause, Cause> {
    let &[code] = data else {
        return Err(Cause {
            reason: Reason::RelayProtocol,
            detail: "invalid REFUSED payload",
        });
    };
    let reason = Reason::from_code(code).because(Reason::RelayProtocol)?;
    ensure(
        reason.outcome() == Outcome::Full,
        "REFUSED with a non-capacity reason",
    )
    .because(Reason::RelayProtocol)?;
    Ok(Cause::new(reason))
}

fn protocol(detail: &'static str) -> Cause {
    Cause {
        reason: Reason::RelayProtocol,
        detail,
    }
}

// A failure after HEADERS also reaches the response body, which reports
// it to the caller; before HEADERS the caller gets it from the reply.
pub(super) async fn drive(
    shared: Arc<Shared>,
    conn: Arc<Connection>,
    input: (http::Method, Attempt, Arc<dyn Send + Sync>),
    meter: Arc<Meter>,
    cancel: CancellationToken,
    deadline: Instant,
    reply: &mut Option<oneshot::Sender<Head>>,
) -> Result<(), Cause> {
    let mut events = None;
    let result = uploads(
        shared,
        conn,
        input,
        meter,
        cancel,
        deadline,
        reply,
        &mut events,
    )
    .await;
    if let (Err(cause), Some(tx)) = (result, events) {
        let _ = tx.send(Err(cause));
    }
    result
}

#[allow(clippy::too_many_arguments)]
async fn uploads(
    shared: Arc<Shared>,
    conn: Arc<Connection>,
    (method, attempt, hold): (http::Method, Attempt, Arc<dyn Send + Sync>),
    meter: Arc<Meter>,
    cancel: CancellationToken,
    deadline: Instant,
    reply: &mut Option<oneshot::Sender<Head>>,
    events: &mut Option<mpsc::UnboundedSender<Result<Delivery, Cause>>>,
) -> Result<(), Cause> {
    let size = meter.size;
    let limits = meter.limits;
    ensure(size <= crate::dedup::MAX_BODY, "upload exceeds body limit")
        .because(Reason::RelayBodyLimit)?;
    let scan = shared
        .budget
        .work
        .take(
            limits.work,
            scan_bytes(size, attempt.body.slices().is_none()),
        )
        .because(Reason::RelayWork)?;
    let attempt_id = meter.id.get();
    let mut input = Input::Initial(method, attempt, hold, scan);
    let volume = shared.hints.lock().unwrap().volume;
    loop {
        let may_ask = matches!(input, Input::Initial(..));
        let whole = matches!(input, Input::Replay(_, Choice::Whole));
        let stream = StreamMeter {
            meter: meter.clone(),
            resend: whole,
            timing: Default::default(),
        };
        let id = conn.next_id();
        meter.at(id);
        let state = shared.clone();
        let (next, prepared) = tokio::task::spawn_blocking(move || {
            let (pending, choice) = match input {
                Input::Initial(method, attempt, hold, _scan) => (
                    prepare(method, attempt, attempt_id, size, hold, &state, limits)?,
                    Choice::Local,
                ),
                Input::Replay(pending, choice) => (pending, choice),
            };
            prepare_upload(pending, choice, id, &state, limits)
        })
        .await
        .map_err(|_| Cause {
            reason: Reason::RelayInternal,
            detail: "upload preparation task failed",
        })??;
        let pending = next;
        let mut hit = matches!(pending.open.base, Base::Named { .. });
        let mut rx = conn
            .register(id, stream.clone())
            .because(Reason::RelayLinkLost)?;
        let mut grant = None;
        let mut encoding = None;
        let (failed, failure) = oneshot::channel();
        let body = match prepared {
            Prepared::Small(upload, permit) => {
                upload_body(stream.clone(), id, upload, permit, cancel.clone(), None)
            }
            Prepared::Large(plan, bound, work) => {
                let ms = deadline
                    .saturating_duration_since(Instant::now())
                    .as_millis()
                    .min(crate::MAX_UPLOAD_TIME.as_millis()) as u32;
                let data = Reserve {
                    bound,
                    tenant: pending.open.tenant,
                    attempt: meter.id.get(),
                    ms,
                    cancelled: cancel.is_cancelled(),
                }
                .encode();
                let (tx, rx) = oneshot::channel();
                grant = Some((tx, plan, bound, work, failed));
                let stop = CancellationToken::new();
                encoding = Some(stop.clone().drop_guard());
                reserve_body(
                    stream.clone(),
                    Frame(RESERVE, id, data.into()),
                    rx,
                    cancel.clone(),
                    stop,
                )
            }
        };
        let _encoding = encoding;
        let ack = conn.post(body).because(Reason::RelayInternal)?;
        tokio::pin!(ack);
        // Report local read failures before the peer sees the truncated
        // POST. The successful encoder drops the sender without a value.
        let failure = async {
            match failure.await {
                Ok(cause) => cause,
                Err(_) => std::future::pending().await,
            }
        };
        tokio::pin!(failure);
        let mut acked = false;
        let mut cancelled = false;
        let mut ready = None;
        let mut state = UploadState::Resend(pending);
        loop {
            let delivery = tokio::select! {
                biased;
                cause=&mut failure=>return Err(cause),
                _=cancel.cancelled(),if !cancelled=>{
                    cancelled=true;
                    conn.cancel(id,&stream);
                    continue
                }
                ack=&mut ack,if !acked=>{
                    ack?;
                    // A control on another stream may have overtaken OPEN.
                    // After this ACK the outer has installed the route.
                    if cancelled{conn.cancel(id,&stream);}
                    acked=true;
                    continue
                }
                item=rx.recv()=>match item {
                    Some(Ok(delivery))=>delivery,
                    // Response credit ran out on a reply that proves
                    // nothing was released; after release it is late.
                    Some(Err(cause)) if cause.reason == Reason::RelayResponses
                        && state.resend().is_none() => return Err(Cause {
                            reason: Reason::RelayResponsesLate,
                            ..cause
                        }),
                    Some(Err(cause))=>return Err(cause),
                    None=>return Err(Cause {
                        reason: Reason::RelayLinkLost,
                        detail: "outer connection ended",
                    }),
                }
            };
            let Frame(tag, _, ref data) = delivery.first;
            let arrival = delivery.arrival;
            match tag {
                ADMIT => {
                    let pending = state
                        .resend()
                        .ok_or_else(|| protocol("ADMIT after release"))?;
                    let (tx, plan, bound, work, failed) = grant
                        .take()
                        .ok_or_else(|| protocol("ADMIT without RESERVE"))?;
                    if cancel.is_cancelled() {
                        conn.cancel(id, &stream);
                    }
                    let permit = encoding_credit(&shared, limits, pending, &plan, None, work)?;
                    tx.send(Grant {
                        failed,
                        open: pending.open.clone(),
                        source: pending.source.clone(),
                        plan,
                        bound,
                        permit,
                        budget: shared.budget.clone(),
                        limit: limits.encoded,
                    })
                    .map_err(|_| Cause {
                        reason: Reason::RelayStreamReset,
                        detail: "upload stream ended before ADMIT",
                    })?;
                }
                REFUSED => {
                    let cause = refusal(data)?;
                    ensure(state.resend().is_some(), "REFUSED after release")
                        .because(Reason::RelayProtocol)?;
                    return Err(cause);
                }
                MISS | BASE => {
                    let pending = match state {
                        UploadState::Resend(p) | UploadState::StoredEarly(p) => p,
                        _ => continue,
                    };
                    let choice = if tag == BASE {
                        ensure(
                            may_ask && matches!(pending.open.base, Base::Ask | Base::Named { .. }),
                            "unexpected BASE",
                        )
                        .because(Reason::RelayProtocol)?;
                        shared.stats.bases.fetch_add(1, Relaxed);
                        let Delivery {
                            first,
                            _local,
                            _global,
                            ..
                        } = delivery;
                        Choice::Suggested(crate::held_bytes(first.2, (_local, _global)))
                    } else {
                        shared.stats.misses.fetch_add(1, Relaxed);
                        if whole {
                            return Err(Cause {
                                reason: Reason::RelayVerify,
                                detail: "MISS on the whole-body resend",
                            });
                        }
                        ensure(!cancel.is_cancelled(), "MISS after cancellation")
                            .because(Reason::RelayProtocol)?;
                        Choice::Whole
                    };
                    input = Input::Replay(pending, choice);
                    break;
                }
                READY => {
                    ready.get_or_insert(arrival);
                    state = state.release();
                    if std::mem::take(&mut hit) {
                        shared.stats.hits.fetch_add(1, Relaxed);
                    }
                }
                STORED => {
                    state = state
                        .stored(data, &shared, volume)
                        .because(Reason::RelayProtocol)?
                }
                HEADERS => {
                    state = state.release();
                    let (status, headers) = read_response(data).because(Reason::RelayProtocol)?;
                    let (tx, body) = mpsc::unbounded_channel();
                    let restore = shared
                        .budget
                        .work
                        .take(limits.work, 64 << 10)
                        .map_err(|_| {
                            conn.cancel(id, &stream);
                            Cause::new(Reason::RelayRestore)
                        })?;
                    let mut response = http::Response::new((body, restore));
                    *response.status_mut() = status;
                    *response.headers_mut() = headers;
                    let _ = reply
                        .take()
                        .ok_or_else(|| protocol("duplicate HEADERS"))?
                        .send(Ok((response, ready.unwrap_or(arrival))));
                    *events = Some(tx);
                }
                // A failure CLOSE before HEADERS ends the attempt with the
                // deciding hop's reason; it may be past release.
                CLOSE if events.is_none() => {
                    super::closed(data)?;
                    return Err(protocol("successful CLOSE before HEADERS"));
                }
                CLOSE | EVENT => {
                    let tx = events
                        .as_ref()
                        .ok_or_else(|| protocol("EVENT before HEADERS"))?;
                    let _ = tx.send(Ok(delivery));
                    if tag == CLOSE {
                        *events = None;
                        return Ok(());
                    }
                }
                _ => return Err(protocol("unexpected frame on an upload stream")),
            }
        }
    }
}

#[cfg(test)]
mod tests;
