//! One case per outer reason at its deciding site: the frame the relay
//! gets (REFUSED for full, CLOSE otherwise) and `failures_total`.
use super::*;
use crate::test_support::Within;

fn failures(outer: &Outer, reason: Reason) -> u64 {
    outer.state.lock().unwrap().failures.get(reason)
}

// The relay's reply for `local`: on control for REFUSED, on data otherwise.
fn decided(
    outer: &Outer,
    data: &mut mpsc::Receiver<Queued>,
    control: &mut mpsc::Receiver<Queued>,
    local: u64,
    reason: Reason,
) {
    let full = reason.outcome() == crate::reason::Outcome::Full;
    let Frame(tag, id, payload) = if full { control } else { data }
        .try_recv()
        .unwrap_or_else(|_| panic!("no reply for {}", reason.as_str()))
        .frame;
    let tag_expected = if full { REFUSED } else { CLOSE };
    assert_eq!(
        (tag, id, payload.as_ref()),
        (tag_expected, local, &[reason.code()][..]),
        "{}",
        reason.as_str()
    );
    assert_eq!(failures(outer, reason), 1, "{}", reason.as_str());
}

async fn setup(
    outer: &Outer,
) -> (
    Arc<RelayConnection>,
    mpsc::Receiver<Queued>,
    mpsc::Receiver<Queued>,
) {
    let (relay, data, mut control) = connection(outer);
    assert_eq!(control.try_recv().unwrap().0, HELLO);
    (relay, data, control)
}

#[tokio::test(start_paused = true)]
async fn no_usable_lane_is_a_disconnect() {
    let outer = Outer::new(Default::default());
    let (relay, mut data, mut control) = setup(&outer).await;
    outer.upload(&relay, request(1, 1, 100)).await.unwrap();
    decided(&outer, &mut data, &mut control, 1, Reason::OuterNoLane);
}

#[tokio::test(start_paused = true)]
async fn a_lane_lost_with_the_stream_mapped_is_a_disconnect() {
    let outer = Outer::new(Default::default());
    let lane = ready_lane(&outer).await;
    let (relay, mut data, mut control) = setup(&outer).await;
    outer.upload(&relay, request(1, 1, 100)).await.unwrap();
    outer.offline(&lane);
    decided(&outer, &mut data, &mut control, 1, Reason::OuterLaneLost);
}

#[tokio::test(start_paused = true)]
async fn an_admitted_upload_past_its_deadline_expires() {
    let outer = Outer::new(Default::default());
    let lane = ready_lane(&outer).await;
    let (relay, mut data, mut control) = setup(&outer).await;
    // Admitted, but its body never comes and no scheduler runs.
    outer.upload(&relay, request(1, 1, 100)).await.unwrap();
    tokio::time::advance(crate::MAX_UPLOAD_TIME).await;
    heartbeat(&outer, &lane);
    outer.report();
    decided(
        &outer,
        &mut data,
        &mut control,
        1,
        Reason::OuterDeadlineExpired,
    );
}

#[tokio::test(start_paused = true)]
async fn a_reserve_whose_open_never_comes_expires() {
    let outer = Outer::new(Default::default());
    let _lane = ready_lane(&outer).await;
    let (relay, mut data, mut control) = setup(&outer).await;
    let only_reserve = request(1, 1, 500_000).take(1).chain(stream::pending());
    outer
        .upload(&relay, only_reserve.boxed())
        .within_for(crate::MAX_UPLOAD_TIME * 2, "the RESERVE deadline")
        .await
        .unwrap();
    assert_eq!(control.try_recv().unwrap().0, ADMIT);
    decided(
        &outer,
        &mut data,
        &mut control,
        1,
        Reason::OuterDeadlineExpired,
    );
}

#[tokio::test(start_paused = true)]
async fn every_route_in_use_is_full() {
    let outer = Outer::new(Default::default());
    let _lane = ready_lane(&outer).await;
    let (relay, mut data, mut control) = setup(&outer).await;
    {
        let mut state = outer.state.lock().unwrap();
        for id in 0..MAX_IN_FLIGHT as u64 {
            let route = Route {
                tenant: 9,
                attempt: 0,
                lane: 0,
                connection: relay.clone(),
                local: 1 << 40 | id,
                query_size: 0,
                first_event: Some(0),
                opened: None,
                tail: 0,
                cancelled: false,
            };
            state.routes.insert(1 << 40 | id, route);
        }
    }
    outer.upload(&relay, request(1, 1, 100)).await.unwrap();
    decided(&outer, &mut data, &mut control, 1, Reason::OuterRoutes);
}

#[tokio::test(start_paused = true)]
async fn a_full_control_queue_is_full() {
    let outer = Outer::new(Default::default());
    let _lane = ready_lane(&outer).await;
    let (relay, mut data, mut control) = setup(&outer).await;
    outer
        .state
        .lock()
        .unwrap()
        .queue
        .fill_control(MAX_IN_FLIGHT);
    outer.upload(&relay, request(1, 1, 100)).await.unwrap();
    decided(
        &outer,
        &mut data,
        &mut control,
        1,
        Reason::OuterControlQueue,
    );
}

#[tokio::test(start_paused = true)]
async fn an_inner_over_its_load_threshold_is_full() {
    let outer = Outer::new(Default::default());
    let lane = ready_lane(&outer).await;
    let (relay, mut data, mut control) = setup(&outer).await;
    // 32 readers in use at the inner.
    let load = [0u32, 0, 32].map(u32::to_le_bytes).concat();
    outer.receive(&lane, Frame(LOAD, 0, load.into())).unwrap();
    outer.upload(&relay, request(1, 1, 100)).await.unwrap();
    decided(&outer, &mut data, &mut control, 1, Reason::OuterInnerLoad);
}

#[tokio::test(start_paused = true)]
async fn open_credit_one_byte_short_is_full_and_a_larger_open_is_oversize() {
    let outer = Outer::new(Default::default());
    let _lane = ready_lane(&outer).await;
    let (relay, mut data, mut control) = setup(&outer).await;
    let limit = outer.memory.opens;
    let held = outer.opens.take(limit, limit - 100).unwrap();
    outer.upload(&relay, request(1, 1, 100)).await.unwrap();
    decided(&outer, &mut data, &mut control, 1, Reason::OuterOpens);
    drop(held);
    // One OPEN charge alone above the whole pool: waiting cannot help. A
    // valid memory_bytes makes the pool far larger than any OPEN, so shrink
    // it here.
    let mut small = Outer::new(Default::default());
    small.memory.opens = 1024;
    let _lane = ready_lane(&small).await;
    let (relay, mut data, mut control) = setup(&small).await;
    let mut open = request(1, 1, 100);
    let Some(Ok(Frame(OPEN, id, prefix))) = open.next().await else {
        panic!()
    };
    let big = [&prefix[..], &[0; 2048]].concat();
    let stream = stream::iter([Ok(Frame(OPEN, id, big.into()))])
        .chain(stream::pending())
        .boxed();
    small.upload(&relay, stream).await.unwrap();
    decided(&small, &mut data, &mut control, 1, Reason::OuterOversize);
}
