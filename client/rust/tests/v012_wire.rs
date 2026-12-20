// SPDX-License-Identifier: Apache-2.0
//! Protocol 16 (v0.12.0) wire-format tests against a fake tsdbd:
//! HELLO 20-byte session, SERIES_CREATE flags, SERIES_FLAGS, SERIES_LIST,
//! TSDB_COUNTER helpers, and TSDB_IDEMP (seq + attempt increment on retry).

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread;

use tsdb_client::{Client, ColumnRef, Error, PROTOCOL_VERSION, SERIES_UNIQUE_TS, ValueType};

struct Frame {
    op: u8,
    payload: Vec<u8>,
}

fn spawn_fake(
    handler: impl Fn(u8, &[u8], usize) -> (i32, Vec<u8>) + Send + 'static,
) -> (String, Arc<Mutex<Vec<Frame>>>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_c = Arc::clone(&seen);
    let handle = thread::spawn(move || {
        let mut count = 0usize;
        if let Ok((mut s, _)) = listener.accept() {
            let mut hdr = [0u8; 9];
            while s.read_exact(&mut hdr).is_ok() {
                let len = u32::from_le_bytes(hdr[0..4].try_into().unwrap()) as usize;
                let id = u32::from_le_bytes(hdr[4..8].try_into().unwrap());
                let op = hdr[8];
                let mut payload = vec![0u8; len - 5];
                s.read_exact(&mut payload).unwrap();
                seen_c.lock().unwrap().push(Frame { op, payload: payload.clone() });
                let (st, body): (i32, Vec<u8>) = if op == 1 {
                    (0, [PROTOCOL_VERSION.to_le_bytes(), [0; 4]].concat())
                } else {
                    count += 1;
                    handler(op, &payload, count)
                };
                let mut reply = ((9 + body.len()) as u32).to_le_bytes().to_vec();
                reply.extend_from_slice(&id.to_le_bytes());
                reply.push(0); // OP_REPLY
                reply.extend_from_slice(&st.to_le_bytes());
                reply.extend_from_slice(&body);
                if s.write_all(&reply).is_err() {
                    break;
                }
            }
        }
    });
    (addr, seen, handle)
}

#[test]
fn series_create_flags_and_list_wire_format() {
    let (addr, seen, h) = spawn_fake(|op, _p, _n| match op {
        12 => (0, 0x1_0000_0007u64.to_le_bytes().to_vec()), // SERIES_CREATE
        53 => (0, SERIES_UNIQUE_TS.to_le_bytes().to_vec()), // SERIES_FLAGS
        54 => {
            // SERIES_LIST: next_cursor=0x2_0000_0001, count=2
            let mut b = Vec::new();
            b.extend_from_slice(&0x2_0000_0001u64.to_le_bytes());
            b.extend_from_slice(&2u32.to_le_bytes());
            // entry 0: counter, flags=0, "hits"
            b.extend_from_slice(&0x1_0000_0001u64.to_le_bytes());
            b.push(ValueType::Counter.code());
            b.push(0);
            b.extend_from_slice(&4u16.to_le_bytes());
            b.extend_from_slice(b"hits");
            // entry 1: float64, flags=UNIQUE_TS, "temp"
            b.extend_from_slice(&0x1_0000_0002u64.to_le_bytes());
            b.push(ValueType::Float64.code());
            b.push(SERIES_UNIQUE_TS as u8);
            b.extend_from_slice(&4u16.to_le_bytes());
            b.extend_from_slice(b"temp");
            (0, b)
        }
        _ => (0, Vec::new()),
    });

    let mut c = Client::connect(&addr).unwrap();
    let id1 = c.series_create("dup.metric", ValueType::Float64, None).unwrap();
    assert_eq!(id1, 0x1_0000_0007);
    let id2 = c.series_create_unique("uniq.metric", ValueType::Int64, Some("/vol1")).unwrap();
    assert_eq!(id2, 0x1_0000_0007);
    let id3 = c.counter_create("req.count", None).unwrap();
    assert_eq!(id3, 0x1_0000_0007);

    // Unknown high flag bits rejected locally
    assert!(matches!(c.series_create_ex("bad", ValueType::Float32, None, 0x100), Err(Error::InvalidArgument(_))));

    assert_eq!(c.series_flags(id2).unwrap(), SERIES_UNIQUE_TS);

    let page = c.series_list("app.", 50, 0).unwrap();
    assert_eq!(page.next_cursor, 0x2_0000_0001);
    assert_eq!(page.series.len(), 2);
    assert_eq!(page.series[0].name, "hits");
    assert_eq!(page.series[0].value_type, ValueType::Counter);
    assert!(!page.series[0].unique_ts());
    assert_eq!(page.series[1].name, "temp");
    assert_eq!(page.series[1].value_type, ValueType::Float64);
    assert!(page.series[1].unique_ts());

    drop(c);
    h.join().unwrap();

    let frames = seen.lock().unwrap();
    // 0: HELLO (20 bytes)
    assert_eq!(frames[0].op, 1);
    assert_eq!(frames[0].payload.len(), 20);
    assert_eq!(&frames[0].payload[..4], &tsdb_client::PROTOCOL_VERSION.to_le_bytes());
    assert_ne!(&frames[0].payload[4..20], &[0u8; 16]);

    // 1: SERIES_CREATE dup.metric: type=1(f64), flags=0, len=10, "dup.metric", plen=0
    assert_eq!(frames[1].op, 12);
    assert_eq!(frames[1].payload[0], ValueType::Float64.code());
    assert_eq!(frames[1].payload[1], 0);
    assert_eq!(u16::from_le_bytes(frames[1].payload[2..4].try_into().unwrap()), 10);
    assert_eq!(&frames[1].payload[4..14], b"dup.metric");
    assert_eq!(u16::from_le_bytes(frames[1].payload[14..16].try_into().unwrap()), 0);

    // 2: SERIES_CREATE uniq.metric: type=2(i64), flags=1(UNIQUE_TS), len=11, "uniq.metric", plen=5, "/vol1"
    assert_eq!(frames[2].op, 12);
    assert_eq!(frames[2].payload[0], ValueType::Int64.code());
    assert_eq!(frames[2].payload[1], SERIES_UNIQUE_TS as u8);
    assert_eq!(&frames[2].payload[4..15], b"uniq.metric");
    assert_eq!(u16::from_le_bytes(frames[2].payload[15..17].try_into().unwrap()), 5);
    assert_eq!(&frames[2].payload[17..22], b"/vol1");

    // 3: SERIES_CREATE req.count: type=5(counter), flags=0
    assert_eq!(frames[3].op, 12);
    assert_eq!(frames[3].payload[0], ValueType::Counter.code());
    assert_eq!(frames[3].payload[1], 0);

    // 4: SERIES_FLAGS (53)
    assert_eq!(frames[4].op, 53);
    assert_eq!(u64::from_le_bytes(frames[4].payload[..8].try_into().unwrap()), 0x1_0000_0007);

    // 5: SERIES_LIST (54): limit=50, plen=4, flags=0, cursor=0, "app."
    assert_eq!(frames[5].op, 54);
    assert_eq!(u32::from_le_bytes(frames[5].payload[0..4].try_into().unwrap()), 50);
    assert_eq!(u16::from_le_bytes(frames[5].payload[4..6].try_into().unwrap()), 4);
    assert_eq!(u16::from_le_bytes(frames[5].payload[6..8].try_into().unwrap()), 0);
    assert_eq!(u64::from_le_bytes(frames[5].payload[8..16].try_into().unwrap()), 0);
    assert_eq!(&frames[5].payload[16..], b"app.");
}

#[test]
fn counter_helpers_and_retry_attempt_increment() {
    let (addr, seen, h) = spawn_fake(|op, _p, n| {
        if op == 14 && n == 1 {
            // Return UNAVAILABLE on first INSERT_VALUES with retry_after_ms=1 so client retries with attempt=1
            let mut body = Vec::new();
            body.extend_from_slice(&1u16.to_le_bytes()); // n=1 entry
            body.extend_from_slice(&1u16.to_le_bytes()); // vol=1
            body.push(1); // reason
            body.push(0); // flags
            body.extend_from_slice(&1u32.to_le_bytes()); // epoch
            body.extend_from_slice(&0i64.to_le_bytes()); // since_ms
            body.extend_from_slice(&1u32.to_le_bytes()); // retry_after_ms=1
            body.extend_from_slice(&1u64.to_le_bytes()); // outage_id
            return (-11, body);
        }
        if op == 18 {
            // QUERY_BUCKETS reply: count=1 bucket of 64 bytes with isum=42
            let mut body = Vec::new();
            body.extend_from_slice(&1u32.to_le_bytes());
            body.extend_from_slice(&0i64.to_le_bytes()); // start
            body.extend_from_slice(&3u64.to_le_bytes()); // count
            body.extend_from_slice(&42.0f64.to_le_bytes()); // sum
            body.extend_from_slice(&1.0f64.to_le_bytes()); // min
            body.extend_from_slice(&30.0f64.to_le_bytes()); // max
            body.extend_from_slice(&42i64.to_le_bytes()); // isum
            body.extend_from_slice(&1i64.to_le_bytes()); // imin
            body.extend_from_slice(&30i64.to_le_bytes()); // imax
            return (0, body);
        }
        (0, Vec::new())
    });

    let mut c = Client::connect(&addr).unwrap();
    c.set_compression(0).unwrap();

    // i64::MIN is rejected locally
    assert!(matches!(c.counter_add(10, 1000, i64::MIN), Err(Error::InvalidArgument(_))));
    assert!(matches!(c.counter_add_batch(10, &[1000], &[i64::MIN]), Err(Error::InvalidArgument(_))));

    // First counter_add gets UNAVAILABLE once, retries with same seq=1 and attempt=1
    c.counter_add(10, 1000, 5).unwrap();
    c.counter_increment(10, 1000).unwrap();
    c.counter_add_batch(10, &[2000, 2000], &[10, 26]).unwrap();
    assert_eq!(c.counter_total(10, ..).unwrap(), 42);

    drop(c);
    h.join().unwrap();

    let frames = seen.lock().unwrap();
    let inserts: Vec<&Frame> = frames.iter().filter(|f| f.op == 14).collect();
    assert_eq!(inserts.len(), 4); // 1 failed + 1 retried + increment + batch

    // First attempt: seq=1, attempt=0
    assert_eq!(inserts[0].payload[4], ValueType::Counter.code());
    assert_eq!(inserts[0].payload[5], 4); // TSDB_IDEMP
    assert_eq!(u64::from_le_bytes(inserts[0].payload[16..24].try_into().unwrap()), 1);
    assert_eq!(u32::from_le_bytes(inserts[0].payload[24..28].try_into().unwrap()), 0);
    assert_eq!(u32::from_le_bytes(inserts[0].payload[28..32].try_into().unwrap()), 0);

    // Retry: same seq=1, attempt=1
    assert_eq!(u64::from_le_bytes(inserts[1].payload[16..24].try_into().unwrap()), 1);
    assert_eq!(u32::from_le_bytes(inserts[1].payload[24..28].try_into().unwrap()), 1);

    // Next writes: seq=2, seq=3, attempt=0
    assert_eq!(u64::from_le_bytes(inserts[2].payload[16..24].try_into().unwrap()), 2);
    assert_eq!(u32::from_le_bytes(inserts[2].payload[24..28].try_into().unwrap()), 0);
    assert_eq!(u64::from_le_bytes(inserts[3].payload[16..24].try_into().unwrap()), 3);
    assert_eq!(u32::from_le_bytes(inserts[3].payload[24..28].try_into().unwrap()), 0);
}

#[test]
fn pipeline_refusal_keeps_resends_within_idemp_window() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let max_window_lag = Arc::new(Mutex::new(0u64));
    let resends = Arc::new(Mutex::new(0usize));
    let lag_c = Arc::clone(&max_window_lag);
    let resends_c = Arc::clone(&resends);

    let h = thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        let mut hdr = [0u8; 9];
        let mut max_seq = 0u64;
        let mut refused_seq1 = false;
        while s.read_exact(&mut hdr).is_ok() {
            let len = u32::from_le_bytes(hdr[0..4].try_into().unwrap()) as usize;
            let id = u32::from_le_bytes(hdr[4..8].try_into().unwrap());
            let op = hdr[8];
            let mut payload = vec![0u8; len - 5];
            s.read_exact(&mut payload).unwrap();
            let (st, body): (i32, Vec<u8>) = if op == 1 {
                (0, [PROTOCOL_VERSION.to_le_bytes(), [0; 4]].concat())
            } else if op == 14 {
                let seq = u64::from_le_bytes(payload[16..24].try_into().unwrap());
                let attempt = u32::from_le_bytes(payload[24..28].try_into().unwrap());
                max_seq = max_seq.max(seq);
                if attempt > 0 {
                    *resends_c.lock().unwrap() += 1;
                    let lag = max_seq.saturating_sub(seq);
                    let mut m = lag_c.lock().unwrap();
                    if lag > *m {
                        *m = lag;
                    }
                }
                if seq == 1 && !refused_seq1 {
                    refused_seq1 = true;
                    let mut body = Vec::new();
                    body.extend_from_slice(&1u16.to_le_bytes());
                    body.extend_from_slice(&1u16.to_le_bytes());
                    body.push(1);
                    body.push(0);
                    body.extend_from_slice(&1u32.to_le_bytes());
                    body.extend_from_slice(&0i64.to_le_bytes());
                    body.extend_from_slice(&1u32.to_le_bytes()); // retry_after_ms=1
                    body.extend_from_slice(&1u64.to_le_bytes());
                    (-11, body)
                } else {
                    (0, Vec::new())
                }
            } else {
                (0, Vec::new())
            };
            let mut reply = ((9 + body.len()) as u32).to_le_bytes().to_vec();
            reply.extend_from_slice(&id.to_le_bytes());
            reply.push(0);
            reply.extend_from_slice(&st.to_le_bytes());
            reply.extend_from_slice(&body);
            if s.write_all(&reply).is_err() {
                break;
            }
        }
    });

    let mut c = Client::connect(&addr).unwrap();
    c.set_compression(0).unwrap();
    for i in 0..80i64 {
        c.insert_series_values_async(10, &[1000 + i], ColumnRef::counters(&[1])).unwrap();
    }
    c.wait().unwrap();
    drop(c);
    h.join().unwrap();

    assert!(*resends.lock().unwrap() >= 1, "seq 1 must have been resent");
    assert!(
        *max_window_lag.lock().unwrap() < 64,
        "resent frame lag {} must stay within 64-seq dedup window",
        *max_window_lag.lock().unwrap()
    );
}

#[test]
fn series_list_rejects_corrupt_replies() {
    let cases: Vec<(&str, Vec<u8>)> = vec![
        (
            "unknown value type",
            [
                0u64.to_le_bytes().as_slice(),
                &1u32.to_le_bytes(),
                &1u64.to_le_bytes(),
                &[99u8, 0u8],
                &1u16.to_le_bytes(),
                b"a",
            ]
            .concat(),
        ),
        (
            "truncated name",
            [
                0u64.to_le_bytes().as_slice(),
                &1u32.to_le_bytes(),
                &1u64.to_le_bytes(),
                &[0u8, 0u8],
                &10u16.to_le_bytes(),
                b"abc",
            ]
            .concat(),
        ),
        (
            "trailing bytes",
            [
                0u64.to_le_bytes().as_slice(),
                &1u32.to_le_bytes(),
                &1u64.to_le_bytes(),
                &[0u8, 0u8],
                &1u16.to_le_bytes(),
                b"a",
                b"EXTRA",
            ]
            .concat(),
        ),
        (
            "invalid utf8",
            [
                0u64.to_le_bytes().as_slice(),
                &1u32.to_le_bytes(),
                &1u64.to_le_bytes(),
                &[0u8, 0u8],
                &2u16.to_le_bytes(),
                &[0xffu8, 0xfeu8],
            ]
            .concat(),
        ),
    ];

    for (label, bad_body) in cases {
        let body = bad_body.clone();
        let (addr, _seen, h) = spawn_fake(move |op, _p, _n| {
            if op == 54 { (0, body.clone()) } else { (0, Vec::new()) }
        });
        let mut c = Client::connect(&addr).unwrap();
        let err = c.series_list("", 10, 0).unwrap_err();
        assert!(matches!(err, Error::Protocol(_)), "{label}: got {err:?}");
        drop(c);
        h.join().unwrap();
    }
}

#[test]
fn lossy_set_multi_splits_frames_and_maps_later_failure_to_partial() {
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let calls2 = calls.clone();
    let (addr, seen, h) = spawn_fake(move |op, payload, _n| {
        if op == 56 {
            let cnt = u32::from_le_bytes(payload[..4].try_into().unwrap()) as usize;
            let k = calls2.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if k == 0 {
                return (0, vec![0u8; cnt * 8]);
            }
            return (-6, Vec::new()); // TSDB_ERR_NOTFOUND on 2nd frame -> must surface Status::Partial (W14)
        }
        (0, Vec::new())
    });
    let mut c = Client::connect(&addr).unwrap();
    let cfg = tsdb_client::LossyConfig::step10(1);

    // Duplicate spanning >65536 frame boundary must be refused BEFORE sending any frame.
    let mut dup_ids: Vec<u64> = (0..65_537u64).map(|i| (1u64 << 32) | i).collect();
    dup_ids[65_536] = dup_ids[0];
    assert_eq!(c.set_lossy_multi(&dup_ids, &cfg).unwrap_err().status(), Some(tsdb_client::Status::Invalid));
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);

    // 65537 distinct ids: frame 1 (65536) succeeds, frame 2 (1) fails NOTFOUND -> client returns PARTIAL.
    let ids: Vec<u64> = (0..65_537u64).map(|i| (1u64 << 32) | i).collect();
    assert_eq!(c.set_lossy_multi(&ids, &cfg).unwrap_err().status(), Some(tsdb_client::Status::Partial));
    drop(c);
    h.join().unwrap();
    let op56: Vec<usize> = seen
        .lock()
        .unwrap()
        .iter()
        .filter(|f| f.op == 56)
        .map(|f| u32::from_le_bytes(f.payload[..4].try_into().unwrap()) as usize)
        .collect();
    assert_eq!(op56, vec![65_536, 1]);
}
