//! Codec benchmarks guarding GR-8 (the envelope path may add at most 2% over a raw broker
//! round-trip). The payload and the bare-JSON baseline mirror the Go SDK's `bench_test.go`, so the
//! numbers are comparable. See `benches/README.md` for the baseline and how to read it.

#![allow(missing_docs)] // `criterion_group!` generates an undocumented public function

use std::collections::BTreeMap;
use std::hint::black_box;

use babelqueue::{MakeOptions, decode, make};
use criterion::{Criterion, criterion_group, criterion_main};
use serde::Serialize;
use serde_json::Value;

const URN: &str = "urn:babel:orders:created";

/// The Go benchmark's payload.
#[derive(Serialize)]
struct Order {
    order_id: u32,
    amount: f64,
    currency: &'static str,
    note: &'static str,
}

const ORDER: Order = Order {
    order_id: 1042,
    amount: 99.9,
    currency: "USD",
    note: "café ☕",
};

/// A payload of roughly 2 KiB: 40 string fields plus a nested list.
fn medium_payload() -> BTreeMap<String, Value> {
    let mut data: BTreeMap<String, Value> = (0..40)
        .map(|i| {
            (
                format!("field_{i:02}"),
                Value::from(format!("value number {i} with some text")),
            )
        })
        .collect();
    data.insert(
        "items".to_owned(),
        Value::from(
            (0..20)
                .map(|i| serde_json::json!({"sku": i, "qty": 2}))
                .collect::<Vec<_>>(),
        ),
    );
    data
}

fn encoded<T: Serialize>(data: &T) -> Vec<u8> {
    make(URN, data, MakeOptions::new().queue("orders"))
        .expect("make")
        .encode()
        .expect("encode")
}

fn bench_codec(c: &mut Criterion) {
    let small = encoded(&ORDER);
    let medium_data = medium_payload();
    let medium = encoded(&medium_data);

    let mut group = c.benchmark_group("small");
    group.bench_function("make_encode", |b| {
        b.iter(|| {
            let env =
                make(URN, black_box(&ORDER), MakeOptions::new().queue("orders")).expect("make");
            black_box(env.encode().expect("encode"))
        });
    });
    group.bench_function("decode", |b| {
        b.iter(|| black_box(decode(black_box(&small)).expect("decode")))
    });
    group.bench_function("decode_and_read_data", |b| {
        b.iter(|| {
            let decoded = decode(black_box(&small)).expect("decode");
            black_box(decoded.envelope().data::<Value>().expect("data"))
        });
    });
    group.bench_function("re_emit", |b| {
        b.iter(|| {
            let mut env = decode(black_box(&small)).expect("decode").into_envelope();
            env.increment_attempts();
            black_box(env.encode().expect("encode"))
        });
    });
    // The full codec path of the Go benchmark: build, encode, decode.
    group.bench_function("round_trip", |b| {
        b.iter(|| {
            let env =
                make(URN, black_box(&ORDER), MakeOptions::new().queue("orders")).expect("make");
            let body = env.encode().expect("encode");
            black_box(decode(&body).expect("decode"))
        });
    });
    // The baseline every publisher pays anyway: the bare payload, serialized and parsed.
    group.bench_function("bare_json", |b| {
        b.iter(|| {
            let body = serde_json::to_vec(black_box(&ORDER)).expect("serialize");
            black_box(serde_json::from_slice::<Value>(&body).expect("parse"))
        });
    });
    group.finish();

    let mut group = c.benchmark_group("medium_2kib");
    group.bench_function("make_encode", |b| {
        b.iter(|| {
            let env = make(
                URN,
                black_box(&medium_data),
                MakeOptions::new().queue("orders"),
            )
            .expect("make");
            black_box(env.encode().expect("encode"))
        });
    });
    group.bench_function("decode", |b| {
        b.iter(|| black_box(decode(black_box(&medium)).expect("decode")))
    });
    group.bench_function("round_trip", |b| {
        b.iter(|| {
            let env = make(
                URN,
                black_box(&medium_data),
                MakeOptions::new().queue("orders"),
            )
            .expect("make");
            let body = env.encode().expect("encode");
            black_box(decode(&body).expect("decode"))
        });
    });
    group.bench_function("bare_json", |b| {
        b.iter(|| {
            let body = serde_json::to_vec(black_box(&medium_data)).expect("serialize");
            black_box(serde_json::from_slice::<Value>(&body).expect("parse"))
        });
    });
    group.finish();

    // Many unknown top-level keys: exercises the duplicate-key lookup (a linear scan below
    // `INDEX_THRESHOLD` members in `decode.rs`, a hash index above it).
    let mut group = c.benchmark_group("top_level_keys");
    for extra in [8usize, 16, 40, 200] {
        let mut body = String::from(
            r#"{"job":"urn:a","trace_id":"t","data":{},"meta":{"id":"i","queue":"q","lang":"rust","schema_version":1,"created_at":1},"attempts":0"#,
        );
        for i in 0..extra {
            body.push_str(&format!(r#","x_{i:03}":{i}"#));
        }
        body.push('}');
        group.bench_function(format!("decode_{extra}_extra"), |b| {
            b.iter(|| black_box(decode(black_box(body.as_bytes())).expect("decode")));
        });
    }
    group.finish();
}

criterion_group!(benches, bench_codec);
criterion_main!(benches);
