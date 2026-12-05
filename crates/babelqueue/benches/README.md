# Codec benchmarks

`benches/codec.rs` guards GR-8: the envelope encode/decode path may add at most 2% latency over a raw
broker publish/consume. It is pure CPU, no broker. The payload and the bare-JSON baseline mirror the
Go SDK's `bench_test.go` (`BenchmarkEnvelopeRoundTrip`, `BenchmarkBarePayloadJSON`), so the numbers
are comparable across SDKs.

```sh
cargo bench -p babelqueue --bench codec            # full run, ~2 minutes
cargo bench -p babelqueue --bench codec -- --quick # smoke run, ~15 seconds
```

`criterion` is a dev-dependency only (no `plotters`, no HTML reports); it is not part of
`cargo tree -p babelqueue -e normal`.

## What is measured

| Benchmark | Path |
| :- | :- |
| `make_encode` | `make` (UUIDs, strict serializer proxy, `RawValue` capture) + `Envelope::encode` |
| `decode` | `decode` (one scan, member walk, `data` number-validation pass) |
| `decode_and_read_data` | `decode` + `Envelope::data::<Value>()` (the lazy parse a handler pays) |
| `re_emit` | `decode` + `increment_attempts` + `encode` (what retry, DLQ, redrive and relay do) |
| `round_trip` | `make` + `encode` + `decode`, the Go benchmark's `envelopeRoundTrip` |
| `bare_json` | the baseline every publisher pays anyway: payload to bytes and back to a `serde_json::Value` |
| `top_level_keys/decode_N_extra` | `decode` of a body with N extra unknown top-level keys: the duplicate-key lookup (linear scan below `INDEX_THRESHOLD` = 32 members, hash index above) |

`small` is the Go benchmark's payload (4 fields, 67 bytes of `data`). `medium_2kib` is 40 string
fields plus a list of 20 objects (about 2 KiB of `data`).

## Baseline

Taken on 2026-12-04, `cargo bench` (release profile, `criterion` 0.7, full run), rustc 1.100.1,
Apple Silicon (arm64) macOS laptop, otherwise idle. Time per operation, the middle value of
criterion's interval.

| Benchmark | `small` | `medium_2kib` |
| :- | -: | -: |
| `make_encode` | 2.01 us | 5.05 us |
| `decode` | 851 ns | 4.05 us |
| `decode_and_read_data` | 1.12 us | - |
| `re_emit` | 995 ns | - |
| `round_trip` | 2.97 us | 9.25 us |
| `bare_json` | 299 ns | 7.60 us |

Extra unknown top-level keys (`top_level_keys`, `decode`, threshold 32): 8 keys 1.14 us, 16 keys 1.77 us, 40 keys 4.58 us, 200 keys 17.4 us (about 85 ns per key; a scan-only lookup would take 46.9 us at 200 keys). The threshold was chosen from this: with the index at 16 keys, a 16-key body cost 2.15 us instead of 1.78 us.
## GR-8 reading

GR-8 budgets the codec at 2% of a conservative 750 us broker round-trip (Go's
`referenceBrokerRoundTrip`), that is **15 us** of added time per message.

- `small`: the full codec path costs 2.97 us, of which 0.30 us is what a publisher pays anyway. The
  marginal cost is **2.67 us = 0.36%** of 750 us.
- `medium_2kib`: the full path costs 9.25 us and the bare baseline 7.60 us. The marginal cost is
  **1.65 us = 0.22%** of 750 us.

Go's gate additionally scales the 750 us reference by how fast the runner runs its bare-JSON baseline
(`marginal <= 2% * 750us * bare / 1.4us`). Rust's `serde_json` baseline is about 5x faster than the
Go calibration machine's, so that scaling shrinks the Rust budget to about 3.2 us for `small`; the
measured 2.67 us (1.7% on that scale) still fits, but the scaled form is not a meaningful gate for
this SDK and is not used here. A regression is a change that moves the absolute numbers above
noticeably; criterion reports it against the previous local run.

The decode path scans `data` twice: once to capture it as raw text and once to validate its numbers
(`1e400` is poison). If a later change makes decode too slow, the planned replacement is a single
`DeserializeSeed` pass that validates and captures at once, with no API change (design D3).
