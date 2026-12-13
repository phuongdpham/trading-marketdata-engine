# trading-marketdata-engine

Hybrid ultra-low-latency market data pipeline and price-indexed conditional order engine implementing the **Three Speed Planes** pattern:

- **Hot Plane (Java 25 LTS + Rust 2024 + Aeron `1.54.3` / `aeronmd` / SBE `1.42.1`):** MoldUDP64 ingress with unicast NAK and buffer-live-before-snapshot recovery, zero-copy `tryClaim` SBE publishing, `ArchivingMediaDriver` local recording & standalone C `aeronmd`, zero-allocation L3/L2 order book with official `ReplayMerge` & `PersistentSubscription`, plus a `#![forbid(unsafe_code)]` Rust 2024 sibling (`hot-plane-rust/`, `rusteron-client`) sharing the exact same `/dev/shm` `AERON_DIR` and SBE wire contract.
- **Golden Seam (`EgressBridgeAgent` -> Redpanda):** Archive live-tailing replay of normalized L1/L2 SBE updates (`Stream 2001`) using `ControlledFragmentAssembler` returning `Action.ABORT` under Kafka backpressure so Hot-Plane latency and throughput stay isolated during broker outages.
- **Warm Plane (Go `1.27` + `franz-go` + generic `google/btree`):** Partition-pinned (`1 Kafka partition = 1 goroutine`, zero RxGo, zero inter-stage channels) `O(log M + K)` dual price-bucket conditional order engine with Stop-Market, Stop-Limit, OCO, Gap-Down Cascade, Compound Rule Anchoring, deterministic `{order_id}:{source_book_seq}` idempotency, and an `O(clients * symbols)` conflated ticker plant.

## Architecture

```mermaid
flowchart TB
    subgraph hot["Hot Plane — Java 25 LTS & Rust 2024 (Aeron 1.54.3 / aeronmd / SBE / /dev/shm)"]
        direction TB
        EX["ExchangeSimAgent\nMoldUDP64 + NAK + TCP Snapshot"]
        FH["FeedHandler (Java / Rust)\nGap Recovery + SBE tryClaim"]
        HFT["HftProbe (Java / Rust)\nHdrHistogram (Dual Wire + CO)"]
        ARCH["ArchivingMediaDriver / C aeronmd\nSourceLocation.LOCAL (1002, 2001)"]
        BB["BookBuilder (Java / Rust)\nReplayMerge / PersistentSub\nZero-Alloc L3 Slab -> L1/L2"]

        EX -->|"UDP 30100/30101 + TCP 30102"| FH
        FH -->|"Stream 1001 (IPC 64m)"| HFT
        FH -->|"Stream 1002 (MDC fc=tagged,g:101/0)"| ARCH
        ARCH -->|"ReplayMerge / PersistentSub"| BB
        BB -->|"Stream 2001 (IPC 64m)"| ARCH
    end

    subgraph seam["Golden Seam — Backpressure-Isolated Egress"]
        direction LR
        BR["EgressBridgeAgent\nArchive Live-Tail (Stream 2002)\nAction.ABORT + acks=all + lz4"]
        RP["Redpanda / Kafka (16 Partitions)\nmd.l2.updates.v1 | orders.triggers.v1"]
        BR -->|"Raw SBE (symbolId % 16)"| RP
    end

    subgraph warm["Warm Plane — Go 1.27 (franz-go, google/btree, Zero RxGo)"]
        direction LR
        CE["ConditionalOrderEngine\n1 Partition = 1 Goroutine\nO(log M + K) Dual B-Trees"]
        EDGE["MockOrderEdge\nIdempotent Dedup Store"]
        TP["ConflatedTickerPlant\nIn-Place Slot + Size-1 Signal"]

        CE -->|"orders.triggers.v1\nKey: order_id:source_book_seq"| EDGE
    end

    ARCH -->|"Archive Live-Tail Replay"| BR
    RP -->|"md.l2.updates.v1"| CE
    RP -->|"md.l2.updates.v1"| TP
```

For detailed Level 1–3 architecture, threading/memory layout, and failure recovery sequence diagrams, see [docs/architecture.md](docs/architecture.md).

## Measured Benchmarks & Chaos Results

All numbers below were measured directly on this repository (Intel Core i7-11700K @ 3.60 GHz, Linux, OpenJDK 27 running Java 25 LTS bytecode with `-XX:+UseCompactObjectHeaders`, Go 1.27):

### Hot Plane (`hot-plane/` & `hot-plane-rust/`)

- **1M-Event @ 500K/s Fair Aeron IPC Benchmark Matrix (identical `2,000 ns` strict cadence, single-threaded idle-only conductor invoker, `preTouchMappedMemory(true)` + `termBufferSparseFile(false)`, `0` gaps, `0` `BACK_PRESSURED`, `0` steady-state GC pauses):**

| Setup | Wire+Decode p50 / p99 | Scheduled (True CO) p50 / p99 / p99.9 | Scheduled p99.999 / max | Footprint / Preemptions |
|---|---|---|---|---|
| **Java 25 → Java `MediaDriver`** (unisolated) | `120 ns` / `348 ns` | `156 ns` / `1.75 us` / `7.51 us` | `313 us` / `327 us` | `51 MB` heap (`-Xms1g`) |
| **Java 25 → C `aeronmd 1.54.3`** (unisolated) | `116 ns` / `516 ns` | `141 ns` / `1.48 us` / `29.97 us` | `782 us` / `799 us` | `46 MB` heap (`-Xms1g`) |
| **Rust 2024 (2 threads) → `aeronmd`** (unisolated) | `107 ns` / `223 ns` | `131 ns` / `1.57 us` / `5.39 us` | `39.8 us` / `47.6 us` | `3.5 MB` RSS (`73 ms` start) |
| **Rust 2024 (2 processes) → `aeronmd`** (unisolated) | `101 ns` / `182 ns` | `125 ns` / `0.87 us` / `5.37 us` | `43.1 us` / `60.0 us` | `3.3 MB` RSS (`72 ms` start) |
| **Rust 2024 (2 threads) → `aeronmd`** (`isolcpus`, CPU 3 & 4) | **`105 ns` / `168 ns`** | **`129 ns` / `512 ns` / `5.02 us`** | **`9.05 us` / `11.19 us`** | `3.5 MB` RSS (`nonvol = 0`) |
| **Rust 2024 (2 processes) → `aeronmd`** (`isolcpus`, CPU 3 & 4) | **`99 ns` / `165 ns`** | **`122 ns` / `605 ns` / `5.07 us`** | **`9.16 us` / `10.68 us`** | `3.3 MB` RSS (`nonvol = 0`) |

  *Notes: Both Java runs passed `-Xlog:gc*:stdout` with `0` steady-state GC pauses (`UseCompactObjectHeaders 1`); Java → `aeronmd` uses `EMBEDDED_DRIVER=false` with zero Java hot-path code changes (`ADR-001` Stage 2). Bare-metal `isolcpus` runs booted with `isolcpus=domain,managed_irq,3-7,11-15 nohz_full=3-7,11-15 rcu_nocbs=3-7,11-15`, achieving `nonvol = 0` CFS preemptions; across 3 back-to-back 2-process runs on IRQ-clean cores 3 & 4, runs 1–2 held `99 ns` wire p50 / `9.16–9.33 us` scheduled p99.999 / `10.60–10.68 us` max, while run 3 observed a single `225 us` consumer-desktop outlier (`powersave` governor / BIOS SMI / missing `irqaffinity`; see [ADR-001 Section 6](docs/adr/001-aeron-ipc-sbe-and-zero-gc-hot-path.md) for the bare-metal production tuning checklist). Rust `VmRSS` reports private resident memory after unmapping `/dev/shm` term buffers (peak `VmHWM` during mapping: `196 MB` per process / `388 MB` 2-thread).*

- **Multi-Process Cross-Language Conformance (`make test-conformance`, `CrossLanguageBookConformanceTest` over C `aeronmd 1.54.3`):**
  - Java `BookBuilderAgent` vs. separate Rust `tme_book_builder` OS process (`100,000` live L3 events across 16 symbols on `/dev/shm/aeron-tme-c`): `activeOrders = 401`, `bookSeq = 100000`, bit-exact `depthHash = ea06f59f7351d0ce` and `fullHash = 69424a93f5adb2ae`.
  - 4-process pipeline (`Java ExchangeSim` + `C aeronmd` + `Rust tme_feed_handler` + `Rust tme_book_builder`, `10,000` events with 5 drops + 3 reorders): `5/5` unicast NAKs served, `0` backpressure, bit-exact `depthHash = 7bbfeee4b0bdf830` and `fullHash = 3f747478fddce28a`.
  - Rust SBE golden fixtures (`sbe_golden_fixtures`): all 7 Java binary fixtures decoded and round-trip re-encoded byte-for-byte identically (`#![forbid(unsafe_code)]`).
- **Gap Recovery (`GapRecoveryIntegrationTest`):**
  - Small gap (5 dropped + 3 reordered packets): `5/5` unicast NAKs served, `0` downstream gaps, bit-exact final book hash (`7ad3414a1f352c74`).
  - Large gap (250 consecutive drops): `1` TCP snapshot via buffer-live-before-snapshot, `0` missed updates, bit-exact final depth hash (`b162496b3042b0c8`).
- **Tagged MDC Flow Control (`TaggedFlowControlTest`):**
  - `100,000` L3 frames (`9.6 MB`) delivered in `42.1 ms` with a deliberately stalled untagged subscriber attached: `backpressure = 0`, `0` Archive drops, `100,000` frames replayed intact.
- **Mid-Stream Kill + `ReplayMerge` & `PersistentSubscription` (`ReplayMergeRecoveryTest`, `PersistentSubscriptionRecoveryTest`):**
  - `ReplayMerge` (UDP manual MDC): killed `BookBuilderAgent` at event `503,833` of `1,000,000`; both checkpoint-assisted (`resumePos = 42,922,976`) and byte-`0` instances reached `MERGED` with bit-exact final book hash (`684bbe0574ce63c0`) matching the uninterrupted IPC reference book.
  - `PersistentSubscription` (Aeron `1.51+` over `aeron:ipc` with `PersistentSubscriptionListener` + CnC `Counter`s): crash/restart killed at `102,323` of `200,000` (`resumePos = 9,600,000`, `isLive = true`, hash `88928d9ff845aaad`); untethered slow-consumer fallback (`tether=false`) froze subscriber for `500 ms` while healthy subscriber advanced `50,158` events, then automatically replayed from Archive (`liveLeft = 1`, `liveJoined = 2`) with bit-exact hash `88928d9ff845aaad`.
- **Archive Segment Pruning (`ArchiveSegmentPurgeTest`):**
  - `AeronArchive.purgeSegments` pruned completed 256 KB `.rec` files strictly below `ackedWatermark` (`4 -> 1` active tail segment, `newStartPos = 1,835,008`) while live-tailing replay delivered all `20,000` frames with `0` loss.
- **15s Redpanda Outage Isolation (`./gradlew kafkaOutageTest`, `BackoffIdleStrategy` CI mode):**
  - `HftProbeAgent` raw IPC p99: `1,050,623 ns` before pause vs. `1,046,015 ns` during the 15s `docker pause` (`0` gaps; ~1.05 ms baseline reflects `BackoffIdleStrategy`'s 1 ms max park period in dev/CI mode, distinct from the `BusySpinIdleStrategy` IPC benchmark above).
  - `BookBuilderAgent` Stream `2001` backpressure during 15s pause: `0`.
  - `EgressBridgeAgent`: `14,132` `Action.ABORT` calls, `0` replay restarts, bounded heap (`29 MB -> 48 MB`).
  - Post-unpause Kafka verification: `50,000` unique L1 + `50,000` unique L2 updates drained with `0` duplicates, `0` gaps, and strictly monotonic `bookSeqNum` per symbol across all 16 partitions.

### Warm Plane (`warm-plane/`)

- **Head-to-Head Conditional Order Benchmark (`go test -bench=. -benchmem ./internal/engine/...`, `50K` tick burst):**

| Standing Orders | `PriceIndexedEngine` (`O(log M + K)`) | `LinearScanEngine` (`O(N)`) | Speedup |
|---|---:|---:|---:|
| `1,000,000` | `50.15 ns/tick` (`19.94M ticks/s`, `0 B/op`, `0 allocs/op`) | `5,590,972 ns/tick` (`178.9 ticks/s`) | `~111,485x` |
| `2,000,000` | `47.17 ns/tick` (`21.20M ticks/s`, `0 B/op`, `0 allocs/op`) | `10,119,203 ns/tick` (`98.82 ticks/s`) | `~214,526x` |

  *Benchmark note (`engine_bench_test.go`): standing orders span `20,000` distinct price buckets per side (`$10..$95` sell-stops, `$105..$190` buy-stops) with ticks oscillating in `$98..$102` (`K = 0` firing so orders remain armed). `PriceIndexedEngine` runs all `50,000 ticks/op`; `LinearScanEngine` samples `100 ticks/op` because `50,000` ticks at `2M` orders (~`10.1 ms/tick`) would take ~8.4 minutes per iteration.*

- **Compound Rule Anchoring (`TestCompoundRuleAnchoringEvaluatesOnlyKCrossedCandidates`):** `10,000` standing orders, `K = 5` price-crossed -> secondary `rollingVol5m` predicate evaluated strictly `5` times.
- **Live Redpanda Rebalance Idempotency (`TestLiveRedpandaRebalanceIdempotency -race`):** `worker1` emitted `40` uncommitted triggers -> rebalance + takeover by `worker2` emitted `40` -> `MockOrderEdge` consumed `80`, suppressed `40` duplicates via `{order_id}:{source_book_seq}`, accepted `40` unique orders (`0` duplicate executions).
- **Conflated Ticker Plant 5s Slow-Client Test (`TestConflatedTickerPlantSlowClientFlatMemory5s -race`):** `1,000,000` ticks over `5.25 s` (`190,432 ticks/s`) into a `10 ms` slow client -> `992,096` ticks conflated in place, `heapBefore = 370 KB`, `heapAfter = 369 KB` (`heapDelta = -1 KB`, `peakDelta = 1 KB`), `0 allocs/op` on `Publish`.

## Architecture Decision Records

- [ADR-001: Aeron IPC, SBE Flyweights, Zero-GC Hot Path, and Media Driver Evolution](docs/adr/001-aeron-ipc-sbe-and-zero-gc-hot-path.md)
- [ADR-002: Golden Seam Egress Isolation, Tagged MDC, and Archive ReplayMerge](docs/adr/002-golden-seam-and-archive-replay-merge.md)
- [ADR-003: Price-Indexed Conditional Order Engine & Conflated Ticker Plant (Go Warm Plane)](docs/adr/003-price-indexed-conditional-orders-go-warm-plane.md)

## Quickstart

```bash
# 1. Generate Java + Go + Rust SBE flyweights from schemas/sbe/marketdata.xml & run all unit/integration tests
make test-all

# 2. Build standalone C aeronmd 1.54.3 & run multi-process Java vs Rust bit-exact conformance
make test-conformance

# 3. Run fair 1M-event Aeron IPC benchmarks (Java embedded, Java -> aeronmd, Rust threads & 2-process -> aeronmd, pinned/isolated cores)
make bench-hot
make bench-hot-aeronmd
make bench-rust
make bench-rust-multiprocess
make bench-isolated

# 4. Run Warm-Plane 1M & 2M standing-order Go benchmarks (O(log M + K) vs O(N))
make bench-warm

# 5. Start Redpanda (16-partition topics) and run live chaos tests
make up
make test-kafka-outage
make test-rebalance
make down
```
