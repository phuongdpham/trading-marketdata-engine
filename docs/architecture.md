# Architecture Reference

This document maps the implemented components, threading boundaries, Aeron/Kafka wire contracts, and failure recovery sequences in `trading-marketdata-engine`.

- **Shared binary contract:** `schemas/sbe/marketdata.xml` (`sbe-tool:1.42.1`, little-endian, fixed-point `int64` ticks scale `10^-4`), generating zero-copy flyweights for Java (`hot-plane/build/generated/sources/sbe`), Rust (`hot-plane-rust/crates/com_tme_sbe`, `#![forbid(unsafe_code)]`), and Go (`warm-plane/pkg/sbe`).
- **ADRs:** [ADR-001](adr/001-aeron-ipc-sbe-and-zero-gc-hot-path.md), [ADR-002](adr/002-golden-seam-and-archive-replay-merge.md), [ADR-003](adr/003-price-indexed-conditional-orders-go-warm-plane.md).

---

## Level 1 — Three Speed Planes & Golden Seam Overview

```mermaid
flowchart TB
    subgraph hot["1. Hot Plane — Java 25 LTS & Rust 2024 (Aeron 1.54.3 / C aeronmd / SBE / /dev/shm)"]
        direction TB
        EX["ExchangeSimAgent\nMoldUDP64 udp:30100\nNAK udp:30101 / Snap tcp:30102"]
        FH["FeedHandler (Java / Rust)\nGap Recovery + SBE tryClaim"]
        HFT["HftProbe (Java / Rust)\nHdrHistogram (Wire + CO)"]
        ARCH["ArchivingMediaDriver / C aeronmd\nSourceLocation.LOCAL (1002 & 2001)"]
        BB["BookBuilder (Java / Rust)\nReplayMerge / PersistentSub\nOrderSlab + SymbolBook"]

        EX -->|"UDP 30100 / 30101 + TCP 30102"| FH
        FH -->|"Stream 1001\naeron:ipc (64m, alias=l3-ipc)"| HFT
        FH -->|"Stream 1002\nMDC fc=tagged,g:101/0"| ARCH
        ARCH -->|"ReplayMerge (manual MDC)\nor PersistentSub (IPC)"| BB
        BB -->|"Stream 2001\naeron:ipc (64m, alias=book-l2-ipc)"| ARCH
    end

    subgraph seam["2. Golden Seam — Backpressure-Isolated Egress (Redpanda / 16 Partitions)"]
        direction LR
        BR["EgressBridgeAgent\nStream 2002 Live-Tail Replay\nAction.ABORT + purgeSegments"]
        L2TOPIC["md.l2.updates.v1\nPartition: symbolId % 16\nKey: aeronPos || bookSeqNum\nVal: Raw SBE L1/L2"]
        TRIGTOPIC["orders.triggers.v1\nPartition: symbolId % 16\nKey: order_id:source_book_seq\nVal: Raw SBE TriggerEvent"]

        BR -->|"acks=all, idempotence, lz4\nmax.block.ms=50"| L2TOPIC
    end

    subgraph warm["3. Warm Plane — Go 1.27 (franz-go, google/btree, Zero RxGo)"]
        direction LR
        CE["PartitionWorkerPool\n1 Partition = 1 Goroutine\nPriceIndexedEngine O(log M + K)"]
        EDGE["MockOrderEdge\nIdempotent Dedup Store\nseenKeys + executedOrderID"]
        TP["ConflatedTickerPlant\nIn-Place Quote Slots\nSize-1 Non-Blocking Wakeup"]
    end

    ARCH -->|"Archive Live-Tail Replay\nstartReplay(ackedWatermark)"| BR
    L2TOPIC -->|"group: conditional-engine-v1"| CE
    L2TOPIC -->|"group: ticker-plant-v1"| TP
    CE -->|"Batched ProduceSync"| TRIGTOPIC
    TRIGTOPIC -->|"franz-go consumer"| EDGE
```

**Key Invariants:**
- `FeedHandler` never waits on slow untagged subscribers (`fc=tagged,g:101/0` + `spiesSimulateConnection(true)`), and `BookBuilder` never suffers Kafka backpressure because `EgressBridgeAgent` live-tails Stream `2001` from Archive (`Stream 2002`) rather than subscribing directly to live IPC.
- Both Java (`hot-plane/`) and Rust (`hot-plane-rust/`) attach to the exact same `/dev/shm` `AERON_DIR` and `marketdata.xml` wire contract, producing bit-exact 64-bit `depthHash` and `fullHash` across separate OS processes.

---

## Level 2 — Internal Threading & Memory Architecture

### 2A. Hot Plane Zero-GC & `AERON_DIR` Driver Seam

```mermaid
flowchart TB
    subgraph driver["Driver Lifecycle Seam (AERON_DIR / EMBEDDED_DRIVER)"]
        direction LR
        DEV["Stage 1 (Dev / CI)\nJava ArchivingMediaDriver\nDEDICATED + non-sparse"]
        PROD["Stage 2/3 (Prod / Verified Local)\nExternal C aeronmd 1.54.3\nisolcpus / OpenOnload / DPDK"]
        SHM["/dev/shm/aeron-tme\nShared Log Buffers + CnC Counters\npreTouchMappedMemory=true"]

        DEV --> SHM
        PROD -.->|"EMBEDDED_DRIVER=false"| SHM
    end

    subgraph row1["Ingress & Probing (Dedicated Single-Writer Threads / Separate OS Processes)"]
        direction LR
        FH["FeedHandler (Java AgentRunner / Rust Bin)\nZero-Alloc UDP + ReorderBuffer (256)\nLive Snapshot FSM -> tryClaim + maxPayload"]
        HFT["HftProbe (Java AgentRunner / Rust Bin)\nSingle-Threaded Idle Conductor Invoker\nNoOpLock + Dual Wire & CO HdrHistogram"]
    end

    subgraph row2["Book Normalization & Egress (Zero-Alloc Slabs + Bounded Ring)"]
        direction LR
        BB["BookBuilder (Java AgentRunner / Rust Bin)\nReplayMerge / PersistentSub (CnC Counters)\nOrderSlab + SymbolBook[] + Atomic Checkpoint"]
        BR["EgressBridgeAgent (Java AgentRunner)\nControlledFragmentAssembler (Stream 2002)\nLock-Free In-Flight Ring + sendGeneration\nContiguous ackedWatermark + purgeSegments"]
    end

    SHM <--> FH
    SHM <--> HFT
    SHM <--> BB
    SHM <--> BR
```

**Key Invariants:**
- Every Hot-Plane agent runs single-threaded with zero `ExecutorService`, zero locks, and zero steady-state allocations (`0` GC pauses in Java over `1M` events; `#![forbid(unsafe_code)]` in Rust `tme-hot` at `3.3 MB` `VmRSS` and `99 ns` wire `p50` across separate OS processes on `isolcpus`).
- `DriverConfig` decouples every client from the Media Driver process via `AERON_DIR`, letting Java and Rust binaries share the same out-of-process C `aeronmd` (`EMBEDDED_DRIVER=false`) with zero application code changes.

---

### 2B. Warm Plane Lock-Free Go Architecture

```mermaid
flowchart TB
    RP["Redpanda / Kafka\nmd.l2.updates.v1 (16 Partitions, symbolId % 16)"]

    subgraph cond["Conditional Order Engine (warm-plane/internal/kafka + engine)"]
        direction TB
        POOL["PartitionWorkerPool (franz-go)\nBlockRebalanceOnPoll() + AutoCommitMarks()"]
        DEC["internal/codec.Decoder\nZero-Copy pkg/sbe Go Flyweights (0 allocs/op)"]
        ENG["PriceIndexedEngine (1 Partition = 1 Goroutine)\nbuyStops (asc) & sellStops (desc) btree.BTreeG\nStop-Market / Stop-Limit / OCO / Compound (K only)"]
        BATCH["Batched Trigger Flush\nReusable outRecs -> ProduceSync(ctx, outRecs...)"]

        POOL -->|"No Inter-Stage Channels"| DEC --> ENG --> BATCH
    end

    subgraph downstream["Downstream Consumers"]
        direction LR
        EDGE["MockOrderEdge (internal/edge)\nConsumes orders.triggers.v1\nDedup: seenKeys + executedOrderID"]
        PLANT["ConflatedTickerPlant (internal/conflation)\nFixed O(clients * symbols) In-Place Slots\nSize-1 Non-Blocking chan struct{} Wakeup"]
    end

    RP --> POOL
    RP --> PLANT
    BATCH -->|"orders.triggers.v1\nKey: order_id:source_book_seq"| EDGE
```

**Key Invariants:**
- Each `partitionRunner` goroutine owns its assigned `symbolId` shards, `codec.Decoder`, `PriceIndexedEngine`, and `outRecs` buffer exclusively — zero RxGo, zero inter-stage Go channels, and `0 allocs/op` on `OnTick` (`47.17 ns/tick` at `2M` standing orders).
- `ConflatedTickerPlant` bounds memory strictly to `O(clients * symbols)` (`heapDelta = -1 KB`, `peakDelta = 1 KB` across `1M` ticks into a `10 ms` slow client), while `MockOrderEdge` enforces `0` duplicate executions across Kafka rebalances.

---

## Level 3 — Critical Failure & Recovery Sequences

### 3A. Hot-Plane Gap Recovery & `BookBuilderAgent` Mid-Stream Kill

```mermaid
sequenceDiagram
    participant EX as ExchangeSim
    participant FH as FeedHandler
    participant AR as ArchiveDriver
    participant BB as BookBuilder

    Note over EX,FH: Part 1 — MoldUDP64 Ingress Gap Recovery
    EX->>FH: MoldUDP64 seq 1..N (UDP 30100)
    alt Small gap (<= 100)
        FH->>FH: Buffer future frames in 256-slot ReorderBuffer
        FH->>EX: Unicast NAK1 [fromSeq, count] (UDP 30101)
        EX->>FH: Retransmit missing frames from 8192-slot ring
        FH->>FH: Drain contiguous sequences monotonically
    else Large gap (> 100)
        FH->>FH: Buffer live UDP frames first
        FH->>EX: Non-blocking TCP SNAP request (TCP 30102)
        EX->>FH: SNR1 (asOfSeqNum + active OrderSlab orders)
        FH->>AR: CancelOrder(0,0) reset sentinel + snapshot AddOrders
        FH->>FH: Discard <= asOfSeqNum, drain > asOfSeqNum
    end

    Note over FH,BB: Part 2 — BookBuilder Kill & ReplayMerge Recovery
    FH->>AR: Publish L3 SBE Stream 1002 (MDC fc=tagged,g:101/0)
    AR->>BB: Live Stream 1002 + periodic BookCheckpoint
    Note over BB: Killed mid-stream (~500K of 1M events)
    FH->>AR: Continues publishing (SourceLocation.LOCAL spy)
    Note over BB: Fresh BookBuilder restarts
    opt BookCheckpoint exists
        BB->>BB: Load archivePos, bookSeqNum, OrderSlab, vol5m
    end
    BB->>AR: Discover Stream 1002 recordingId + sessionId
    BB->>AR: ReplayMerge (manual MDC + pinned session-id)
    AR->>BB: Replay -> ATTEMPT_LIVE_JOIN -> MERGED
    BB->>AR: Resume live & publish L1/L2 to Stream 2001
```

**Key Invariants:**
- Both small-gap unicast NAK (`5/5` drops across Java and 4-process Rust pipelines) and large-gap buffer-live-before-snapshot (`250` consecutive drops) run non-blockingly and produce bit-exact book hashes against the reference book.
- Pinning the recording's `session-id` on `replayChannel` lets `ReplayMerge` converge cleanly to `MERGED`; over `aeron:ipc`, `withPersistentSubscription` with `tether=false` provides equivalent bit-exact recovery plus automatic slow-consumer fallback.

---

### 3B. 15s Redpanda Outage Isolation (Golden Seam)

```mermaid
sequenceDiagram
    participant HFT as HftProbe
    participant BB as BookBuilder
    participant AR as Archive (2001)
    participant BR as EgressBridge
    participant RP as Redpanda

    Note over RP: docker pause tme-redpanda (15s)
    loop Continuous Hot-Plane publishing during pause
        BB->>AR: tryClaim L1/L2 to Stream 2001 (0 backpressure)
        HFT->>HFT: Poll Stream 1001 IPC (p99 flat, 0 gaps)
        AR->>BR: Live-tail replay Stream 2002
        BR-->>AR: inFlight >= maxInFlight -> Action.ABORT (heap flat)
    end
    Note over RP: docker unpause tme-redpanda
    BR->>RP: Drain backlog (acks=all, idempotence, lz4)
    RP-->>BR: Partition ACKs advance contiguous ackedWatermark
    BR->>AR: purgeSegments() strictly below ackedWatermark
```

**Key Invariants:**
- Because `EgressBridgeAgent` tails Stream `2001` via Archive replay rather than subscribing directly to live IPC, `14,132` `Action.ABORT` calls during a 15-second Redpanda pause cause strictly `0` backpressure on `BookBuilderAgent` and flat p99 on `HftProbeAgent` (`1,050,623 ns` before vs. `1,046,015 ns` during), draining `50K` L1 + `50K` L2 with `0` gaps.

---

### 3C. Go Consumer Rebalance & Deterministic Trigger Idempotency

```mermaid
sequenceDiagram
    participant RP as Redpanda
    participant W1 as Go Worker 1
    participant W2 as Go Worker 2
    participant EDGE as MockOrderEdge

    RP->>W1: PollFetches (uncommitted crash simulation)
    W1->>RP: Batched ProduceSync TriggerEvents (order_id:source_book_seq)
    Note over W1,W2: Worker 2 joins group -> rebalance -> Worker 1 exits uncommitted
    RP->>W2: OnPartitionsAssigned -> replay from offset 0
    W2->>RP: Re-emit identical TriggerEvents (order_id:source_book_seq)
    W2->>RP: MarkCommitRecords + CommitMarkedOffsets
    RP->>EDGE: Deliver all 80 raw TriggerEvents
    EDGE->>EDGE: Dedup via seenKeys + one-shot executedOrderID
    Note over EDGE: 40 unique accepted, 40 duplicates suppressed (0 dup executions)
```

**Key Invariants:**
- Deterministic trigger keys `{order_id}:{source_book_seq}` derived strictly from immutable order ID and Kafka `bookSeqNum` guarantee `0` duplicate order executions across consumer crashes, rebalances, and offset rewinds.
