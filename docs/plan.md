# e164hub: implementation plan

**Status:** signed off, revision 6 · **Date:** 2026-12-23 · **Repository:** `github.com/sambitdutta/e164hub` · **Spec:** [`docs/spec.md`](spec.md) · **Tasks:** [`docs/tasks.md`](tasks.md) · Coding follows `docs/tasks.md`.

e164hub:
- reads phone-number records from Kafka;
- stores the latest data for each number in one Iceberg table on GCS, whose schema grows as upstream adds fields;
- answers lookups by phone number over HTTP, in the shape of the API version asked for.

The spec says what must be true and why. This plan says how: the stack, the architecture, the contracts between components, and the order of work. [`docs/tasks.md`](tasks.md) splits it into tasks that can each be built, tested and reviewed on their own.

### Revisions

- **3:** schemas are additive only. One table keeps, for each number, the newest value of each column group (§11).
- **4:** GCS operations cost ≈ $7.1/day instead of ≈ $11.9, and freshness is unchanged (§16, D25).
- **5:** every raw record is accounted for (D26, §6.8, §8.4). A flood of bad records pauses its partition.
- **6 (this one):** a review pass, the reader decision and the task list.
  - **Lookups use the Go reader.** DuckDB leaves the request path but stays as a test oracle and for ad-hoc queries (D18, §10.7).
  - **Garbage collection never slows ingest** (D13, §6.9, I17). franz-go's memory pools take the Kafka client's per-record garbage away, and arenas live outside the Go heap. A writer pod runs at most one GC cycle an hour, with no pause over 1 ms and no drop in throughput during it.
  - **Fixes:**
    - a retried upload whose first attempt succeeded no longer retries forever (§4.4);
    - Kafka control records count as covered, and transactional records pause the partition instead of being read uncommitted (§6.1, §6.8);
    - the message index is checked (§6.1);
    - the lookup heap is capped (§10.5);
    - a lookup that hits a deleted file reloads incrementally (§10.4);
    - numbers in ranges newer than the phone-number library aren't refused (§10.1);
    - freshness is measured in production (§10.4, §15);
    - late descriptors are judged by GCS's clock, not the pod's (§8.1);
    - writers fetch from a replica in their own zone (§6.5, §16.1).
  - **Values are ordered by each record's Kafka timestamp, not its offset** (D27). A recreated or migrated raw topic, late records and replays can't make old values win. Offsets are still used to account for every record.
  - **Day-0 dump:** upstream publishes every number once through Kafka on day 0, holding changes back until it's done, then sends only changes (D28, §11.5). The pipeline and lookups treat it as ordinary traffic.
  - **Majors also run on size** (D29), so lookup filters stay within budget through the dump and long peaks.
  - **No lookup serves stale data** (D31): every lookup pod switches to each new table version at the same moment, a few seconds after its commit, and a pod that falls behind stops serving until it catches up.
  - **Pods autoscale** (D30): writers on lag, compactors on overdue shards, lookups on CPU. The peak rate is unknown, and ingest must keep up as fast as it can (I3).
  - **New open inputs:** I14–I21. I14, I15, I16 and I21 are answered.
  - **Name:** the project is e164hub, at `github.com/sambitdutta/e164hub`. Topics, variables, binaries, consumer groups and table properties follow: `e164hub.*`, `E164HUB_*`, `e164hub-*`.
  - **Format:** §0 gathers the stack, commands, layout, tests, code style and git workflow, moved from §18.3, §18.4 and §22. The contents list gives each section's key points.

## How to read this

**Agents:** read the spec, §0 and the contents list below. Then read only the sections your task in [`docs/tasks.md`](tasks.md) lists.

Every number carries a tag that says where it comes from:

| Tag | Meaning |
|---|---|
| **(You)** | You stated or confirmed it. |
| **(Sample)** | Measured on the sample data, 4 Parquet files of 1,507,297 rows, before it was removed (2026-12-22). Its per-column aggregates are kept in `testdata/sample-profile.json`. |
| **(Calc)** | Arithmetic on tagged inputs, which are shown next to it. |
| **(Est → Sx)** | An estimate. Spike Sx (§19) replaces it with a measurement. |
| **(Default)** | A setting this plan chooses. It is configurable (Appendix B). |

[§2 Open inputs](#2-open-inputs) lists what I can't decide without you. Until you answer, the plan uses the default shown there.

## Contents

Each entry gives the section's key points, so you can tell which sections a task needs.

- [§0 Start here](#0-start-here): the stack and versions, commands, repository layout, tests, code style, git and task workflow, and the shared contracts. Every task needs it.
- [§1 Decisions](#1-decisions): D1–D31, what is settled and who settled it.
- [§2 Open inputs](#2-open-inputs): I1–I21, and the default to build against until each is answered. Code built on a default is marked `OPEN(Ix)`.
- [§3 Sizing](#3-sizing): 116k rows/s average and ≈ 350k peak; ≈ 115 B per stored row; ≈ 0.86 TB base; one 3–5 MB L0 file per partition a minute; 1,000 lookups/s at peak.
- [§4 Architecture](#4-architecture): writers → GCS and `e164hub.files` → committer → table metadata, `e164hub.commits` and `e164hub.compaction` → compactors; lookups need only GCS. Components, topics and the GCS layout.
- [§5 Tables and files](#5-tables-and-files): one Iceberg v2 table `phone`, `identity(phone_shard)`, rows sorted by `phone_token`; system columns and field IDs; protobuf → Iceberg types; Parquet layout and bloom filters; one shared L0 manifest plus one manifest per shard.
- [§6 Writer](#6-writer): the per-record path, which never allocates; mmap'd arenas; closing a file (sort, merge, encode, upload, descriptor, offset commit); backpressure; rebalancing; the descriptor message; accounting for every offset; no GC pauses (§6.9).
- [§7 Parquet encoder and reader](#7-parquet-encoder-and-reader): our own allocation-free encoder and reader for flat schemas; PLAIN, zstd, split-block bloom filters, a hand-written Thrift footer.
- [§8 Committer](#8-committer): the 15 s commit cycle; validation; schema changes; create-only-if-absent metadata; announcements and shard events; skip files and the gap check.
- [§9 Compactor](#9-compactor): shards owned through a Kafka group; minor (L0 → L1) and major (→ 512 MB base files) jobs; k-way merge by column group; streaming reads and uploads.
- [§10 Lookup service](#10-lookup-service): the API; ≈ 1.10 GCS reads per lookup; the in-memory index; all pods switch versions together and never serve a stale one (D31); freshness ≤ 82 s; startup without Kafka; availability; why the reader is Go (§10.7).
- [§11 Schema versions](#11-schema-versions): additive schemas only; column groups; the merge-by-group rule every stage uses, with a worked example; rolling out a new version; the day-0 dump.
- [§12 Security and PII](#12-security-and-pii): numbers arrive and are stored only as phone tokens (AES-256, computed upstream); `elected_name` sealed upstream with XChaCha20-Poly1305; lookups return both decrypted; keys from env vars.
- [§13 Fencing and garbage collection](#13-fencing-and-garbage-collection): what stops stale processes from doing harm; when replaced, expired and orphaned files are deleted.
- [§14 Failures and recovery](#14-failures-and-recovery): each failure, what happens, and how it recovers.
- [§15 Observability](#15-observability): metrics and alert thresholds (spec F8).
- [§16 Cost](#16-cost): ≈ $8.4/day of GCS; what drives it; freshness knobs and their price.
- [§17 Local development and tests](#17-local-development-and-tests): the docker-compose stack; every kind of test, mapped to the spec's success criteria.
- [§18 Repository changes](#18-repository-changes): what to delete and what to keep.
- [§19 Spikes](#19-spikes): S1–S7, each with a pass mark and what changes if it fails.
- [§20 Phases](#20-phases): phases 0–7, what each delivers and when it's done.
- [§21 Risks](#21-risks).
- [Appendix A. Alternatives considered](#appendix-a-alternatives-considered), and why not.
- [Appendix B. Configuration](#appendix-b-configuration): every env var, with its default.

---

## 0. Start here

Everything in §0 is a **(Default)**: the repository has no conventions to copy yet, so change what you don't like. The spec's Always, Ask first and Never lists apply to all work.

### 0.1 Stack

| Part | Choice | Version |
|---|---|---|
| Language | Go | `go 1.27` with `toolchain go1.27.5`, the latest stable release (D24). The local 1.26.3 toolchain downloads 1.27.5 by itself (`GOTOOLCHAIN=auto`); CI and images pin 1.27.5. |
| Kafka client | `github.com/twmb/franz-go` (`kgo`) | v1.22.4 (2026-12-02) or later. §6.9 needs `WithPools` and `Record.Recycle` (v1.19) and `MaxDecompressBatchBytes` (v1.22). |
| Parquet compression | `github.com/klauspost/compress/zstd` | |
| Bloom filter hashing | `github.com/cespare/xxhash/v2` | |
| Name encryption | `golang.org/x/crypto/chacha20poly1305` | |
| mmap | `golang.org/x/sys/unix` | |
| Payload decoding | `google.golang.org/protobuf/encoding/protowire` | |
| Compiling registry schemas | `github.com/bufbuild/protocompile` | |
| Lookup normalization | `github.com/nyaruka/phonenumbers` | |
| Lookup authentication (production) | `github.com/coreos/go-oidc/v3` | verifies OIDC tokens from any standard identity provider (I10) |
| Per-caller rate limits | `golang.org/x/time/rate` | |
| Manifests | `github.com/hamba/avro/v2` (already present) or `iceberg-go` | S3 decides |
| GCS | `cloud.google.com/go/storage` | already present |
| Metrics | `github.com/prometheus/client_golang` | |
| Logging | `log/slog` | standard library |
| Messages on our topics | `protoc-gen-go`, run through `buf generate` | dev tool only; the generated code is committed |
| Table and files | Iceberg v2; Parquet with data page v1 and zstd | |
| Production Kafka | Redpanda BYOC, three zones in asia-south1 (I19) | v25.3 or later, for Kafka topic IDs (KIP-516, §8.1) and `message.timestamp.before/after.max.ms` (§4.3), and a release with the fix for TSB-2025-31 (batches with a bogus timestamp deleting tiered-storage data). Tiered storage on, to a GCS bucket in our project (I6). |
| Local stack | fake-gcs-server; Redpanda as the Kafka broker; Karapace 6.2.x as the schema registry (D16) | pinned in `deploy/docker-compose.yml` |
| Autoscaling | Kubernetes HorizontalPodAutoscaler with `prometheus-adapter` for custom metrics (D30) | pinned in `deploy/k8s/` |
| CI | GitHub Actions on GitHub-hosted runners (I20) | |
| Independent readers in tests | parquet-go (Go); pyarrow, DuckDB with its `iceberg` extension, and pyiceberg (Python) | pinned in `testdata/requirements.txt` |

**Module path:** `github.com/sambitdutta/e164hub` (repository `git@github.com:sambitdutta/e164hub.git`). A row without a version uses the latest stable release on the day task T1.2 pins it in `go.mod`; T1.2 then writes the version into this table.

**Remove:**
- `parquet-go` from runtime code (it stays in tests as an independent reader);
- `go-slab`;
- `twmb/murmur3`;
- `klog`, replaced by `log/slog`.

Adding anything not in this table needs your OK first (spec: Ask first).

### 0.2 Commands

`scripts/check.sh` runs the first five. Run it before every commit (spec: Always).

| Task | Command | Works |
|---|---|---|
| Build | `go build ./...` | Today |
| Format | `gofmt -l cmd internal` (must print nothing) | Today |
| Vet | `go vet ./...` | Today |
| Unit, property and allocation tests | `go test ./...` | Today, but there are no tests yet |
| Race detector | `go test -race ./...` | Today, but there are no tests yet |
| All of the above | `scripts/check.sh` | From T1.2 |
| Start the local stack (§17.1) | `docker compose -f deploy/docker-compose.yml up -d --wait` | From T1.15 |
| Python readers for compatibility tests | `python3 -m pip install -r testdata/requirements.txt` | From T2.6 |
| Tests that need the local stack | `go test -tags=e2e ./...` | From T1.15 |
| One package's allocation tests | `go test -run Allocs ./internal/<package>/` | From Phase 1 |

### 0.3 Layout

```
cmd/
  e164hub-writer/
  e164hub-committer/
  e164hub-compactor/
  e164hub-lookup/
  e164hub-loadgen/        dev and tests only
internal/
  config/                  env vars, validated at startup
  e164/                    token check (writer), normalization to E.164 (lookup), murmur2 shard
  pii/                     phone tokens (AES-256), XChaCha20-Poly1305, KeyProvider
  wire/                    Confluent framing, protowire decoder tables
  registry/                schema registry client (by ID, ID → subject version, subject history), protocompile
  tableschema/             proto → Iceberg schema, field IDs, type mapping, additivity check, column groups
  groupmerge/              the merge-by-group rule (§11.3), shared by writer, compactor and lookup
  arena/                   mmap'd arenas and the pool
  parquetenc/              Parquet encoder
  parquetread/             Parquet reader for our own files
  gcs/                     conditional create, generation match, ranged reads, listing, request counting
  kafka/                   franz-go setup, memory pools, topic names, message types
  iceberg/                 metadata.json, manifests, manifest lists
  writer/                  consume loop, file close, accounting
  committer/
  compactor/               scheduling, merge
  lookup/                  index, reader, hedging, HTTP API
  observability/           metrics, runtime GC metrics, PII-safe logging
  testutil/                conformance-case loader and test helpers
proto/e164hub/v1/          descriptor.proto, commit.proto, compaction.proto (our topics)
proto/e164hub/phone/v1/    phone_profile.proto: the raw topic's message (I1)
testdata/                  test-only schema versions (schemas/), golden files, requirements.txt
testdata/conformance/      language-independent cases: records in, rows and /vN answers out (§17.2)
spikes/                    Phase 0 spike code; production code never imports it
test/e2e/                  end-to-end, chaos, privacy and availability tests (build tag e2e)
scripts/check.sh           the §0.2 checks
deploy/                    docker-compose.yml; k8s/, monitoring/, perf/ and soak/
docs/spec.md, docs/plan.md, docs/tasks.md
docs/runbooks/
```

### 0.4 Tests

- Use the standard `testing` package, with `_test.go` files next to the code and golden files in `testdata/`.
- Tests that need the local stack carry the build tag `e2e`.
- Name the requirement a test covers in the comment above it.
- Behavior that several stages share (the merge rule, the `/vN` answers) is checked against the cases in `testdata/conformance/`, never against expectations copied into each test.
- Test data is synthetic. Numbers use country code 999, which ITU has reserved and never assigned, e.g. the key `+999000000001`; names are made up. Other columns are drawn to match `testdata/sample-profile.json`, which holds only aggregates: null and zero fractions, ranges, distinct counts and string lengths. Real numbers and names never enter the repository.
- There is no coverage percentage. Instead, every success criterion in `docs/spec.md` needs at least one test (§17.2).

### 0.5 Code style

- Hot-path functions append to a slice the caller owns, and an allocation test proves it.
- On the hot path: no `fmt`, no `sort.Slice`, no closures or interfaces that escape, no `WithLabelValues` (resolve metric children at startup), no logging per record (§6.9).
- Doc comments say what the caller must know. Other comments give a reason the code can't show.
- Log with `log/slog`. Wrap errors with `%w`. Neither may contain a number, name, payload or key (§12.3).

```go
// Tokenizer turns numbers into phone tokens (D32). It isn't safe for concurrent use.
type Tokenizer struct {
	block cipher.Block // AES-256
	in    [16]byte
}

// AppendToken appends the token of number to dst and returns the extended slice.
// number must already be in E.164: "+" and at most 15 digits. It doesn't
// allocate if dst has room for 16 more bytes.
func (t *Tokenizer) AppendToken(dst, number []byte) []byte {
	t.in = [16]byte{}
	copy(t.in[:], number) // zero padding is unambiguous: E.164 has no 0x00 bytes
	dst = slices.Grow(dst, 16)
	n := len(dst)
	dst = dst[:n+16]
	t.block.Encrypt(dst[n:], t.in[:])
	return dst
}

// N5: the per-request path doesn't allocate.
func TestAppendTokenAllocs(t *testing.T) {
	b, err := aes.NewCipher(make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	tk := &Tokenizer{block: b}
	dst := make([]byte, 0, 16)
	number := []byte("+999000000001")
	if n := testing.AllocsPerRun(1000, func() { tk.AppendToken(dst, number) }); n != 0 {
		t.Errorf("AppendToken allocates %v times per call, want 0", n)
	}
}```

### 0.6 Git, pull requests and tasks

- **One task, one branch, one pull request.** Tasks are in [`docs/tasks.md`](tasks.md). Start one only when the tasks it needs are merged.
- **Branch:** `phase-<n>/<task id>-<topic>`, e.g. `phase-1/t1.6-e164`.
- **Commit message:** `<package>: <what changed>`, e.g. `e164: reject keys longer than 15 digits`. The body says why and cites requirement IDs.
- **Pull request:** names the task, lists the requirement IDs it covers and the checks that ran, and goes through the task's acceptance criteria one by one, marking any that aren't met or weren't tested.
- **Files:** a task changes only the paths it lists. If it needs another path, ask; two tasks in flight never share a path.
- **Done** means: every acceptance criterion has a passing test or a recorded measurement, `scripts/check.sh` passes, and the PR is approved.

### 0.7 Shared contracts

Ask before changing any of these (spec: Ask first). A task that needs a change stops and says so.

- Topics and their settings: §4.3.
- Messages: the descriptor (§6.7) and the committer's messages (§8.3).
- The GCS object layout: §4.4.
- The table: columns, field IDs, properties and manifests (§5); the Parquet files (§5.4, §7); skip files (§8.4).
- The HTTP API: §10.1.
- Configuration: Appendix B.
- The conformance cases in `testdata/conformance/`.

---

## 1. Decisions

| # | Decision | Source |
|---|---|---|
| D1 | Volume: 10B changed records/day; 7–8B distinct numbers. Numbers never change; only their values do. | You |
| D2 | "Version" means schema version. Each number keeps one row. For each column group (§11.2), the row holds the values of the newest record (highest Kafka offset) that carried that group. There is no record history. | You (latest data; older records keep newer columns); review (groups) |
| D3 | The raw topic has 256 partitions, fixed forever. Producers key by the phone token (D32) and use the murmur2 partitioner. | You |
| D4 | 1 Kafka partition = 1 table shard = 1 path prefix `phone_shard=NNN`, so 256 shards. | You |
| D5 | Messages are protobuf in Confluent wire format: magic byte `0x00`, 4-byte schema ID, message indexes, payload. Producers normally use one schema version at a time. | You |
| D6 | One Iceberg **v2** table, `phone`, with a GCS-only catalog. Its schema grows by adding columns: each new protobuf field becomes a new column. | You (v2, GCS-only, additive schemas); review (one table) |
| D7 | `/vN` returns the number's latest data in vN's columns. Columns added after vN are left out. vN columns that no record has set yet are null. The response says which version wrote the newest record. | You |
| D8 | Upstream does not re-publish on a schema upgrade. Older-schema records may still arrive at any time; they update only the columns they carry, and newer columns keep their values. | You |
| D9 | Write model: append-only files plus tiered copy-on-write compaction. No Iceberg delete files. | Review |
| D10 | Freshness: as soon as possible, with no cache tier in front. Once a change is committed, every lookup reflects it from its version's switch time (D31). Kafka to switch is ≤ 82 s worst case, ≈ 45 s typical (§10.4); §16.3 prices the knobs that would make it fresher. **Target (spec N3): p99 ≤ 120 s**, which leaves ≈ 38 s over the calculated worst case for slow uploads, retries and a missed commit cycle. | You (requirement and target, 2026-12-22); Calc §10.4 |
| D11 | Lookup SLO: p99 < 100 ms at up to 1,000 requests/s. Peaks are 10× the 100/s average. | You |
| D12 | Writers run as a Kubernetes Deployment with no static membership. They use cooperative-sticky rebalancing and at-least-once delivery with idempotent rows, without Kafka transactions. | You (Deployment); review (rest) |
| D13 | Writer pods have a 4 GiB limit and run with `GOGC=off` + `GOMEMLIMIT`. Neither the per-record path nor Parquet file creation may allocate. Ingest has no GC pauses that matter: the rest of the writer allocates so little that a GC cycle runs at most once an hour per pod at peak, and none pauses for more than 1 ms (§6.9, I17). | You (no allocations; no GC pauses); review (the numbers) |
| D14 | Numbers never appear in plaintext on Kafka or in storage, only as phone tokens (D32). `elected_name` arrives encrypted by upstream (D33). Lookups decrypt both the number and the name in their answer. For the POC, keys come from env vars (Vault later). There is no erasure requirement. | You |
| D15 | Lookup pods learn about new commits from a Kafka topic, with no Pub/Sub. The only poll is a read of `version-hint.text` every 30 s, a safety net for a missed announcement (D31). | You; the safety net and its 30-s interval, you (2026-12-22) |
| D16 | Local development uses fake-gcs-server for GCS and Karapace as the protobuf schema registry. | You |
| D17 | Replace most of `internal/` behind new interfaces and remove the committed binaries. | You |
| D18 | **Lookups use our own Go Parquet reader.** DuckDB is not in the request path. It reads the table in tests, which checks our reader and our metadata, and it serves ad-hoc queries (§10.7). | You (DuckDB only if it reads Iceberg itself; pick one approach); review, revision 6 (Go) |
| D19 | One open file per partition. A record whose schema has more columns than the open file closes it and starts a wider file. Older-schema records go into the open file. | You (one file); review (rest) |
| D20 | No topic for rejected records. Bad records can't be processed: they are skipped, recorded (D26), logged (partition, offset, reason; never the key or payload) and alerted. If the fault was ours, recovery is rewinding the partition; if it was the producer's, the skip is final. | You |
| D21 | *Withdrawn in revision 3.* It ordered old-table and new-table compaction; with one table there is no old table. | — |
| D22 | Schema changes are additive only: fields are added, never removed, renamed, renumbered or retyped. e164hub checks each new schema against the registry history. A violation pauses the partition and alerts; nothing is skipped. | You (additive); review (enforcement) |
| D23 | Region asia-south1 for the bucket and every pod. The lookup API is as available as GCS regional Standard storage there. Apart from GCS outages, losing a pod or a zone, a deploy, or a Kafka outage must not take it down. | You |
| D24 | Go: the latest stable release, 1.27.5 as of 2026-12-10. | You |
| D25 | GCS operations are kept down by the storage layout:<br>• one shared manifest holds every shard's L0 files; each shard's own manifest holds only its L1 and base files (§5.5);<br>• base files are 512 MB, each written with one resumable upload and read with one streaming GET (§9);<br>• L0 and L1 bloom filters use 14 bits per key (§5.4).<br>Freshness is unchanged. One L0 file per writer pod was considered and rejected (Appendix A). | You (cut Class A and B; layout only); review (how) |
| D26 | **Every raw offset is accounted for:** ingested, or recorded as skipped. Writers report coverage and skips with each file (§6.8). The committer saves the skips as small files on GCS and alerts on gaps (§8.4). When bad records become frequent, the partition pauses instead. | You (account for all; skip files on GCS; pause); review (how) |
| D27 | **Values are ordered by each record's Kafka timestamp (`CreateTime`), never by its offset.** `src_order` and every `_ord_k` (§5.2) store an int64 *order key*, `timestamp in ms × 2²⁰ + (Kafka offset mod 2²⁰)`, which fits until the year 2248. A later millisecond always wins; the low bits only break ties between two records of one number stamped in the same millisecond, which sit in one partition in the order they arrived. Records can then come in any order: late, replayed, rewound, or copied onto a new or recreated topic. Kafka offsets are still used to account for every record (§8.4). For this to be right, a record carrying newer state must always have a later timestamp (I15). | You (2026-12-22) |
| D28 | **Day-0 dump through Kafka.** On day 0 upstream publishes every number once on the raw topic, with the schema, keys and partitioner of ordinary changes, and holds changes back until the dump is published. After that it sends only changes. Every component, lookups included, treats the dump as ordinary traffic (§11.5). | You (2026-12-22) |
| D29 | **Majors also run on size.** A shard's major also starts once its recent files hold more rows than its share of the lookup filter budget (≈ 2.4M rows: 625M ÷ 256, §10.3), but no sooner than 30 min after its last one (§9.2). Filters then stay within budget at up to 3× the average rate, the day-0 dump included (§11.5). During the dump that takes ≈ 4–7 of the compactors' 8 cores, since the base is small then (Est). A 3× peak lasting hours after go-live would need ≈ 7–11 cores, so compactors scale out (D30). | Review; you approved (2026-12-22) |
| D30 | **Pods autoscale** with Kubernetes HorizontalPodAutoscalers on Prometheus metrics (§0.1). **Writers:** 8 to 64 pods, on the largest `writer_consumer_lag_seconds` (target 30 s) and CPU (target 60%, so a GC cycle's marking fits in the headroom, §6.9). They scale up within a minute and down only after 15 min stable, one pod at a time, because each move flushes the moved partitions' open files (§6.4). **Compactors:** 2 to 8 pods, on `compactor_overdue_shards`, the shards whose job is due but not running (§9.1). **Lookups:** 3 (one per zone) to 9, on CPU (target 60%). GKE's cluster autoscaler adds nodes. The ceilings are Redpanda's throughput and the 256 partitions: more than 256 writer pods would sit idle. | You (I3: as fast as possible, 2026-12-22); review (policy) |
| D31 | **Lookups switch versions together, and never serve a stale one.** Each announcement carries `activate_at_ms`: the commit time plus `E164HUB_ACTIVATION_DELAY` (5 s). Every lookup pod loads the version in the background and swaps it in at that moment, by its own clock, so all pods change within their clock skew. A pod that hasn't loaded a version whose switch time has passed fails its readiness probe and gets no new requests until it catches up. Pods also read `version-hint.text` every 30 s, so a missed announcement, which takes Kafka trouble, leaves a pod at most ≈ 30 s behind; it swaps the version in once loaded, without failing readiness, and the change still shows within the 120-s target (spec N3). If every pod falls behind, which only GCS trouble can cause, lookups fail instead of answering from an old version (spec N3, N8). | You ("committed, all pods switch", 2026-12-22) |
| D32 | **The Kafka key is a phone token, computed upstream.** Upstream writes the number in E.164 (`+` and up to 15 digits, at most 16 bytes), pads it with zero bytes to one 16-byte block, and encrypts that block with AES-256 under a secret key. The 16 raw bytes are the Kafka key and the row's ID, `phone_token`.<br>• **Unique by construction:** AES is a permutation, so two numbers never share a token. A 128-bit hash would only make a collision unlikely (≈ 10⁻¹⁹ across 7.5B numbers).<br>• **No weaker than HMAC:** with the key, a token is decrypted; an HMAC is reversed by trying every number, which takes seconds per country. Without the key, neither can be.<br>• **Who holds the key:** upstream producers and lookup pods (§12.1). Writers, the committer and the compactor never see a number.<br>• **The price:** writers can't check that a producer normalized the number or used the right key; a wrong token is stored where no lookup finds it. The check before the day-0 dump (T7.7) and the shared test vectors (`testdata/token_vectors.json`) catch this before go-live.<br>• **Replaces** revision 6's HMAC-SHA256 computed by writers, and saves 16 B per row. | You (2026-12-22): numbers are personal data and must not travel on Kafka in plaintext; you chose AES over a 128-bit hash |
| D33 | **Upstream also seals `elected_name`** before sending, in the §12.2 format, with the record's phone token as associated data. The field is `bytes` in the message. Writers copy it and check only its framing; the compactor copies it; lookups open it.<br>• With D32, writers, the committer and the compactor hold no secret at all, and the raw topic carries nothing readable.<br>• **The price:** producers hold a second secret, and need XChaCha20-Poly1305, which most standard libraries lack (§12.2). A value sealed with the wrong key or token is found only when a lookup fails to open it (§14). | You (2026-12-22) |

## 2. Open inputs

| # | What I need | Why it matters | Default until you answer |
|---|---|---|---|
| I1 | The real `.proto` file(s) and the registry subject name | They define the column list and types, which fields hold the number and the name, and whether the message is flat. The subject's version history defines the column groups (§11.2). | **Answered (2026-12-22): upstream publishes `e164hub.phone.v1.PhoneProfile`** (`proto/e164hub/phone/v1/phone_profile.proto`), derived from the sample's columns: 40 flat fields, `elected_name` the only personal one. The sample's `phone_number` (the Kafka key carries it), `ds` and `partition_batch` (they look like artifacts of the batch export) are not fields (you confirmed). `spammer` is always sent, true or false; the sample left it empty for false. Subject: `e164hub.phone-profiles-value`, Confluent's default naming for the raw topic (I5). |
| I2 | The exact bytes of the Kafka key | The lookup must rebuild them byte for byte, or the token and the shard won't match. | **Answered (2026-12-22):** the key is the 16-byte phone token (D32), sent as raw bytes, not through the registry. Before encryption, the number is E.164 with the `+`: ASCII `+`, then the country code and the subscriber number, digits only, no spaces or dashes, at most 15 digits, the first not 0. Example: `+999000000001`. Numbers can be from any country. Every producer uses this form, the day-0 dump included. |
| I3 | Peak ingest rate, and how long peaks last | Sets writer pod count and arena pool size, and how far compactors scale (D29 needs ≈ 7–11 cores during a 3× peak that lasts hours). | **Answered (2026-12-22): unknown; ingest must keep up as fast as it can.** Pods autoscale (D30). 3× average ≈ 350k rows/s stays the sizing default for minimum pod counts and tests. |
| I4 | GCP region of the bucket and pods | Sets GCS latency (S2) and prices. Pods must be in the bucket's region. | **Answered:** asia-south1 (D23) |
| I5 | Kafka version, the raw topic's name, whether we may create topics and set `message.timestamp.type`, and whether upstream producers use Kafka transactions | Needed for the topics in §4.3. Reading a transactional topic uncommitted could ingest records that were later aborted, and aborted records leave offset gaps the gap check would report (§8.4). | **Answered (2026-12-22):** Redpanda BYOC v25.3+ (I19). The raw topic is `e164hub.phone-profiles`, and we create it and own its settings (§4.3); upstream producers may only write to it, with `acks=all`. Upstream doesn't use transactions. A transactional record still pauses its partition and alerts (§6.1), so turning them on later is loud, not silent; reading them would need a short design addendum. |
| I6 | Raw topic retention | Sets the longest writer outage we can recover from, and the window for re-ingesting skipped records (§6.1). Upstream never re-sends a change, so the raw topic is the only place to read a record again. | **Answered (2026-12-22): 7 days, with Redpanda's tiered storage.** Only the last 6 h stay on broker disks; older segments are kept as one copy in a GCS bucket in our project (§4.3). Storage ≈ $6–19/day (§16.2). |
| I7 | Schema registry compatibility mode | We enforce additivity ourselves (D22), because protobuf compatibility modes allow removing fields. Karapace, for example, accepts a dropped or renamed field in every mode. A strict mode only catches a bad schema earlier, at registration. | **Answered (2026-12-22):** local Karapace runs `FULL_TRANSITIVE`. For production, ask for the same when the registry is chosen (I12), but it isn't required: our own check (D22) is what protects ingest. |
| I8 | Whether nullable fields use proto3 `optional` or wrapper types | Plain proto3 scalars can't be null: an absent value arrives as 0, "" or false. | **Answered (2026-12-22):** every `PhoneProfile` field is proto3 `optional`, or a `google.type.Date`, so any of them can be null. Wrappers would cost bytes and a nested message per value; the decoder still accepts them (§5.3). |
| I9 | Any PII fields besides the number and `elected_name` | Each one needs encrypting (§12.2). | **Answered (2026-12-22):** none. `elected_name` is the only sealed field; the other 39 are stored in plaintext. |
| I10 | Lookup API authentication and rate limits | Unlimited lookups let someone enumerate numbers, and every answer holds a number and a name (D32, D33). | **Answered (2026-12-22):** callers are authenticated external users. Production checks each request's token and limits each caller (§10.1); local development and dev environments run without either. |
| I11 | Your OK on D18 | Shapes the lookup service. | **Answered:** the Go reader (D18, revision 6) |
| I12 | Which schema registry (product and version), who runs it, and how we authenticate | We need two calls beyond "fetch schema by ID": the subject and version of an ID, and a subject's versions (§11.2, S7). A production registry usually needs credentials. | **Answered (2026-12-22): not decided by us.** Local development uses Karapace (D16), which has every call we need. Code targets the Confluent-compatible API, with basic auth from env vars when set, so any compatible production registry works; S7 criterion 4 runs once it is known, and the fallback covers a missing ID-to-version call. |
| I13 | *Withdrawn in revision 6.* It asked whether lookup pods may hold GCS HMAC keys, which only DuckDB needed. DuckDB is no longer in the request path (D18). | — | — |
| I14 | How the table gets the numbers that don't change after go-live | Upstream never re-publishes changes, and the raw topic keeps 7 days (I6). Without an initial load, every number that hasn't changed since go-live would return 404. | **Answered (2026-12-22):** upstream publishes a full dump of every number through Kafka on day 0, then only changes (D28, §11.5) |
| I15 | What orders records | The merge keeps the highest order key (D27), so a record carrying newer state must always have a later timestamp. | **Answered (2026-12-22):** the Kafka record timestamp, with the raw topic set to `CreateTime`. Several upstream processes may publish changes for one number, and the dump goes through the same producers. That holds if (a) producers' clocks are kept in sync, since a change sent by a lagging clock within the skew of an earlier one loses to it, and (b) every record is stamped when it is sent, the Kafka client's default, so held-back changes are stamped after every dump record (§11.5). |
| I16 | What "fixed" means for a refused schema (spec F5) | Records keep the schema ID they were produced with, so fixing the registry doesn't change them. | **Answered (2026-12-22):** upstream re-publishes the affected numbers under a corrected schema. An operator, with your approval, moves past the waiting records and closes them as `ACCEPTED_LOSS` (§14). The move-past can come before the re-publish, to unblock other producers' records in the same partitions. |
| I17 | What "no GC pauses" means (spec N5) | Go can't promise zero cycles: anything that allocates, such as fetch requests to Kafka, HTTP calls to GCS or a metrics scrape, eventually starts one. | **Answered (2026-12-22): GC must never slow ingest, arenas included.** Arenas are mmap'd outside the Go heap and hold no pointers, so the collector never scans, moves or frees them (§6.2). Test: at 2× per-pod peak, at most one cycle per pod per hour, no pause over 1 ms, and records/s during a cycle within 5% of the rate around it (§6.9). |
| I18 | Which client libraries the producers use, and their partitioner settings | Kafka's Java client and franz-go hash keys with murmur2 by default. librdkafka, and the clients built on it, default to CRC32 (`consistent_random`), and sarama to FNV-1a. A producer on another partitioner sends records to the wrong partition. The writer skips them, and the flood rule then pauses the partition (§6.8). | **Answered (2026-12-22):** every producer uses murmur2. Before the day-0 dump, each producer sends test keys and `e164hub-partcheck` confirms where they land (T7.7). |
| I19 | Where the Kafka brokers run, and how cross-zone traffic is kept down | Every byte Kafka moves between zones is billed at ≈ $0.01/GB, VPC peering or not (§16.1). | **Answered (2026-12-22):** Redpanda BYOC in our own GCP project, across asia-south1's three zones (needed for failover). Upstream producers compress with zstd. Cloud Topics isn't in the plan, so replication between brokers stays. Follower fetching: `enable_rack_awareness` on, each broker's `rack` set to its zone, writers send their zone (§6.5). Upstream producers run in all three zones, so leader pinning doesn't help: their writes to leaders in other zones stay billed (§16.2). |
| I20 | Code host and CI system | The repository has no remote and no CI. T1.2 needs CI to run the §0.2 checks on every pull request. | **Answered (2026-12-22):** GitHub, with GitHub Actions on GitHub-hosted runners calling `scripts/check.sh`. Standard runners are small and shared, so timing results there are noisy: PRs run the checks, allocation tests (exact anywhere) and the local e2e stack; the 1-hour GC soak (T4.7) runs nightly on a larger runner or a GCP VM. |
| I21 | For the day-0 dump: are changes held back until it is fully published, and does it use the raw topic, schema, keys and partitioner of ordinary changes? | Needed for the dump's size and timing (§11.5). | **Answered (2026-12-22):** yes, changes are held back until the dump is published; same topic, schema, keys and partitioner (D28) |

## 3. Sizing

Inputs: 10B changes/day (You), 7.5B numbers (You, midpoint of 7–8B), 256 partitions (You). Row sizes are estimates (Est → S4).

### 3.1 Rates

| Quantity | Value | Basis |
|---|---|---|
| Average | 115,741 rows/s | Calc: 10B ÷ 86,400 s |
| Peak | ≈ 350,000 rows/s | Default (I3): 3× average |
| Per partition, average | 452 rows/s | Calc: 115,741 ÷ 256 |
| Per partition, peak | 1,356 rows/s | Calc |
| Day-0 dump | 7–8B records once; ≈ 6 h at ≈ 350k rows/s | Calc: 7.5B ÷ 350k (§11.5) |

### 3.2 Row size

| Quantity | Value | Basis |
|---|---|---|
| Sample data | 48.8 B/row compressed (Snappy), 43 columns, plaintext 12-digit number | Sample: 18.4 MB ÷ 377,065 rows |
| Row in writer memory | ≈ 394 B | Est → S4: 31 doubles (248 B) + 3 int64 (24) + 4 dates (16) + 1 bool + token (16) + system columns (~32) + strings including the encrypted name (~55) |
| Row in Parquet (zstd) | ≈ 99 B | Est → S4: sample 48.8 B + token 16 B + 41 B encryption overhead (both incompressible) − plaintext number (~6–7 B). Sizes and costs elsewhere in this plan still use the earlier 410 B and 115 B, so they are up to ≈ 14% high until S4 measures them. |
| Each column group after the first | + ≈ 5–8 B per row | Est → S4: its `_ord_k` order column (§5.2), plus whatever its new fields hold |

### 3.3 Storage

| Quantity | Value | Basis |
|---|---|---|
| Base (one row per number) | ≈ 0.86 TB, + ≈ 40–60 GB per added group's offset column | Calc: 7.5B × 115 B; 7.5B × 5–8 B |
| Base per shard | ≈ 3.37 GB, 29.3M numbers | Calc: ÷ 256 |
| New writer data per day | ≈ 1.15 TB | Calc: 10B × 115 B |

### 3.4 Files

| File | Size | How many | Basis |
|---|---|---|---|
| L0, written by a writer per partition | ≈ 3.1 MB on average (27k rows in 60 s); ≈ 4.7 MB at peak (arena full after ~30 s) | 256 per minute | Calc |
| L1, a minor compaction of ~10 L0 files | ≈ 31 MB | 256 per 10 min | Calc |
| Base file, from major compaction | 512 MB (D25) | ≈ 7 per shard, ≈ 1.8k in all | Default (512 MB, Iceberg's default target size); Calc: 3.37 GB ÷ 512 MB |
| Row group, in every tier | ≈ 1 MB compressed (≈ 9k rows) | ≈ 862k in the base, ≈ 512 per base file | Default; Calc |
| Page | 64 KiB uncompressed | — | Default |

### 3.5 Lookups

| Quantity | Value | Basis |
|---|---|---|
| Requests | 100/s average, 1,000/s peak | You |
| GCS reads at peak | ≈ 1,100/s, ≈ 1.1 GB/s | Calc: 1,000 × 1.10 reads (§10.2) × ≈ 1 MB row group |
| Lookup CPU at peak | ≈ 4–6 cores in all: TLS and zstd for ≈ 1.1 GB/s, plus binary search, decryption and JSON | Est → S2 |

---

## 4. Architecture

### 4.1 Data flow

```
upstream producers  (key = phone token, D32; murmur2, 256 partitions)
        │
        ▼
raw topic ─────────────► writer pods ─── 1. upload L0 Parquet ──────────────► GCS
                         (group e164hub-writer)
                              ├── 2. descriptor + offsets covered ─► e164hub.files
                              └── 3. commit raw offsets

e164hub.files ────────► committer (1 active of 2) ─ manifests, metadata ──► GCS
                              ├── skip files ─► GCS
                              ├── announcement ─► e164hub.commits
                              └── shard events ─► e164hub.compaction

e164hub.compaction ───► compactor pods ─── read inputs, write L1/base ─────► GCS
                         (group e164hub-compactor)
                              └── replace descriptor ─► e164hub.files

e164hub.commits ──────► lookup pods ─── load new files' footers ─► in-memory index
HTTP GET /vN/numbers/{n} ─► lookup pod ─► 1–2 ranged GCS reads ─► JSON
```

### 4.2 Components

| Component | Kubernetes kind | Replicas | Resources per pod | Job |
|---|---|---|---|---|
| writer | Deployment | 8–64, autoscaled (D30) | 2 vCPU, 4 GiB limit | Raw topic → L0 files and descriptors |
| committer | Deployment | 2, one active | 1 vCPU, 1 GiB | The only process that writes table metadata, schema changes included; also runs garbage collection |
| compactor | Deployment | 2–8, autoscaled (D30; Est → S4) | 4 vCPU, 4 GiB | Minor and major compaction |
| lookup | Deployment | 3–9, at least one per zone, autoscaled (D30) | 4 vCPU, 4 GiB (Est → S2) | HTTP API. Losing a zone leaves 8 vCPU for the ≈ 4–6 cores the peak needs (§3.5) |
| loadgen | dev and test only | — | — | Produces synthetic test messages shaped by `testdata/sample-profile.json` |

### 4.3 Kafka topics

| Topic | Owner | Partitions | Settings | From → to | Content |
|---|---|---|---|---|---|
| `e164hub.phone-profiles` (raw) | us; upstream producers may only write (I5) | 256 | RF 3, min ISR 2, producers send with `acks=all`; retention 7 days (`retention.ms=604800000`, I6) in tiered storage (`redpanda.remote.write=true`, `redpanda.remote.read=true`), with only the last 6 h on broker disks (`retention.local.target.ms=21600000`, tuned in T7.4); `message.timestamp.type=CreateTime` (D27). Also `message.timestamp.after.max.ms=300000` and `message.timestamp.before.max.ms=3600000` (Redpanda v25.3+): the broker refuses a record stamped more than 5 min ahead or 1 h behind, and its producer sees the error. Retention follows `CreateTime`, so a bogus old timestamp could otherwise get data deleted early. | upstream → writers | Confluent-framed protobuf |
| `e164hub.files` | us | 1 | RF 3, min ISR 2, retention 7 days, `message.timestamp.type=LogAppendTime` | writers, compactors, operators → committer | File descriptors and the raw offsets they cover (§6.7); closed skips (§8.4) |
| `e164hub.commits` | us | 1 | RF 3, retention 1 day | committer → lookup pods | One message per new metadata version |
| `e164hub.compaction` | us | 256 (partition = shard) | RF 3, retention 1 day | committer → compactors | Shard state after each commit |

Messages on our own topics are protobuf (`proto/e164hub/v1/`). The raw topic carries `e164hub.phone.v1.PhoneProfile` (`proto/e164hub/phone/v1/phone_profile.proto`, I1). Every `.proto` follows buf's conventions: the package matches the directory and ends in a version, and files pass `buf lint` with the STANDARD rules.

### 4.4 GCS layout

```
gs://<bucket>/e164hub/
  phone/
    metadata/
      version-hint.text                    contains "42"
      v42.metadata.json
      snap-<snapshotId>-<uuid>.avro        manifest list
      m-l0-<uuid>.avro                     L0 manifest: every live L0 file of every shard
      m-s017-<uuid>.avro                   manifest for shard 17: its L1 and base files
    data/phone_shard=017/
      l0/017-000000005000-000000032103-9f3a1c2e.parquet   <partition>-<firstOffset>-<lastOffset>-<random>
      l1/<jobId>.parquet
      base/<jobId>-0000.parquet … <jobId>-0006.parquet
  skipped/<firstFilesOffset>-<lastFilesOffset>.jsonl     skipped records, one file per commit cycle that has any (§8.4)
```

- Paths are Hive-style (`phone_shard=017`). Readers never list directories; they find files through Iceberg metadata.
- Every object is created only if absent (`ifGenerationMatch=0`). The one exception is `version-hint.text`, which is overwritten with a generation match.
- **A retried create can find its own object.** If the first attempt succeeded but its answer was lost, the retry gets 412 (precondition failed). Writers and compactors then read the object's CRC32C: if it equals the CRC32C of what they sent, the upload is done; anything else is an error that alerts. Without this check, an unlimited retry (§6.3) would loop forever. (You chose this, 2026-12-22.) The committer needs no check, because after a 412 it reloads the table and finds its own version (§8.1, step 5).
- `<jobId>` = `<unix milliseconds>-<8 random hex>`.

---

## 5. Tables and files

### 5.1 One table

- **Name and location:** `phone`, at `gs://<bucket>/e164hub/phone`.
- **Creation:** the committer creates the table the first time it needs it: for the first descriptor, or for the schemas configured in `E164HUB_API_VERSIONS` at startup (§8.2).
- **Only the schema changes,** and only by adding columns (§5.5, §11). Everything else is fixed for the table's life:

| Item | Value |
|---|---|
| format-version | 2 |
| schema | system columns (§5.2), plus one column per protobuf field, plus one `_ord_k` column per group after the first. A new schema is added for each new group. |
| partition spec | spec-id 0: `identity(phone_shard)`, partition field-id 1000 |
| sort order | order-id 1: `phone_token` ascending |
| properties | `e164hub.schema-subject`; `e164hub.schema-groups` (registry schema ID → how many groups it covers, e.g. `101:1,117:2`); `e164hub.field-groups` (field ID → group); `e164hub.encrypted-fields` (field IDs that hold sealed values, from `E164HUB_ENCRYPTED_FIELDS`); `e164hub.token-key-version` (which token key the table's IDs use, §12.1); `e164hub.covered-offsets` (raw offsets accounted for, per raw topic ID and partition, §8.4); `write.metadata.previous-versions-max=100`, `write.metadata.delete-after-commit.enabled=true`, `write.parquet.compression-codec=zstd` |

Like the schema, the properties live in the table's `metadata.json`; they are not separate tables. The committer updates `e164hub.schema-groups` and `e164hub.field-groups` in the same metadata version as the schema change that adds the group, so no reader sees new columns without their groups. The writer learns groups from the registry (§11.2). The compactor and the lookup read them from these properties, which they load anyway with each metadata version, and never call the registry.

**Why not Iceberg's `bucket[256]` transform?** Iceberg buckets with murmur3 and Kafka partitions with murmur2, so the two would put a number in different shards. Moving producers to murmur3 wouldn't fix it:
- Producers would all have to change partitioner, and every Kafka client defaults to something else (I18).
- Bucketing `phone_token` with murmur3 would split every Kafka partition across all 256 buckets, so each writer flush would produce 256 files instead of one.

`identity(phone_shard)` costs almost nothing (one value per file), and engines can still prune on it.

### 5.2 Columns

System column IDs sit above protobuf's largest field number (536,870,911) and below Iceberg's reserved range (from 2,147,483,447). They can never collide with either.

| Field ID | Name | Iceberg type | Nullable | Content |
|---|---|---|---|---|
| 1,000,000,001 | `phone_token` | fixed[16] | no | The Kafka key: the phone token (D32) |
| 1,000,000,002 | `phone_shard` | int | no | Kafka partition, 0–255 |
| 1,000,000,003 | `src_order` | long | no | Order key (D27) of the newest record merged into the row ("newest" means the highest). Also group 1's order key, because every record sets group 1. |
| 1,000,000,004 | `src_ts` | timestamptz | no | Kafka timestamp of that record, for information only |
| 1,000,000,005 | `source_schema_id` | int | no | Registry schema ID of that record |
| 1,000,001,000 + k | `_ord_k`, for k ≥ 2 (`_ord_2`, `_ord_3`, …) | long | yes | Order key (D27) of the record that last set group k; null if no record has set it yet. Added with group k. |

IDs 1,000,000,006 and 1,000,000,007 are not used. 006 was `hmac_key_version`: one token key covers the whole table, recorded in `e164hub.token-key-version` (§12.1). 007 was revision 2's `enc_key_version`: each ciphertext now carries its own key version (§12.2), because a merged row can take its groups from different records.

**Value columns:**
- There is one column per protobuf field. Its field ID is the protobuf field number and its name is the protobuf field name. Every value column is nullable, so a file written before the column existed reads as null.
- Each value column belongs to exactly one column group (§11.2), recorded in `e164hub.field-groups`.
- Sealed fields such as `elected_name` are `bytes` in the message and `binary` in the table. Writers copy them unchanged (D33).
- `PhoneProfile` doesn't carry the number; the Kafka key does (I1).

### 5.3 Type mapping

| Protobuf | Iceberg | Parquet |
|---|---|---|
| double, float | double, float | DOUBLE, FLOAT |
| int32, sint32, sfixed32, enum | int | INT32 |
| int64, sint64, sfixed64, uint32, fixed32 | long | INT64 |
| bool | boolean | BOOLEAN |
| string | string | BYTE_ARRAY (STRING) |
| bytes | binary | BYTE_ARRAY |
| `google.protobuf.*Value` wrappers | the inner type, nullable | as the inner type |
| `google.protobuf.Timestamp` | timestamptz | INT64, TIMESTAMP(UTC, MICROS) |
| `google.type.Date` | date | INT32, DATE |
| uint64, fixed64, other message types, repeated, map | **not supported**: the schema is refused (partition paused) and an alert fires | — |

**Nulls:**
- Fields with presence (proto3 `optional`, wrapper types, oneof members) are null when absent.
- Plain proto3 scalars have no presence, so an absent value is stored as its default (I8).

### 5.4 Parquet file layout

- **Rows:** sorted by `phone_token`, at most one row per number in a file.
- **Columns:** those of the schema the file was written with. A file written before a schema change lacks the newer columns; readers project by field ID and read them as null.
- **Row groups:**
  - About 1 MB compressed, cut at row boundaries.
  - The row count per group comes from the previous file's bytes per row; the first file assumes 115 B.
- **Pages:** 64 KiB uncompressed, PLAIN encoding, data page v1, zstd.
- **Statistics:** min/max on `phone_token` only.
- **Bloom filter:** a split-block bloom filter on `phone_token` for each row group (D25).
  - **L0 and L1 files: 14 bits per row,** about 0.2% false positives (Est → S4; the Parquet spec's own table suggests nearer 0.3%, which would add ≈ 0.02 reads per lookup). Lookups probe one filter in every recent file, so this rate sets how many wasted reads a lookup makes (§10.2).
  - **Base files: 10 bits per row,** about 1% (Est → S4). Lookups never probe base filters because they binary-search the base, so these filters only serve ad-hoc readers.
  - Each filter is written after the last row group and before the footer, so one read from the end of the file returns both.
- **Tail size:** a 512 MB base file has ≈ 512 row groups, a footer of ≈ 1.5–2.5 MB and ≈ 5.6 MB of filters (Est → S4). An L0 file's tail (filters and footer) is ≈ 60 KB.
- **Field IDs:** written in every Parquet schema element.

### 5.5 Iceberg metadata

- **Schemas:**
  - `schemas` lists every schema the table has had, and `current-schema-id` names the newest. Adding a group appends a schema with the group's value columns and its `_ord_k` column.
  - `last-column-id` is the highest ID in use, which is the newest `_ord_k` (or `source_schema_id` before any group is added). New protobuf fields therefore get IDs *below* it. That is valid Iceberg, because the IDs were never used, but S3 checks that DuckDB and pyiceberg accept it.
  - Data files don't record a schema ID. Readers project by field ID, and a column missing from a file is null.
- **Manifests (D25):** 257 in all, split by how often their files change.
  - **The L0 manifest,** shared by all shards, lists every live L0 file. It is rewritten on every commit: L0 files arrive in about a quarter of the shards every 15 s, so it changes every cycle anyway. It holds at most ≈ 2,560 entries (256 shards × ≤ 10 L0 files), ≈ 1.5 MB (Est).
  - **One manifest per shard** lists that shard's L1 and base files: ≈ 16 entries. It is rewritten only when a minor or major on that shard is committed, ≈ 160 times a day.
  - **Why L0 has its own manifest:** in revision 3 each shard's manifest held its L0 files too. Every shard gets an L0 file each minute, so 15 s commits rewrote ≈ 70 manifests each, ≈ 403k Class A operations a day. This layout writes ≈ 47k: ≈ 5.8k L0 manifests plus ≈ 41k shard manifests (§16).
  - **Why not group the shard manifests:** compaction commits are rare and land on different shards, about 7 per commit. Sixteen manifests of 16 shards would still be rewritten ≈ 34k times a day, a saving of ≈ $0.04/day. In exchange, each rewrite would carry 16 shards' entries, and readers would lose exact per-shard pruning.
  - A manifest may hold files from many partitions of the same spec, so the shared L0 manifest is ordinary Iceberg. S3 checks that DuckDB and pyiceberg read it.
  - New files are marked `ADDED`.
  - Carried files are marked `EXISTING` and keep their original snapshot and sequence numbers.
  - Removed files are marked `DELETED` in the snapshot that removes them and left out of the next rewrite.
- **Data file fields written:** path, format, partition `{phone_shard}`, record count, size, `lower_bounds` and `upper_bounds` for `phone_token` only, `split_offsets` (where each row group starts), and sort order id 1. The fields are the same in every tier.
- **A file's tier** (L0, L1 or base) is not an Iceberg field. Readers take it from the path: `…/l0/`, `…/l1/` or `…/base/` (§4.4). The lookup needs it to know which files to binary-search (base) and which to probe with bloom filters (L0, L1). For an L0 file, the manifest it sits in says the same.
- **What differs between tiers is the values:**
  - An L0 or L1 file's `phone_token` bounds span almost the whole token range, because tokens look random, so bounds can't exclude it. Base files of a shard cover disjoint ranges, so the bounds pick exactly one.
  - Sizes differ: L0 ≈ 3–5 MB, L1 ≈ 31 MB, base 512 MB.
- **Manifest list:** one per snapshot. Each manifest's partition summary gives the shards it holds: 0–255 for the L0 manifest, lower bound = upper bound = s for shard s's manifest.
- **Snapshots:** each committer cycle writes one new `vN.metadata.json`. It holds up to two new snapshots: an `append` for writer files, then a `replace` for compaction results. A schema change goes into the same metadata version, ahead of the snapshots that need it.
- **Snapshot summary:** the standard counters plus `e164hub.files-offset`, the last `e164hub.files` offset included.
- **Manifest Avro headers:** `schema`, `partition-spec`, `partition-spec-id`, `format-version`, `content`.

---

## 6. Writer

### 6.1 Per record (no allocations)

1. **Fetch** from the raw topic with franz-go, using its memory pools (§6.9). Record values point into a pooled decompression buffer. Each record is recycled once its values are copied into the arena.
2. **Check the frame:** magic byte `0x00`, then the 4-byte schema ID, then the message indexes. The indexes must name the configured message (`E164HUB_RAW_MESSAGE_INDEX`, default `[0]`, I1). A different index means the producer is sending another message type from the same schema.
3. **Check the key:**
   - it is exactly 16 bytes, a phone token (D32);
   - `toPositive(murmur2(key)) % 256` equals the partition it was read from.
4. **Copy the key** into the arena's `phone_token` slot. Writers hold no token key and never see a number.
5. **Decode the payload** with `protowire`, using a table from field number to column. Each value is copied once into the arena.
6. **Check each sealed field** (`E164HUB_ENCRYPTED_FIELDS`): a set value must start with a key version in `E164HUB_ENC_KEY_VERSIONS` and be at least 41 bytes long, so a plaintext name sent by mistake is refused, not stored. Writers hold no key and can't open it (D33).
7. **Work out the order key** (D27) from the record's Kafka timestamp and offset.
8. **Append** `src_order` (the order key), `src_ts` and `source_schema_id`. Set `_ord_k` to the record's order key for each group k ≥ 2 its schema covers, and to null for the others (§11.2). The schema's columns from groups it doesn't cover are null too.

**A batch with `LogAppendTime` timestamps** means the raw topic's setting changed. It pauses its partition and alerts (`writer_paused_partitions{reason="log_append_time"}`): broker arrival time would reorder the records.

**Producer clocks running ahead** show in `writer_record_ahead_seconds`, the largest amount by which a record's timestamp is ahead of the writer's clock, per partition. A lagging clock can't be seen this way; it looks like lag.

**Control records and transactions:**
- The consumer keeps control records (`kgo.KeepControlRecords`), the markers that transactions leave in the log. They take an offset but carry no data, so they are counted as covered (§6.8) and never written.
- With `E164HUB_RAW_TRANSACTIONS=false` (I5), a transactional record pauses its partition and alerts (`writer_paused_partitions{reason="transactional"}`). Reading it uncommitted could ingest a record that was later aborted.

**If something is wrong:**
- **Steps 2, 3, 5 or 7 fail:** the record is skipped (D20). A wrong message index is the exception: like a bad schema, it pauses the partition (below), because every later record from that producer would fail too.
  - Reasons: wrong framing, a payload that doesn't decode, a missing or malformed key, a key in the wrong partition, a null value, a sealed field that isn't sealed (step 6), a missing or non-positive timestamp, or one more than `E164HUB_MAX_FUTURE_SKEW` (5 min) ahead of the writer's clock. Storing a far-future time would freeze the number: every later change would lose to it.
  - It is added to the batch's skip list, which reaches the committer before the raw offset moves past it (§6.8).
  - Counter `writer_skipped_total{reason}` goes up and an alert fires on the first one. A rewind counts a record again, so the skip files (§8.4), not this counter, say how many were skipped.
  - There is one log line per run of skips (§6.8). It holds the partition, offsets and reason only, never the key or payload.
- **Recovering skipped records,** when the fault was ours:
  - The record stays in the raw topic for its retention (I6).
  - After fixing the cause, rewind the consumer group for that partition to the first skipped offset.
  - Re-ingesting is safe because the merge is idempotent and order-free: duplicates collapse, and a re-ingested record still wins exactly the groups it is newest for (§11.3).
- **When the fault was the producer's,** the skip is final: a rewind would skip the record again. We report the offsets to the producer and close the skip (§8.4). The number keeps its old data until its next good record.
- **Unknown schema ID:** a setup step, run once per ID per pod, where allocations are allowed.
  1. Ask the registry which subject and version the ID is (`GET /schemas/ids/{id}/versions`). The answer can list several subjects; keep ours (`E164HUB_SCHEMA_SUBJECT`).
  2. Fetch every version of the subject up to that one, soft-deleted versions included (`?deleted=true`), and compile them with protocompile. Schemas they reference, such as `google/type/date.proto`, are fetched from the registry too; protobuf's well-known types are built in.
  3. Check that each version is additive over the one before (D22), and derive the groups (§11.2).
  4. Cache `schema ID → (groups covered, decoder table)`. The decoder table maps each field number to its column and group.

  The record is never skipped:
  - **Registry down:** that partition pauses until it answers.
  - **A schema from another subject, or one that isn't additive:** that partition pauses, `schema_rejected_total` goes up and an alert fires. Every later record of that schema would be wrong too, so this isn't treated as one bad record. The records keep that schema ID, so fixing the registry alone doesn't release them: upstream re-publishes, and an operator moves past them with approval (I16, §14).

### 6.2 Arenas

- **Size and layout:**
  - An arena is a 16 MiB buffer laid out by column, holding about 41k rows at 410 B each.
  - Fixed-width values get regions sized for that capacity.
  - Strings get a byte region plus an offsets array.
  - Each nullable column gets a null bitmap.
- **Allocation:**
  - All arenas are allocated once at startup with `mmap`.
  - They live outside the Go heap: the garbage collector never scans them, and `GOMEMLIMIT` doesn't count them.
- **One open file per partition, so one arena per partition** (D19). The arena's regions are laid out for the file's schema: the widest schema this pod has seen in any partition. A record with a wider schema closes the file (§6.3); an older-schema record fits in it, with the columns it lacks left null.
- **Pool of 48 arenas (Default):** 32 partitions per pod at 8 pods, up to 43 if 2 of 8 pods are down, plus spares for files being encoded.
- **When the pool is empty,** a partition that needs an arena pauses. This is backpressure, not out-of-memory.

### 6.3 Closing a file

A file closes when any of these happens:
- 60 s have passed since the first record read for it, good or bad;
- any arena region is full;
- a record whose schema covers more groups than the file arrives; it becomes the first record of the next, wider file;
- its skip list is full, or the next record's offset isn't the one after the last (§6.8);
- its partition is revoked;
- the pod shuts down.

The first file of each partition gets a random 30–90 s deadline instead, so closes don't all fall on the same second.

**Steps:**
1. **Sort** a preallocated row-index array by (`phone_token` ascending, `src_order` descending), in place.
2. **Merge each number's rows by group** (§11.3). The result is one row-index array per group: output row i takes group k's columns from arena row `idx[k][i]`. A number with one record uses the same row for every group.
3. **Encode** (§7) into a free output buffer. There are 8 buffers of 17 MiB each (Default). 17 MiB is the worst case: a 16 MiB arena that doesn't compress, plus filters and footer.
4. **Return the arena** to the pool.
5. **Upload** in a single request with `ifGenerationMatch=0`.
   - Retry from the same buffer, with backoff starting at 100 ms and doubling to 10 s.
   - Retries are unlimited: data is never dropped, and backpressure builds instead.
   - A 412 on a retry is settled by comparing CRC32C (§4.4).
   - The upload's answer carries GCS's `timeCreated` for the object, which goes into the descriptor (§6.7).
6. **Produce the descriptor,** with the offsets covered and the skips (§6.8), to `e164hub.files` (idempotent producer, acks=all) and wait for the acknowledgement.
7. **Commit the raw offset** `next_offset` (§6.7) synchronously. A partition's files cover consecutive offset ranges, so they're committed in order: a file's offset is committed only after every earlier file's descriptor is acknowledged.
8. **Release the output buffer.**

**Schema changes and older records:**
- A partition widens its file at most once per new group, because the pod remembers the widest schema it has seen. Older-schema records never close a file, so interleaved versions don't create small files.
- Counter `writer_old_schema_records_total` (per partition) counts records whose schema covers fewer groups than the file. It is informational, not an alert.
- The per-group index arrays are sized when a wider schema is first seen, in the setup step, so the close path still doesn't allocate.

### 6.4 Backpressure

```
GCS slow → output buffers stay busy → arenas can't be encoded → arena pool empty
→ PauseFetchPartitions → Kafka lag grows
```

Nothing in the pod grows without bound.

### 6.5 Rebalancing and shutdown

| Item | Setting |
|---|---|
| Balancer | cooperative-sticky |
| Session timeout / heartbeat | 15 s / 3 s |
| Partitions revoked (normal rebalance or shutdown) | Flush that partition's open files (steps 1–7) inside the revoke callback, about 1–2 s |
| Partitions lost (session expired) | Drop the arenas without uploading; the new owner rewrites those rows |
| SIGTERM | Stop fetching, flush every partition, leave the group |
| Rack | `kgo.Rack(<zone>)`, so Redpanda serves each fetch from a replica in the pod's own zone (I19). That needs `enable_rack_awareness` on the cluster and each broker's `rack` set to its zone. The zone comes from `E164HUB_KAFKA_RACK`, or from the GCE metadata server when that's unset. |
| Group protocol | The classic protocol with cooperative-sticky. KIP-848's server-side assignment (`kgo.ServerSideBalancer`, Kafka 4.0 or later) can replace it once I5 is answered. |
| Pod spec | `terminationGracePeriodSeconds: 60`; rolling update with `maxUnavailable: 0`, `maxSurge: 2` |

### 6.6 Memory budget per pod

| Item | Size | Basis |
|---|---|---|
| Arenas (mmap) | 768 MiB | Default: 48 × 16 MiB |
| Output buffers (mmap) | 136 MiB | Default: 8 × 17 MiB |
| Kafka fetches, compressed | 32 MiB | Default: `FetchMaxBytes` 8 MiB × `MaxConcurrentFetches` 4. Both are set explicitly; franz-go's defaults are 50 MiB and unbounded. |
| Decompression pool (§6.9) | ≤ 160 MiB | Est → S5: 32 MiB compressed × ≈ 5; each batch ≤ 16 MiB (`MaxDecompressBatchBytes`; the default is 1 GiB) |
| Record pool (§6.9) | ≤ 100 MiB | Est → S5: ≈ 550k pooled `kgo.Record`s × ≈ 180 B |
| Encoders (4 zstd encoders, page, bloom and footer buffers) | ≈ 16 MiB | Est → S4 |
| Skip lists (preallocated) | ≤ 10 MiB | Calc: 1,024 runs × 40 B × 256 partitions, if one pod held them all |
| Go runtime, HTTP/TLS, client state | ≈ 400 MiB | Est → S5 |
| **Total** | **≈ 1.6 GiB** of the 4 GiB limit | |

- **Settings:** `GOGC=off` and `GOMEMLIMIT=2500MiB`. The limit covers the Go heap, pools included; the 904 MiB of mmap'd buffers sits outside it.
- **Live heap:** ≈ 0.7 GiB (everything above except the mmap'd buffers). That leaves ≈ 1.8 GiB of garbage before a GC cycle starts (§6.9).
- **Worst case:** 904 MiB of buffers + 2,500 MiB of heap ≈ 3.3 GiB, under the 4 GiB limit.

### 6.7 Descriptor on `e164hub.files`

```proto
message Descriptor {
  oneof kind {
    FileAdded append  = 1;   // from a writer
    Replace   replace = 2;   // from a compactor
    Close     close   = 3;   // from an operator (§8.4)
  }
  Coverage coverage = 4;     // writers only; sent with no append if every record was skipped
}
message FileAdded {
  string table = 1;                  // "phone"
  int32  schema_id = 2;              // registry schema ID whose columns the file has (its widest)
  int32  shard = 3;
  Tier   tier = 4;                   // L0, L1, BASE
  string path = 5;
  int64  size_bytes = 6;
  int64  record_count = 7;
  int64  src_order_min = 8;            // order keys (D27), for information
  int64  src_order_max = 9;
  bytes  token_min = 10;
  bytes  token_max = 11;
  repeated int64 split_offsets = 12; // start of each row group
  int64  uploaded_at_ms = 13;        // pod clock; informational
  string producer = 14;              // pod name
  int64  object_created_ms = 15;     // GCS timeCreated from the upload's answer (§8.1, §13.1)
  int64  src_ts_min_ms = 16;         // Kafka timestamp of the oldest record in the file, for freshness (§10.4)
}
message Replace {
  string table = 1;
  int32  shard = 2;
  string job_id = 3;
  repeated string remove = 4;        // paths of the job's inputs
  repeated FileAdded add = 5;        // the job's outputs
}
message Coverage {
  int32 partition = 1;
  int64 first_offset = 2;            // first raw offset read
  int64 next_offset = 3;             // one past the last raw offset read, skipped ones included
  int64 records_read = 4;            // data records counted on fetch; control records excluded
  int64 records_accepted = 5;        // counted on append to the arena, before the merge
  repeated SkipRun skipped = 6;
  int64 control_records = 7;         // transaction markers in the batch (§6.1)
  reserved 8;                        // was epoch, before D27 moved ordering off offsets
  bytes topic_id = 9;                // the raw topic's Kafka topic ID: offsets are accounted per topic (§8.4)
}
message SkipRun {                    // consecutive bad records with the same reason and schema ID
  int64 first_offset = 1;
  int64 last_offset = 2;
  SkipReason reason = 3;
  int32 schema_id = 4;               // 0 if the frame couldn't be read
  int64 first_ts_ms = 5;             // Kafka timestamp of the first record
}
message Close {
  int32 partition = 1;
  int64 first_offset = 2;
  int64 last_offset = 3;
  Outcome outcome = 4;               // PRODUCER_FAULT or ACCEPTED_LOSS
}
```

### 6.8 Accounting for every record (D26)

- **A batch** is the run of raw offsets one descriptor covers: everything read for one file, good or bad. A partition's batches follow each other without gaps.
- **Nothing is lost in a crash:** the raw offset is committed only after the descriptor is acknowledged (§6.3), so a skip is either reported or read again.
- **A batch with no good record** has no file. It skips steps 1–5 of §6.3 and sends its coverage alone, so a partition with only bad records still moves on and still reports them.
- **Counts:** `records_read` and `records_accepted` are counted at different points, so a record our own code drops shows up as a mismatch. `record_count` can't show that, because it is taken after the merge.
- **Control records** count as covered, in `control_records`, so `records_read + control_records = next_offset − first_offset` in every batch.
- **Offset jumps:** if the next record's offset isn't the one after the last, the batch closes first. Every gap then sits between two batches, where the committer looks for it (§8.4).
- **Skip list:** a preallocated array of 1,024 runs per partition (Default). A full list closes the batch. Skipping therefore doesn't allocate.

**Pausing on a flood of bad records:**
- **When:** at least 100 of a partition's records in the current minute are bad, and they are more than 1% of those read (Default).
- **What happens:** the writer closes the batch, so its skips are reported, and then stops fetching that partition. `writer_paused_partitions{reason="bad_records"}` alerts.
- **Why:** skipping would drop most of a stream, as with a bad schema (D22). The records wait in the raw topic for its retention (I6). The price is that the partition's good records wait too.
- **Resuming if the fault was ours:** deploy the fix and rewind to the first skipped offset.
- **Resuming if the fault was the producer's:** once the producer is fixed, set `E164HUB_BAD_PAUSE_FRACTION=1` (never pause) until the bad records are passed. They are still recorded.
- A restart or rebalance also resumes the partition. If the flood is still there, it pauses again after about 100 more bad records.

### 6.9 No GC pauses in ingest (D13)

**What a GC cycle does to a writer.** With `GOGC=off`, a cycle starts only when the heap nears `GOMEMLIMIT`. It then:
- stops every goroutine twice, briefly (usually well under 1 ms);
- marks the live heap concurrently, using about a quarter of the CPU;
- makes a goroutine that allocates during marking do some of the marking itself (an *assist*).

A writer can't stop cycles from starting, but it can make them rare, short and invisible to the per-record path:
- **Nothing much to mark.** Arenas and output buffers are mmap'd and hold no Go pointers (§6.2). Decoder tables, pools and skip lists are allocated at startup. The live heap is ≈ 0.7 GiB. Most of it is pooled decompression buffers, which hold no pointers, so the collector doesn't scan them. The record pool (≈ 100 MiB) does hold pointers; marking it is background work of tens of milliseconds, not a pause (Est → S5).
- **No assists on the per-record path.** It never allocates, so it never assists. Allocation tests prove it stage by stage (§17.2).
- **Rare cycles.** Everything else allocates less than ≈ 0.5 MB/s, so the ≈ 1.8 GiB between the live heap and `GOMEMLIMIT` (§6.6) lasts an hour or more.

**Where the garbage comes from, and what removes it:**

| Source | Without care | Plan |
|---|---|---|
| Kafka: decompressed batches | a new buffer per batch, ≈ 13 MB/s per pod at peak (Est) | `kgo.WithPools` with a `PoolDecompressBytes` free list, preallocated at startup; batches capped at 16 MiB (`MaxDecompressBatchBytes`) |
| Kafka: `kgo.Record`s | a slab per batch, ≈ 180 B per record | `PoolRecords`; each record is `Recycle`d once copied into the arena |
| Kafka: fetch responses, metadata, heartbeats, offset commits | per request, not per record | measured by S5 |
| GCS uploads (HTTP, TLS, JSON) | per request, ≈ 0.5 uploads/s per pod | one shared HTTP client with keep-alive; measured by S5 and T4.7 |
| Descriptors | one produce per file | measured |
| Metrics | `WithLabelValues` allocates on every call, and scrapes allocate | label children resolved at startup; one scrape every 30 s |
| Logs | per line | one line per run of skips and per file, never per record |

**Free lists, not `sync.Pool`.** A `sync.Pool` is emptied by GC and refills by allocating. Our pools are fixed free lists sized from §6.6. An empty free list falls back to allocating, which keeps the client from deadlocking, and counts it in `writer_pool_fallback_total`: a pool that's too small shows up there before it shows up as GC.

**If the live heap creeps up** (a leak, or a pool that keeps falling back), cycles come faster. Near the limit, Go's GC limiter lets them use up to half the CPU. `writer_gc_cycles_total` alerts at more than one an hour, well before throughput suffers (§15).

**Measured with `runtime/metrics`:** `/gc/cycles/total:gc-cycles`, `/sched/pauses/total/gc:seconds`, `/gc/cpu/assist:cpu-seconds` and `/gc/heap/allocs:bytes`. They are exported as `writer_gc_cycles_total`, `writer_gc_pause_seconds`, `writer_gc_assist_seconds_total` and `writer_heap_alloc_bytes_total`.

**Target (I17): GC never slows ingest.** At 2× per-pod peak: at most one GC cycle per pod per hour, no pause over 1 ms, and records/s during a cycle within 5% of the rate in the minutes around it. Writers run below 60% CPU at peak (D30), so the collector's quarter of the CPU while marking comes out of headroom, not out of ingest. Arenas are mmap'd outside the Go heap with no pointers in them, so the collector never scans, moves or frees them (§6.2). S5 measures the Kafka client alone; T4.7 measures the whole writer.

**Other components.** The committer, compactor and lookup aren't ingest. They use the normal collector with a `GOMEMLIMIT` (§9.4, §10.5), and their pauses can't reach writers, which run in other pods. The compactor's merge loop still allocates nothing per row, because it shares the encoder and the reader (§7).

---

## 7. Parquet encoder and reader

We write our own encoder for flat schemas. parquet-go and arrow-go allocate per page and per row group, which breaks D13; S4 confirms this.

| Part | Choice |
|---|---|
| Layout | ≈ 1 MB row groups; columns in schema order; 64 KiB pages |
| Row order | One row-index array per column group, from the merge (§6.3): column c's value for output row i comes from row `idx[group(c)][i]`. A permutation is the special case where every group uses the same array. |
| Encodings | PLAIN values; RLE/bit-packed definition levels for nullable columns |
| Compression | zstd (`klauspost/compress`): one reused encoder per goroutine, `EncodeAll(src, dst[:0])` |
| Statistics | min/max on `phone_token` only |
| Bloom filter | split-block, xxhash64 as the Parquet spec requires, on `phone_token`, one per row group; bits per row set per tier (§5.4) |
| Footer | Thrift compact protocol, written by hand into a preallocated buffer |
| Output | Writers encode a whole file into one output buffer (§6.3). The compactor streams: each finished row group goes to the upload (§9.2), and only the filters and footer wait in memory until the end of the file (≈ 8 MB for a 512 MB file). |
| Logical types | STRING, DATE, TIMESTAMP(UTC, MICROS) |
| Proof of validity | Every encoded test file is read back by parquet-go, pyarrow and DuckDB |

**The reader (`parquetread`)** only handles files we write:
- walk the page headers inside a row group;
- decompress a page;
- decode PLAIN values and definition levels;
- project by field ID: a column the file lacks reads as null.

The compactor and the lookup service both use it.

---

## 8. Committer

### 8.1 Commit cycle

A cycle runs every 15 s, or sooner once 2,000 descriptors are waiting (Default).

1. **Read** descriptors from `e164hub.files`.
2. **Validate** each one:
   - **Append:**
     - the file's `schema_id` is in `e164hub.schema-groups`, or is added now (step 3);
     - the shard is 0–255;
     - the path is inside the table;
     - `LogAppendTime − object_created ≤ 12 h`, otherwise reject it (§13.1). Both times come from servers (the broker and GCS), so a pod's clock can't move the line. Its coverage isn't counted either, so the gap check reports those offsets.
   - **Coverage:** counted against its `topic_id` and partition (§8.4). The first coverage from a topic ID the table hasn't seen means the raw topic was recreated or replaced: `committer_raw_topic_changes_total` alerts, and the old topic's uncovered tail stays a gap until it is read or closed. Ordering isn't affected (D27).
   - **Replace:** every file in `remove` is still live, otherwise reject it. Its outputs then become orphans for GC.
3. **Add schemas** for schema IDs the table doesn't have yet:
   - ask the registry for the ID's subject version and the subject's history, as the writer does (§6.1);
   - check additivity (D22) and derive the groups;
   - add one Iceberg schema per new group (its value columns and `_ord_k`), make the newest current, and update `e164hub.schema-groups` and `e164hub.field-groups`.

   This happens rarely, normally at startup (§8.2) before producers switch. If the registry is down, the cycle waits for it; writers keep going. If the schema isn't additive, it is refused and alerted (`schema_rejected_total`), and descriptors behind it wait. `e164hub.files` is one ordered partition, so a wait here holds back every partition's files, not only the ones that need the schema. That is why a rollout adds the schema before producers switch (§11.4).
4. **Write metadata:**
   - first write the skip file, if this cycle has anything for one (§8.4);
   - rewrite the L0 manifest if any L0 file was added or removed;
   - rewrite the manifest of each shard whose L1 or base files a replace changed (§5.5);
   - write the manifest list(s);
   - create `v(N+1).metadata.json` with `ifGenerationMatch=0`.
5. **If that create fails** because another committer won:
   - reload the table;
   - drop descriptors already included, per `e164hub.files-offset`;
   - redo steps 3 and 4.
6. **Update `version-hint.text`** with a generation match on the generation last read.
7. **Announce** the new version on `e164hub.commits`, with `activate_at_ms` = its commit time + `E164HUB_ACTIVATION_DELAY` (D31).
8. **Send shard events:** one per touched shard on `e164hub.compaction`, in partition = shard.
9. **Expire** snapshots older than 60 min (Default): they are left out of the next metadata version. Once that version is created, delete the manifest lists, manifests and data files that only the expired snapshots referenced. Nothing is deleted before the metadata that drops its last reference exists.
10. **Commit** its own consumer offset. This is informational only; the snapshot summary is the source of truth.

### 8.2 Restart and failover

1. Kafka assigns the single partition to one of the two replicas.
2. On assignment, the committer reads `phone/metadata/version-hint.text`.
   - It then checks whether `v(N+1).metadata.json` exists, and keeps stepping forward while it does.
   - Then it loads the metadata. If the table doesn't exist yet, it is created by the first step below that needs it.
3. **Configured schemas:** for every schema ID in `E164HUB_API_VERSIONS` that isn't in `e164hub.schema-groups`, it adds the schema (§8.1, step 3). IDs already in the table need no registry call, so a registry outage never blocks startup; a missing ID is retried each cycle until the registry answers.
4. It resumes at `e164hub.files-offset` + 1.
5. It re-announces the current version on `e164hub.commits`. That covers a crash between creating a version and announcing it.

### 8.3 Messages it produces

| Topic | Fields |
|---|---|
| `e164hub.commits` | `table, metadata_version, metadata_path, snapshot_id, committed_at_ms, activate_at_ms, files_offset` (`activate_at_ms`: when lookups switch to this version, D31) |
| `e164hub.compaction` | `table, shard, metadata_version, l0_count, oldest_l0_age_ms, l1_count, recent_rows, last_major_at_ms, has_base` (`recent_rows`: rows in the shard's L0 and L1 files, from the manifests, D29) |

---

### 8.4 Skipped records and gaps (D26)

**Skip files.** Each commit cycle that has something to record writes one JSON Lines file under `skipped/` (§4.4), before it creates the metadata version. Each line carries its `e164hub.files` offset and is one of:

| Line | Written when | Fields |
|---|---|---|
| `skip` | A batch skipped records | partition, first and last offset, reason, schema ID, first timestamp |
| `reread` | A batch covers offsets that were already covered (a rewind or a crash) | partition, first and next offset |
| `closed` | An operator closed a skip or a gap | partition, first and last offset, outcome |
| `mismatch` | `records_read` ≠ `records_accepted` + skipped, or `records_read + control_records` ≠ `next_offset − first_offset` | partition, first and next offset, the counts. The file is still committed; `committer_count_mismatch_total` alerts. |

- No line holds a key, a payload or a token, so the files are kept indefinitely.
- They sit outside the table, so orphan GC (§13.2) never sees them. DuckDB reads them with `read_json`.
- A committer crash after the skip file and before the metadata repeats some lines in another file. Lines are facts keyed by `e164hub.files` offset, so a query removes the duplicates.

**Each skipped offset has one status,** worked out from those lines:
- **recovered:** a `reread` batch covered it without skipping it again;
- **closed:** an operator closed it, as `PRODUCER_FAULT` or `ACCEPTED_LOSS`;
- **open:** neither, so someone still has to act.

**Gap check.** For each raw topic ID and partition, the committer keeps the next offset not yet covered, plus any ranges covered beyond a gap. They are stored in `e164hub.covered-offsets`, in the same metadata version as the files, ≈ 5 KB for 256 partitions (Est).
- A batch that starts later than expected leaves a gap. Two uploads can finish out of order, so short gaps are normal. `committer_oldest_offset_gap_seconds` alerts after 5 min.
- A gap closes when a batch covers it or an operator closes it. It never closes by itself.
- It catches raw records deleted by retention before we read them, an operator moving a partition's offset forward, and an append rejected for being late (§8.1, step 2) after the writer had already moved on.
- A partition's first batch sets its starting point. Older records aren't counted.
- A cycle with skips but no files writes only its skip file. Its coverage goes into the next metadata version that has files; after a crash, those descriptors are read again.

**Closing:** `e164hub-committer close --partition P --from A --to B --outcome producer-fault` sends a `Close` message to `e164hub.files`, so the active committer is still the only process that writes this state.

---

## 9. Compactor

### 9.1 Who compacts which shard

- **Ownership comes from Kafka:**
  - compactor pods form the group `e164hub-compactor` on `e164hub.compaction` (256 partitions, cooperative-sticky);
  - owning partition s means owning shard s;
  - there are no lease objects.
- **One job per shard at a time.**
- **Zombies:** a stalled pod can still finish a job late. The committer's replace check (§8.1, step 2) rejects it.
- **Scaling (D30):** each pod exports `compactor_overdue_shards`, the shards it owns whose minor or major is due but not running. Adding or removing a pod moves some shards; a job on a moved shard is abandoned, and its output becomes an orphan.

### 9.2 Jobs

| Job | Trigger | Inputs | Output |
|---|---|---|---|
| Minor | a shard event with `l0_count ≥ 10`, or the oldest L0 reaching 10 min (in-process timer) | all L0 files of the shard | one L1 file |
| Major | the shard's slot: every 90 min, shard s at offset s × 21.1 s (Default); or sooner, once a shard event shows `recent_rows` above ≈ 2.4M and 30 min have passed since the shard's last major (D29). A slot is skipped if the last major ran less than 30 min before it. | base + all L1 + all L0 | new base files, 512 MB each |

**One request per base file, each way (D25):**
- **Reading the base:** one streaming GET per file, consumed in key order as the merge advances, with an 8 MiB read-ahead buffer. If the stream fails, the job reopens it with a ranged GET from the next unread byte, pinned to the object's generation, so it can't pick up a different object.
- **Writing the base:** one resumable upload per output file, with `ifGenerationMatch=0` and 16 MiB chunks (Default). The client resends a failed chunk from its buffer. GCS counts a completed resumable upload as one Class A operation; it may also count the status queries made when an upload resumes. If the upload session itself is lost, the job fails and reruns (§9.1); its partial output is never committed.
- L0 and L1 inputs are small, so each is read in one GET as before.

**Rules for every job:**
- **Fixed inputs:** taken from one metadata version when the job starts. Files committed later wait for the next job.
- **Output schema:** the table's current schema in that metadata version. Inputs written under older schemas read the newer columns as null, so each major also brings old base files up to the current schema. No separate job is needed after a schema change.
- **Overdue slots:** when a pod takes over a shard whose slot has passed, it runs the job immediately.

### 9.3 Merge algorithm

A k-way merge with a min-heap of inputs, ordered by `phone_token` ascending, then `src_order` descending:

- **Inputs:**
  - the base counts as one input, its files read in key order;
  - every L1 and L0 file is one input.
- **Cursors:** each input keeps its current row group in memory, plus one cursor per column (the current decoded page and a position in it).
- **Each step:**
  1. Pop every input whose current row has the smallest token. Each input has at most one row per token, so that is at most one row per input.
  2. Merge those rows by group (§11.3): for each group, pick the row that wins it, then copy that group's columns (and its offset) from that row to the output. A number found in one input is copied as is.
  3. Advance each popped input one row: every column cursor moves one value, decoding a new page only when its current page is used up.
  4. Put them back in the heap.
- **Output:** a new row group every ≈1 MB and a new file every 512 MB. The output is in strictly increasing token order, so files and row groups never overlap.

### 9.4 Resources

| Item | Value | Basis |
|---|---|---|
| Memory per major job | ≈ 145 MiB: decoded pages 60 MiB (20 inputs × 47 columns × 64 KiB) + input buffers 35 MiB + base read-ahead 8 MiB + upload chunks 2 × 16 MiB + filters and footer of the open output file ≈ 8 MiB + the row group being encoded ≈ 2 MiB | Calc |
| Jobs at once per pod | 4 | Default |
| Major jobs per day | 4,096 | Calc: 256 shards × 16 per day |
| Minor jobs per day | 36,864 | Calc: 256 × 144 |
| CPU per major job | 45–60 core-seconds: decompress ≈12 GB raw, merge 29M rows, recompress | Est → S4 |
| Compaction CPU, all shards | ≈ 3 cores on average | Calc from the row above |
| Compaction CPU at 3× the average rate (D29) | ≈ 4–7 cores during the day-0 dump, when the base is small; ≈ 7–11 cores during a long peak with a full base, more than 2 pods' 8 cores, so compactors scale out (D30) | Est: majors every 30 min instead of 90; minors 3× as often |
| Data rewritten | ≈ 14 TB/day | Calc: 4,096 × 3.4 GB |
| Reading the base | one streaming GET per file (≈ 7 per major) | Default (D25) |
| GCS operations | ≈ 66k Class A a day (L1 36,864 + base 28,672); ≈ 0.54M Class B (L0 and L1 inputs ≈ 0.43M; manifests ≈ 82k, the shard's and the L0 manifest per job; base ≈ 29k) | Calc (§16) |
| Garbage collector | normal collector with `GOMEMLIMIT=3000MiB` (Default). The merge loop allocates nothing per row (§7), but the GCS client allocates a chunk buffer per resumable upload, so cycles run every few minutes. Their pauses can't reach writers or lookups, which run in other pods (§6.9). | Default |

---

## 10. Lookup service

### 10.1 API

`GET /v{N}/numbers/{number}`

- **`{number}`:**
  - E.164 (`+999000000001`), or national format with `?region=`, an ISO 3166 country code such as `IN`. There is no default region, because numbers come from every country: a number without `+` or `region` gets a 400;
  - normalized with `nyaruka/phonenumbers` to E.164 (I2), then turned into the phone token (D32);
  - checked for syntax only, never with `IsValidNumber`: the library's metadata lags new number ranges, and a number the producers already publish must not get a 400.
- **Access (I10):** callers are authenticated external users.
  - **Authentication:** with `E164HUB_AUTH_ISSUER` set (production), every request needs `Authorization: Bearer <token>`, an OIDC token from that issuer for `E164HUB_AUTH_AUDIENCE`. The pod checks its signature against the issuer's published keys, cached, and its expiry. Unset, as in local development and dev environments, there is no check.
  - **Rate limit:** each caller, by the token's `sub`, gets a token bucket of `E164HUB_RATE_LIMIT` requests a second per pod. A caller's real limit is that times the number of pods: enough to stop scraping, not an exact quota.
  - **Exposure:** production serves through an external HTTPS load balancer (GKE Gateway) with TLS.
  - **Metrics** count requests, 404s and rejections per caller, never numbers, so unusual scraping shows.
- **`/v{N}`** maps to a schema ID through config, e.g. `E164HUB_API_VERSIONS=1:101,2:117`. The table's `e164hub.schema-groups` then gives the groups that schema covers, and so the columns vN returns.

| Status | Body |
|---|---|
| 200 | `{"number":"+999000000001","schema_version":2,"recorded_under_schema":1,"as_of":"2026-12-08T10:15:30Z","fields":{…}}`. `fields` holds exactly vN's columns, with names from the proto; nulls are `null`; `number` is the row's `phone_token` decrypted (D32), so it is the E.164 form of the requested number; `elected_name` is decrypted (D33). `recorded_under_schema` and `as_of` describe the newest record merged into the answer: its API version (null if its schema ID has none) and its Kafka timestamp. |
| 400 | `{"error":"invalid_number"}` |
| 401 | `{"error":"unauthenticated"}`: no token, or one that fails the check (production only) |
| 429 | `{"error":"rate_limited"}`, with `Retry-After` |
| 404 | `{"error":"not_found"}` or `{"error":"unknown_version"}` (N isn't configured) |
| 503 | `{"error":"not_ready"}` while the index loads, or while the table doesn't have vN's schema yet |

Logs never contain the number or the name. At most they hold the first 8 hex characters of the token.

### 10.2 How a lookup runs

1. **Compute the key:** normalize to E.164 → phone token (D32) → shard = `toPositive(murmur2(token)) % 256`.
2. **Sources:** the shard's base and its recent (L0 and L1) files, the same for every `/vN`.
3. **Base:** binary-search the shard's row-group list to find one row group.
4. **Recent files:** for each file, pick the row group whose token range covers the token and test its bloom filter in memory. Usually nothing matches.
5. **Read** all candidate row groups in parallel with ranged GETs.
   - **Hedging:** if a read hasn't answered after the recent p95 (initially 50 ms), send a duplicate request.
   - Hedges are capped at 10% of reads.
6. **Find the row:** in each row group, binary-search `phone_token`, then take that row's values from the other columns.
7. **Answer:** merge the rows found by group (§11.3), only for the groups vN covers. Keep vN's columns, decrypt the token into `number` and open the sealed fields, respond.

**Expected reads per lookup: ≈ 1.10** (Calc). That's:
- 1 base read;
- ≈ 0.04 bloom false positives: up to 19 recent files × ≈ 0.2% at 14 bits per key (§5.4; revision 3 had 0.19 at 10 bits);
- ≈ 0.04–0.08 for numbers that changed since the shard's last major.

Hedges add up to 5% more in normal operation (one read in 20 passes the p95), never more than the 10% cap. The reads run in parallel, so latency is about one GCS read.

### 10.3 The in-memory index

The index is kept per shard:

| Part | Content | Size | Basis |
|---|---|---|---|
| Base | sorted array of row groups: first token (16 B), file, offset, length, rows | ≈ 35 MB | Calc: 862k row groups × 40 B |
| Recent | for each L0/L1 file and row group: token min/max, offset, length, rows, bloom filter bits | ≈ 0.55 GB typical, 1.1 GB worst case | Calc: 625M keys × 14 bits at the end of a 90-min cycle; majors are staggered, so the typical total is half |
| Schema | `e164hub.schema-groups`, `e164hub.field-groups`, the current schema | small | — |

**How it is built:**
- When a commit is announced, the pod reads the new metadata.json and manifest list, the L0 manifest, and the manifests of shards whose L1 or base files changed (§5.5).
- It then reads the tail of each new file once. That's one suffix read per file, sized by tier: 256 KiB for L0, 1 MiB for L1, and 4 MiB for base, which covers the base footer (Default). A second read is made only when the tail is bigger. The pod needs a base file's footer only, never its filters.
- A new snapshot is used only after all its new files are loaded. Lookups switch to it with an atomic pointer swap, so no lookup ever waits on a file it hasn't seen.
- **GCS reads per pod:** ≈ 0.49M a day: ≈ 434k file tails (L0 368,640, L1 36,864, base 28,672) and ≈ 58k metadata objects (Calc, §16).

**If compaction falls behind:**
- Bloom memory can exceed its 1.25 GiB budget (Default). The oldest files' filters are then dropped and those files are treated as "maybe".
- That costs more reads, but answers stay correct, and an alert fires.

### 10.4 Freshness, startup and stale files

- **Freshness (Calc):** up to 60 s until the file closes, + up to 15 s until the next commit cycle, + ≈ 1 s to commit, + 5 s until the switch (D31). That's ≤ 82 s worst case and ≈ 45 s typical.
  - A pod that misses an announcement: up to 76 s until the commit, + up to 30 s until its hint read, + a few seconds to load. That's ≤ ≈ 110 s.
- **Switching versions (D31):**
  - On an announcement, or when the 30-s read of `version-hint.text` finds a newer version, the pod loads it in the background, in order: version N+1 is swapped in only after N.
  - At `activate_at_ms`, by the pod's clock, it swaps the loaded version in with one atomic pointer swap. A version found only through the hint read has usually passed its switch time, so it is swapped in as soon as it's loaded and doesn't fail readiness: after a Kafka failure every pod would find it at once, and failing them all would stop lookups (N8).
  - **Behind:** if a version's switch time has passed and the pod hasn't finished loading it, the readiness probe fails, so the Service stops sending it new requests. Requests already running finish. It becomes ready again once it has swapped in every version whose time has passed. `lookup_behind_seconds` measures how long.
  - Loading a version takes ≈ 0.3–1 s (Est → T6.2): metadata, manifest list, the L0 manifest, and up to 256 new file tails read in parallel. The 5-s delay leaves room for a slow GCS read; T6.7 measures how often a pod still misses it.
  - Pods switch within their clocks' skew of each other, milliseconds with NTP. A client that asks two pods within that window may see two versions; after it, never.
- **Startup** needs only GCS, so a pod restarted during a Kafka outage still serves (D23):
  1. Read `version-hint.text`, step forward while `v(N+1)` exists, then load metadata, manifests and every file tail. The pod is ready once that's done and it has every version whose switch time has passed, roughly 30–60 s (Est → Phase 6).
  2. Subscribe to `e164hub.commits` at its end offset, then read `version-hint.text` once more to catch commits made during step 1. Versions only move forward, so an announcement for a version already loaded is ignored.

  If Kafka is unreachable, the pod serves what it loaded and keeps retrying the subscription. Nothing is committed while Kafka is down, because the committer reads its input from Kafka too. The 30-s hint read still finds new versions, if there are any. If the pod falls behind anyway, it stops serving (D31) and `lookup_behind_seconds` alerts.
- **A read that returns 404** means the file was already deleted, so the pod has missed announcements. One reload runs for the whole pod: from the last version it loaded up to the current one, the same incremental load an announcement triggers, not a full restart. Requests that get a 404 meanwhile wait for that reload and retry once. Without the single shared reload, every request that hit a deleted file would start its own 30–60 s full load.
- **Freshness is measured,** not only calculated: when a pod swaps in a snapshot, `lookup_freshness_seconds` records, for each new writer file, now − `src_ts_min` (§6.7). That is how long the file's oldest record took to become visible (spec N3). The Kafka timestamp is the producer's clock unless the raw topic uses `LogAppendTime`.

### 10.5 Memory per pod

| Item | Size |
|---|---|
| Base index | ≈ 35 MB |
| Bloom filters | at most 1.25 GiB (budget); ≈ 0.55 GB typical |
| Read buffers | ≈ 100 MB at the 1,000/s peak (≈ 55 reads in flight across pods, ≈ 1 MB each, plus decoded pages) |
| Runtime | ≈ 300 MB |
| **Total** | **≈ 1.75 GB** of 4 GiB |

- **Settings:** the normal Go collector, with `GOMEMLIMIT=3000MiB` (Default).
- **Why the limit:** without it, the default `GOGC=100` lets the heap grow to twice the live ≈ 1.75 GB before collecting, close to the 4 GiB pod limit. With it, cycles come more often once the heap nears 3 GB.
- **Why cycles stay cheap:** the bloom filters and the base index are large pointer-free arrays, which the collector doesn't scan. Only the small pointer-holding part of the index is marked.
- The no-allocation rule applies to writers only.

### 10.6 Availability (D23)

| Item | Setting |
|---|---|
| Replicas | At least 3, one per zone (`topologySpreadConstraints` on zone). Losing a zone leaves enough CPU for the peak (§3.5). |
| Deploys | Rolling update with `maxUnavailable: 0`, `maxSurge: 1`; a PodDisruptionBudget with `maxUnavailable: 1` |
| Readiness | Ready only when the index is loaded (§10.4) |
| Dependencies while serving | GCS only. Kafka, the committer, compactors and the registry can all be down; answers just get older. |

### 10.7 Reader choice: Go (D18)

Revision 5 kept two readers and left spike S2 to choose: our Go reader, or DuckDB planning each lookup with `iceberg_scan` while Go warmed its caches on each announcement. Revision 6 picks the Go reader without building or measuring the DuckDB variant. DuckDB stays in the tests and for ad-hoc queries.

| | Go reader | DuckDB, warmed by Go |
|---|---|---|
| Work per lookup besides reading the row group | a binary search in memory | parse metadata.json (≈ 0.2 MB, Est) and decode the manifest list, the shard's manifest and the shared ≈ 1.5 MB L0 manifest (§5.5), unless DuckDB caches the decoded form. Its docs don't say that it does. At 1,000 lookups/s that would be ≈ 1.7 GB/s of JSON and Avro to decode. |
| GCS reads per lookup | ≈ 1.10 (§10.2), counted by our own transport | unknown: it depends on whether DuckDB's caches keep metadata between queries, and on whether it fetches a row group's ≈ 47 column chunks in one request or several. Either one going the wrong way multiplies the dominant cost (§16.2). |
| Undoing D25 to help it | — | putting L0 files back in per-shard manifests would cut the decoding but costs ≈ +$1.8/day (§5.5) |
| GCS credentials | workload identity | HMAC keys with the core `httpfs` extension; the community `gcs` extension takes ADC or access tokens, but it is third-party code in the request path |
| Maturity | ours, checked by three independent readers (§7) | the `iceberg` extension is marked experimental |
| Build and memory | pure Go; bounded by our own index and budget | cgo; extensions bundled for offline loading; caches outside Go's memory limit, sized with `memory_limit` |
| Local development | fake-gcs-server's JSON API | the XML API DuckDB uses for `gs://`, which fake-gcs-server may not answer |
| Freshness | committed versions only, all pods switching together (D31) | committed snapshots only |
| Code saved | — | the lookup's index and merge code only; the compactor needs `parquetread` anyway (§7) |

**Why Go.** At best, DuckDB would equal the Go reader on GCS reads and latency, and only if cache behavior its docs don't describe goes its way. It would cost more CPU per lookup, a new kind of credential or a third-party extension, and cgo. What it saves is the smallest part of the lookup. Dropping it also shortens S2 to one reader and leaves one lookup build in Phase 6.

**Your rule still holds:** DuckDB would serve lookups only if its Iceberg extension did the planning itself. It doesn't serve them at all now.

**DuckDB stays in tests:** `iceberg_scan` and pyiceberg must return the same rows as our reader, which also proves our metadata is valid Iceberg (spec N7, §17.2).

---

## 11. Schema versions

### 11.1 Additive schemas (D22)

- New schema versions only add fields. A field keeps its number, name and type forever: nothing is removed, renamed, renumbered or retyped.
- **Checked twice,** with the same code in `tableschema`, which compares each subject version with the one before it:
  - by the writer when it first sees a schema ID (§6.1);
  - by the committer before it changes the table (§8.1, step 3).
- **On a violation:** the writer pauses the partition and the committer refuses the schema. `schema_rejected_total` alerts. Nothing is skipped.
- **Why we check ourselves:** the registry's protobuf compatibility modes allow deleting fields (I7).

### 11.2 Column groups

- **Group k** holds the fields first added by the k-th subject version that adds any. Group 1 is every v1 field.
  - A version that adds no fields (say, only comment changes) adds no group. Its records cover the same groups as the version before it.
- **A record covers groups 1..n,** where n is the number of groups its schema includes. Schemas are additive, so a schema always covers a prefix of the groups.
- **A record sets every column in the groups it covers,** nulls included.
- **A field's group never changes,** again because schemas are additive.
- **Groups follow the registry's version order, not arrival order.** A writer that sees v3 before v2 still fetches v1, v2 and v3, so every pod derives the same groups.
- **Soft-deleted versions still count.** Group numbers come from the full version history, so a soft-deleted v2 doesn't shift v3's fields into group 2. A hard-deleted version can't be recovered, so the committer also keeps the mapping in `e164hub.field-groups` and alerts if the registry's history ever disagrees with it.
- **Who knows the groups:**
  - the writer and the committer derive them from the registry;
  - the committer records them in the table (`e164hub.schema-groups`, `e164hub.field-groups`, §5.1);
  - the compactor and the lookup read them from there.
- **Order columns:** each group k ≥ 2 has an order column `_ord_k` (§5.2). Group 1's is `src_order`, because every record sets group 1.

Example, used in the rest of this section (subject `e164hub.phone-profiles-value`; the fields are illustrative):

| Subject version | Schema ID | Fields | Groups covered |
|---|---|---|---|
| 1 | 101 | `name`, `carrier`, `city` | 1 |
| 2 | 117 | v1's fields + `spam_score`, `business_flag` | 1–2 |

- Group 1 = `name`, `carrier`, `city`.
- Group 2 = `spam_score`, `business_flag`, with order column `_ord_2`.
- `e164hub.schema-groups` = `101:1,117:2`.

### 11.3 Merge by group

Every stage that sees several rows for one number merges them the same way: the writer at file close (§6.3), minor and major compaction (§9.3), and the lookup (§10.2).

**Rule:** for each group, take the group's columns from the row with the highest order key for that group (D27).
- **Group 1, with `src_order`, `src_ts` and `source_schema_id`:** from the row with the highest `src_order`.
- **Group k ≥ 2, with `_ord_k`:** from the row with the highest non-null `_ord_k`. If every row's `_ord_k` is null, the group stays null.
- **Ties:** equal order keys come from copies of the same record, or from two records of one number with the same version. Either can be used: copies are identical, and a version that repeats with different content is upstream's error. Time keys carry the offset's low bits, so two records stamped in the same millisecond aren't a tie.
- **Arrival order doesn't matter.** Records can come late, twice, after a rewind, or from a recreated topic; only their order keys count. The example uses small numbers for order keys. The same cases are the first entries in `testdata/conformance/` (§17.2).

**Why this is safe at every stage:** the rule is associative, commutative and idempotent. It doesn't matter how a number's records are split across files and tiers, in which order they are merged, or whether some are merged twice. Duplicates, zombie writers and rewinds therefore give the same answer.

**Example.** Number X, with the schemas from §11.2. Its records, by order key:

| Order key | Schema | Record |
|---|---|---|
| 100 | v2 | Asha, Jio, Pune, spam_score 7, business_flag false |
| 150 | v2 | Asha B., Jio, Pune, spam_score 8, business_flag false. Skipped at first because of a bug, then re-ingested later by a rewind. |
| 200 | v1 | Asha K., Jio, Mumbai, from a producer still on old code |
| 300 | v2 | Asha K., Airtel, Mumbai, spam_score null, business_flag true |

X's stored row after each event:

| After | name | carrier | city | spam_score | business_flag | `src_order` | `_ord_2` | Why |
|---|---|---|---|---|---|---|---|---|
| 100 arrives | Asha | Jio | Pune | 7 | false | 100 | 100 | A v2 record sets both groups. |
| 200 arrives | Asha K. | Jio | Mumbai | 7 | false | 200 | 100 | Group 1: 200 > 100, so it's replaced. Group 2: a v1 record doesn't carry it, so it stays. |
| 150 re-ingested | Asha K. | Jio | Mumbai | 8 | false | 200 | 150 | Group 1: 150 < 200, so it's unchanged. Group 2: 150 > 100, so it's replaced. |
| 300 arrives | Asha K. | Airtel | Mumbai | null | true | 300 | 300 | Both groups are newer. The record's null replaces 8. |

After the third event:
- `/v1` returns Asha K., Jio, Mumbai.
- `/v2` returns the same plus spam_score 8 and business_flag false.
- Both say `recorded_under_schema: 1`: the newest record merged in (order key 200) is a v1 record.

**Across stages.** Say the last major ran after the record with order key 100, so the base holds X's first row. The v1 record at 200 sits in an L0 file as its own row: Asha K., Jio, Mumbai, null, null, `src_order` 200, `_ord_2` null. A `/v2` lookup reads both rows:
- group 1 comes from the L0 row, because 200 > 100;
- group 2 comes from the base row, because the L0 row's `_ord_2` is null.

That is the second stored row in the table above. The next major does the same merge and writes the result into the new base.

**Why an order key per group, not one per row:** with only `src_order`, the re-ingested record at 150 would lose to the row at 200 entirely. spam_score would stay 7, although 8 is the newest v2 value (Appendix A).

### 11.4 Rolling out a new version

Example: v3 = schema 130.
1. **Register v3** under the subject. If the registry's compatibility mode (I7) is strict, a non-additive v3 is refused here already.
2. **Add `3:130` to the committer's `E164HUB_API_VERSIONS`** and restart it. At startup it adds v3's group to the table (§8.2), so the schema exists before any v3 file does.
3. **Producers switch to v3.** In each partition, the first v3 record closes the open file and opens a wider one (§6.3).
4. **Add `3:130` to the lookup's `E164HUB_API_VERSIONS`.** `/v3` answers at once. Group 3 is null for numbers that have no v3 record yet.

There is no fill, no extra table, and no extra storage beyond the new columns. Each shard's next major rewrites its base with the new columns (§9.2). `/v1` and `/v2` keep working unchanged, and older-schema records keep updating their own groups indefinitely.

If step 2 is skipped, the committer adds the schema when the first v3 file arrives, which needs the registry at that moment (§8.1, step 3).

### 11.5 The day-0 dump (D28)

On day 0, upstream publishes every number once on the raw topic, with the same schema, keys and partitioner as ordinary changes. It holds changes back until the dump is fully published, then sends only changes (I14, I21). The dump is ordinary traffic to every component: there is no separate loader, mode or gate.

- **Order:** dump records and changes come from the same producers, which stamp each record when it is sent (I15). Changes are held back until the dump is published, so every change is stamped after every dump record and wins (D27). If a held-back change were stamped when it was made instead, it could lose to the dump record of a number read before the change but sent after it.
- **Size and time:** 7–8B records, ≈ 0.9–2.6 TB on the topic (Est: × 120–350 B, as I19). Writers are sized for the ≈ 350k rows/s peak (§3.1), so reading the dump takes ≈ 6 h. If upstream publishes faster, the writers work through the backlog and lag alerts fire until it drains. Retention must hold the dump until it is read; 3 days (I6) is plenty.
- **Files and compaction** follow the peak pattern. Each partition fills an arena about every 30 s (Calc: 16 MiB ÷ ≈ 410 B per row ÷ 1,356 rows/s), so each shard gets a minor about every 5 min. Majors fold the dump into each shard's base, which grows from nothing to ≈ 3.4 GB (§3.3).
- **Lookups serve as always.** A number the dump hasn't reached yet returns 404, as a number that doesn't exist does. Answers are correct throughout.
- **Lookups cost the same as usual.** Recent files grow three times faster than at the average rate, so majors run on size (D29), about every 30 min per shard instead of 90. That keeps bloom filters within the 1.25 GiB budget (§10.3). Without it they would reach ≈ 1.65 GB typical and ≈ 3.3 GB at worst, and lookups would make ≈ 2.9 GCS reads each instead of ≈ 1.1 (Est). Compaction takes ≈ 4–7 of the compactors' 8 cores meanwhile, since the base is still small (§9.4).
- **Knowing it's in:** upstream reports when the dump is published. Writer lag back near zero with no open gap (§8.4) means it's ingested, and `lookup_freshness_seconds` (§10.4) shows it served.
- **Cost:** GCS operations are about those of 6 h at peak. Moving the dump between Kafka zones costs ≈ $20–75 once, mostly replication (§16.2).
- **A later full re-publish** is handled the same way.

---

## 12. Security and PII

### 12.1 Phone tokens

- **What and how (D32):** the number in E.164 (`+` and up to 15 digits), padded with zero bytes to 16, encrypted as one AES-256 block. Every language's standard library has AES, so upstream needs no special library. This is safe only because each number is exactly one block; the same construction must never be used on longer data.
- **Key:**
  - `E164HUB_TOKEN_KEY` (base64, 32 bytes) and `E164HUB_TOKEN_KEY_VERSION`, behind a `KeyProvider` interface so Vault can replace env vars later.
  - Upstream producers and lookup pods hold it, and loadgen and `e164hub-partcheck` hold a test key. Writers, the committer and the compactor never need it.
  - The committer records the version in `e164hub.token-key-version` when it creates the table. A lookup pod whose version differs refuses to start, because every lookup would miss.
- **This is pseudonymization, not anonymization.** Anyone with the key can decrypt every token. Protect the key, and add rate limits to the API (I10).
- **Test vectors:** `testdata/token_vectors.json` lists synthetic numbers and their tokens under a published test key, so each producer can check its implementation.
- **Key rotation** means every producer switching at once and rewriting the whole table, since every token and shard changes. It isn't planned.

### 12.2 `elected_name`

- **Cipher:** XChaCha20-Poly1305 (`golang.org/x/crypto/chacha20poly1305`, `NewX`).
  - Each value gets a random 24-byte nonce from `crypto/rand`.
  - The associated data is `phone_token`, so ciphertext moved to another row fails to decrypt.
- **Stored as** `key version (1 B) ‖ nonce (24 B) ‖ ciphertext ‖ tag (16 B)`, i.e. the name + 41 bytes.
  - Each value carries its own key version because a merged row can take its groups from different records (§11.3), so one per-row key version column could be wrong. This replaces revision 2's `enc_key_version` column.
- **Who seals:** upstream producers, before sending (D33), with the current key and its version (1–255). They have the phone token for the associated data, since they computed it.
  - Go has it in `golang.org/x/crypto`. Most other standard libraries lack XChaCha20-Poly1305; libsodium (`crypto_aead_xchacha20poly1305_ietf`) has bindings for every common language, and Google Tink has it too, with its RAW output prefix.
  - `testdata/seal_vectors.json` gives known answers with fixed nonces, so each producer can check its code.
- **Who opens:** lookup pods, with a map of version → key (`E164HUB_ENC_KEYS`). A value that fails to open gets a 500, and `lookup_open_failures_total` goes up and alerts (§15): a producer used a wrong key or token, and answering with a null name would be wrong data.
- **Who holds no key:** writers check only the framing (§6.1 step 6). The compactor copies ciphertext without opening it.
- **Why not AES-GCM:** with random nonces, a key is limited to about 2³² messages, and 10B/day passes that in under a day.

### 12.3 Other

- Log lines for skipped records hold partition, offsets and reason only, never the key or payload. Skip files add the schema ID and timestamp (§8.4).
- The sample data, which may have held real numbers and names, was removed (2026-12-22) and was never in the e164hub repository (§18.1).

---

## 13. Fencing and garbage collection

### 13.1 Fencing (stopping stale processes from doing damage)

| Where | Risk | Protection |
|---|---|---|
| Writer | A stalled pod uploads and publishes after its partition moved | None needed: same rows, same offsets. Kafka rejects its offset commit, and compaction removes the duplicates. |
| Writer, very late | It publishes after GC could have deleted its file | The committer rejects descriptors with `LogAppendTime − object_created > 12 h`, both server times (§8.1) |
| Raw topic | Recreated, or moved to another cluster, so offsets start again from 0 | Ordering is unaffected (D27). Accounting starts afresh for the new topic ID and alerts (§8.1) |
| Every object | Two processes write the same name | Random suffix + `ifGenerationMatch=0`, so nothing is overwritten |
| Committer | Two active during failover | `v(N+1).metadata.json` is create-only-if-absent |
| `version-hint.text` | A stale committer moves it backwards | Written with a generation match; readers never move backwards |
| Compactor | A stale job finishes late | The committer accepts a replace only if all its inputs are still live |
| Garbage collection | Deleting a file that's still needed | Rules in §13.2 |

### 13.2 Garbage collection (runs in the committer)

- **Replaced files:** deleted once the last snapshot that references them expires (60 min).
- **Old metadata:** the last 100 `metadata.json` files are kept.
- **Orphans:** checked daily, at 03:00 UTC by default.
  1. List every object under the table.
  2. *Then* read the latest metadata and collect everything referenced by retained snapshots.
  3. Candidates = listed − referenced.
  4. Delete a candidate only if it was created before the cutoff:
     - normally `now − 24 h`;
     - if `e164hub.files` has uncommitted descriptors, the oldest one's `LogAppendTime − 24 h`.
- **Together with §13.1:** a file older than 24 h can never be committed, and a file younger than 24 h is never deleted.
- **Retention:** `e164hub.files` keeps 7 days, which must be longer than any committer outage you're willing to tolerate.

---

## 14. Failures and recovery

| Failure | What happens | Recovery |
|---|---|---|
| A producer normalizes a number differently, or uses the wrong token or name key | Wrong token: its records are stored where no lookup looks, and the writer can't tell (D32). Wrong name key or token as associated data: lookups of those numbers get a 500 and `lookup_open_failures_total` alerts (D33). | Caught before go-live by T7.7 against the shared test vectors. Afterwards, fix the producer and re-publish the affected numbers. |
| Writer pod crashes | Its partitions stop for up to 15 s (session timeout) | New owners resume at the committed offsets and rewrite at most ~60 s of rows; compaction collapses the duplicates |
| Writer pod stalls | It becomes a zombie | §13.1 |
| GCS slow or erroring | Uploads retry from their buffers | Backpressure pauses fetching and lag grows; no data is lost |
| Committer down | No new commits; writers keep going | The standby takes over after the session timeout and commits the backlog in large batches |
| Committer down for hours | L0 files pile up uncommitted, so compaction can't start on them. When they are committed, lookups load all their filters at once and the L0 manifest grows | Minors start at once on every shard over its threshold; until they catch up, lookups may go over the filter budget and degrade (§10.3), and `lookup_filter_bytes` alerts |
| An upload's answer is lost after it succeeded | The retry gets 412 | The CRC32C check settles it (§4.4) |
| Raw topic recreated or moved to another cluster | Offsets start again from 0 | Values still merge correctly: order keys don't depend on offsets (D27). Point writers at the new topic; `committer_raw_topic_changes_total` alerts, and the old topic's unread tail shows as a gap until it's read or closed (§8.4). Copies of old records on the new topic are harmless: they lose to newer stored values. |
| Transactional records on the raw topic | The partition pauses and alerts (§6.1) | Answer I5; reading transactions needs a design addendum |
| Compactor down | Recent files pile up, lookups read more, bloom memory grows ≈ 0.7 GB/h (417M keys/h × 14 bits) | Alert after 2 missed majors on any shard; lookups degrade per §10.3 |
| Schema registry down | New schema IDs can't be decoded. A new schema the table doesn't have yet can't be added, so commits wait if a file needs it. | Those partitions pause; known schema IDs continue. Committer startup doesn't need the registry when the configured schemas are in the table (§8.2). Adding the schema before producers switch (§11.4) avoids the commit wait. |
| Non-additive schema, or one from another subject | The writer pauses the partition; the committer refuses the schema; `schema_rejected_total` alerts | Open (I16). The waiting records keep their schema ID, so fixing the registry doesn't release them. The default: producers re-publish the affected numbers under a corrected schema, and an operator, with your approval, moves the partition's offset past the waiting records. They then show as a gap until closed as `ACCEPTED_LOSS` (§8.4). Approval can come before the re-publish, because the pause also holds back every other producer's records in those partitions (I16, spec F5). |
| Bad record | Skipped, recorded in a skip file, logged without the key or payload, alerted (§6.8, §8.4) | Our fault: fix it, then rewind the partition to the first skipped offset (§6.1). The producer's: report it and close the skip. |
| Flood of bad records | The partition pauses and alerts; its good records wait too | §6.8 |
| Raw records missing: deleted by retention before we read them, or jumped over | The gap check alerts after 5 min (§8.4) | Rewind if the raw topic still has them; otherwise close the gap as `ACCEPTED_LOSS` |
| Lookup pod down | The other replicas serve | The restarted pod reloads from GCS |
| Lookup pod behind (slow GCS reads, a missed announcement) | It fails readiness and gets no new requests; the others serve (D31) | It catches up through the next announcement or the 30-s hint read, then serves again |
| Every lookup pod behind | Lookups fail instead of answering from an old version (D31) | Only GCS trouble can cause it; pods serve again once they catch up |
| Zone down | One of ≥ 3 lookup pods is lost; the others carry the peak (§10.6). Writers and compactors on that zone rebalance. | Pods reschedule in the remaining zones |
| Deploy | Rolling update with `maxUnavailable: 0` and a disruption budget (§10.6) | — |
| Day-0 dump | Writers run at peak for ≈ 6 h. Lookups answer 404 for numbers the dump hasn't reached and make more GCS reads (§11.5) | Nothing special; majors run on size (D29) |
| Kafka down | Writers, the committer and compactors pause. Lookups keep serving the last snapshot, and a restarted lookup pod still starts (§10.4). | Resumes from committed offsets |

---

## 15. Observability

Metrics are exported to Prometheus.

| Metric | Alert when |
|---|---|
| `writer_consumer_lag_seconds` (per partition) | > 5 min (expected during the day-0 dump if upstream publishes faster than writers read, §11.5) |
| `writer_arena_free`, `writer_outbuf_free` | 0 for more than 2 min |
| `writer_skipped_total{reason}` | > 0 |
| `writer_paused_partitions{reason}` | > 0 |
| `committer_oldest_offset_gap_seconds` | > 5 min |
| `committer_count_mismatch_total` | > 0 |
| `writer_old_schema_records_total` (per partition) | never (informational) |
| `schema_rejected_total` (writer, committer) | > 0 |
| `writer_gc_cycles_total` | more than 1 per hour per pod (§6.9) |
| `writer_gc_pause_seconds` | any pause over 1 ms |
| `writer_pool_fallback_total` | > 0 for 15 min (a pool is too small, §6.9) |
| `writer_heap_alloc_bytes_total` | never (informational; the rate should stay under ≈ 0.5 MB/s) |
| `committer_raw_topic_changes_total` | > 0 (§8.1) |
| `writer_record_ahead_seconds` | > 1 s for 5 min (§6.1) |
| `writer_skipped_total{reason="order_in_future"}` | > 0 (§6.1) |
| `lookup_freshness_seconds` | p99 > 120 s for 10 min (spec N3), outside the day-0 dump and catch-up after an outage or rewind; also reported as p50, p99 and max (§10.4) |
| `committer_last_commit_age_seconds` | > 2 min |
| `committer_replace_rejected_total` | > 0 (informational) |
| `compactor_last_major_age_seconds` (per shard) | > 3 h |
| `lookup_latency_seconds` | p99 > 100 ms for 10 min |
| `lookup_requests_total{status}` | 5xx above 0.1% of requests for 5 min |
| `lookup_ready_pods` | fewer than 3, or none in some zone |
| `lookup_snapshot_age_seconds` | > 5 min |
| `lookup_behind_seconds` (per pod) | > 30 s: the pod has stopped serving because it hasn't loaded a version whose switch time has passed (D31) |
| `lookup_open_failures_total` | > 0: a sealed value didn't open, so a producer used a wrong key or token (§12.2) |
| `lookup_gcs_reads_per_request` | average > 1.3 for 15 min (expected ≈ 1.10, §10.2) |
| `lookup_filter_bytes` | above budget |
| `gcs_ops_total{class,op,component}` (every component) | Class A or Class B count over the last 24 h more than 25% above §16 |

---

## 16. Cost

No budget is set (your choice, 2026-12-22). These are estimates; T7.4 measures them on GCP.

### 16.1 Assumptions

- **Prices:**
  - Class A (writes and lists): $0.005 per 1,000 operations. Class B (reads): $0.0004 per 1,000. Both are from Google's pricing examples, for a US region; the asia-south1 figures still need confirming on the pricing page (§21).
  - Standard storage: $0.0253 per GB-month in asia-south1 (Google's pricing table; older copies show $0.023).
- **What counts as one operation:**
  - Every GET counts once, whether ranged or streamed.
  - A completed resumable upload counts as one Class A operation.
  - Deletes are free.
- **Network:** pods run in asia-south1 with the bucket. Reads from another region would add network charges.
- **Kafka traffic across zones is ours to pay** (I19): the Redpanda brokers are VMs in our project, and GCP bills ≈ $0.01/GB for every byte between zones, whether inside one VPC or across peered ones. Only traffic within a zone is free. The Kafka line below gives the figures.
- **Lookup load:** the 100/s average. The 1,000/s peaks are short and don't change the daily total much.
- The Redpanda brokers' VMs, disks and licence are not included.

### 16.2 Cost per day

| Item | Rev 3 | Rev 4 | Basis (rev 4) |
|---|---|---|---|
| **Class A** | | | |
| L0 files | 369k · $1.84 | 369k · $1.84 | Calc: 256 × 1,440 |
| L1 files | 37k · $0.18 | 37k · $0.18 | Calc: 256 × 144 |
| Base files | 217k · $1.09 | 29k · $0.14 | Calc: 4,096 majors × 7 files, one resumable upload each (§9.2) |
| Manifests | 403k · $2.02 | 47k · $0.23 | Calc: 5,760 L0 manifests + ≈ 41k shard manifests, one per minor or major (§5.5) |
| Manifest lists, metadata.json, `version-hint.text` | 23k · $0.12 | 23k · $0.12 | Calc: 5,760 cycles × (≤ 2 lists + 1 + 1) |
| Skip files | — | 0 normally | Calc: none without bad records; at most one per cycle, 5,760 · $0.03 (§8.4) |
| **Class B** | | | |
| Lookup reads | 11.2M · $4.50 | 9.5M · $3.80 | Calc: 8.64M lookups × 1.10 (§10.2). Hedges add up to 5%. |
| Lookup index loads, 3 pods | 3.1M · $1.25 | 1.48M · $0.59 | Calc: per pod 434k file tails + 58k metadata objects (§10.3) |
| Compactor reads | 2.3M · $0.92 | 0.54M · $0.21 | Calc: base 29k (streamed) + L0 and L1 inputs 0.43M + manifests 82k (§9.4) |
| **Operations total** | **≈ $11.9** | **≈ $7.1** | Class A ≈ 0.5M, ≈ $2.5; Class B ≈ 11.5M, ≈ $4.6 |
| Storage | ≈ $1.30 | ≈ $1.30 | Calc: ≈ 1.55 TB: base 0.86 + ≈ 0.05 per added group + recent 0.07 + replaced files kept ≤ 1 h, up to 0.57 |
| **Total** | **≈ $13.2/day** | **≈ $8.4/day** | Each new schema version adds ≈ $0.04/day of storage, not a second base |

**What each change saves** (D25):

| Change | Saves per day | Where it comes from |
|---|---|---|
| Separate L0 manifest (§5.5) | ≈ $2.2 | Manifest writes 403k → 47k; lookup manifest reads ≈ 1.2M → ≈ 0.14M |
| 512 MB base files, one request each way (§9.2) | ≈ $1.8 | Base writes 217k → 29k; compactor base reads 1.65M → 29k; lookup base-footer reads ≈ 650k → ≈ 86k |
| 14-bit filters on L0 and L1 (§5.4) | ≈ $0.5–0.7 | Lookup reads ≈ 1.25 → ≈ 1.10 per request; revision 3 rounded 1.25 up to 1.3 |

**Kafka traffic between zones** (I19), not in the totals above:

| Traffic | Per day | Basis |
|---|---|---|
| Replication to the other two zones | ≈ $24–70 | Est: 1.2–3.5 TB a day on the topic × 2 copies. zstd from producers makes the low end likelier; T7.4 measures it. The price of surviving a zone outage. |
| Upstream producers to leaders in other zones | ≈ $8–23 | Est: two thirds of 1.2–3.5 TB. Producers run in all three zones, so leader pinning can't help (I19). |
| Writers' fetches | ≈ 0 | Follower fetching (§6.5); ≈ $8–23 without it |
| Day-0 dump, once | ≈ $20–75 | Est: 0.9–2.6 TB, replicated twice, plus the producer leg |

**Raw topic storage** (I6), not in the totals above either:

| Item | Per day | Basis |
|---|---|---|
| 7 days in tiered storage | ≈ $6–19 | Est: 1.2–3.5 TB a day × 7 = 8.4–24.5 TB, one copy in GCS Standard at ≈ $0.023/GB-month. The day-0 dump adds ≈ $0.7–2/day for its first week. |
| Last 6 h on broker disks | in the Redpanda cluster's price | ≈ 0.3–0.9 TB × 3 replicas |

Kafka's traffic between zones (≈ $32–93/day) is the largest running cost in the system, about four to thirteen times the GCS operations. With raw topic storage, Kafka costs ≈ $38–112/day, against ≈ $8.4/day for the table.

**What's left:** lookup reads are ≈ 80% of Class B and over half of all operations. Without a cache tier, one read per request is the floor. These costs scale with request volume: at a sustained 1,000 req/s, lookup reads alone would be ≈ $38/day.

### 16.3 Freshness knobs and their price

Freshness is ≤ 82 s worst case, ≈ 45 s typical, including the 5-s switch delay (§10.4, D31); against a target of p99 ≤ 120 s (spec N3, D10). These are the knobs, priced against §16.2:

| Knob | Worst case | Typical | Cost per day | Basis |
|---|---|---|---|---|
| Today | ≤ 82 s | ≈ 45 s | — | §10.4 |
| Commit interval 15 s → 5 s | ≤ 72 s | ≈ 40 s | ≈ +$0.3 | Calc: 3× the L0 manifests, lists, metadata and hints (+≈ 58k Class A); shard manifests unchanged. Cheap because of the separate L0 manifest. |
| L0 close 60 s → 30 s | ≤ 52 s | ≈ 30 s | ≈ +$2.4 | Calc: 2× L0 files (+369k Class A), plus +1.1M lookup tail reads and +369k minor reads |

---

## 17. Local development and tests

### 17.1 docker-compose

| Service | Image | Notes |
|---|---|---|
| fake-gcs-server | `fsouza/fake-gcs-server` | `-scheme http -port 4443`; our services set `STORAGE_EMULATOR_HOST=localhost:4443` |
| Kafka | Redpanda (Kafka API) | Topics created by an init script. Redpanda's built-in registry is not used. |
| Schema registry | Karapace (`ghcr.io/aiven-open/karapace`, 6.2.x) (D16) | Stores schemas in a `_schemas` topic on the Kafka above; loadgen registers `phone_profile.proto` and the test-only `testdata/schemas/phone_profile_v2.proto` under `E164HUB_SCHEMA_SUBJECT` |
| writer, committer, compactor, lookup | our images | Same config as production, smaller sizes |
| loadgen | our image | Generates synthetic rows (§0.4) and produces Confluent-framed `PhoneProfile` messages (I1), keyed and partitioned with murmur2 |

### 17.2 Tests

| Kind | What |
|---|---|
| Unit | murmur2 against Kafka's Java test vectors; AES-256 (FIPS-197), token-vector and XChaCha20 known answers; protobuf decoding; encoder round trip; Thrift footer |
| Allocations | `testing.AllocsPerRun == 0` for decode → arena, token copy, sealed-field check, token and open (lookup), sort, merge by group and encode |
| Merge rule | Property tests: merging any split of a number's records, in any order and with duplicates, gives the same row (§11.3) |
| Conformance | `testdata/conformance/*.yaml`: language-independent cases, each a list of records (offset, timestamp, schema version, fields) with the stored row and the `/vN` answers they must produce. The §11.3 example is the first case. The `groupmerge` tests, the end-to-end oracle, the compactor tests and the lookup API tests all run the same cases. |
| Spec | The table written by the committer is read by DuckDB `iceberg_scan` (copied to a local directory, `allow_moved_paths`) and by pyiceberg `StaticTable`, before and after a schema change, with the shared L0 manifest holding files of many shards (§5.5). Both must return the same rows as our reader, with null for columns older files lack. |
| End to end | loadgen → writer → committer → compactor → lookup. Oracle: for every number and `/vN`, each group vN covers holds the values of the record with the highest order key that carried it (D27). |
| Chaos | Kill a writer mid-file; kill the committer between creating metadata and updating the hint; run two committers; SIGSTOP a writer for 30 s; kill a compactor mid-job; inject GCS errors and latency (toxiproxy in front of fake-gcs); deliver records out of order and late; recreate the raw topic mid-run and replay it from the start (D27) |
| Schema change | v1 → v2 mid-stream, with v1 stragglers interleaved and a rewind that re-ingests skipped v2 records. Check `/v1` and `/v2` (columns, values, `recorded_under_schema`), the oracle across writer, minor, major and lookup, and that majors rewrite old files with the new columns. A non-additive v3 pauses the partition, alerts and skips nothing. |
| Bad records (F6) | Inject one record for each skip reason in §6.1. Check the skip file, the counter, the alert and the log line, and that later records are served. Then make the decoder reject good records, fix it, rewind, and check that they are served and their skips show as recovered. A partition with only bad records still moves on. A flood pauses the partition, and it resumes both ways described in §6.8. |
| Accounting (N4) | After the end-to-end and chaos tests, every raw offset produced is covered and records read = accepted + skipped. Kill the committer between the skip file and the metadata: no skip is lost. Move an offset forward, delete raw records before they are read, and send a late descriptor: each raises the gap alert, and `close` clears it. |
| Privacy (F7, N6) | After the end-to-end and bad-record tests, decode every stored object and collect every log line, metric and error response. None may contain a test number, name, payload or key. |
| Availability (N8) | On GCP, under steady lookups: kill a lookup pod, roll out a deploy, stop ingest, stop Kafka, and restart a lookup pod while Kafka is down. 5xx responses stay below the §15 alert threshold. The zone drain is in the GCP load test. |
| Ops budget | Every GCS client goes through a transport that counts requests by class, operation and component (the source of `gcs_ops_total`, §15). The end-to-end test asserts ≤ 1.15 reads per lookup, zero manifest or metadata reads per lookup, one upload per file, and one GET per base file per major. The GCP load test asserts that daily counts are within 10% of §16.2. |
| Day-0 dump (F1) | loadgen sends a dump of every test number, then changes, while lookups run. During the dump every answer is the number's dump value or 404; afterwards every answer matches the oracle. Reads per lookup are recorded throughout. |
| No stale lookups (N3) | Three lookup pods under load while commits land every 15 s. Slow one pod's GCS reads past the switch delay, drop its announcements, and skew its clock by 50 ms. After each switch time, no answer from any pod comes from an older version; the slow pod leaves the Service and returns once caught up. |
| GC (N5) | 1 h at 2× per-pod peak on one writer, with `GOGC=off` and `GOMEMLIMIT=2500MiB`: at most one GC cycle, no pause over 1 ms, records/s during the cycle within 5% of the rate around it, allocation rate under ≈ 0.5 MB/s, `writer_pool_fallback_total` zero (§6.9). A 5-minute version runs in CI and checks the allocation rate. |
| GCP load test | 24 h at 116k rows/s with 3× bursts, and lookups at 100/s with bursts to 1,000/s; check memory, lag, p99, GC cycles and pauses on every writer, and GCS operation counts against §16.2. Also drain one zone during the peak. |

---

## 18. Repository changes

### 18.1 Remove

| Path | Why |
|---|---|
| `COLUMN_STATISTICS.md`, `STATISTICS_FIXES.md`, `scripts/test.sh` | Empty files |
| `test_schemas.go`, `cmd/test/importer` | Replaced by `testdata/` and `cmd/e164hub-loadgen` |
| `internal/{ingestion, datafile, manifestfile, manifestlist, metadata, model, avroutil, ocfwriter, buffer, pool, writerutil, partitionspec, snapshotspec}` | Replaced. Known bugs from the first review: row-reuse corruption, wrong bucket hash, invalid manifests, non-atomic metadata, file names that overwrite on restart. |

**You chose (2026-12-22):** the e164hub repository starts from a fresh first commit of the existing tree. That commit leaves out the two committed binaries (`importer`, 72 MB, and the 71 MB build output) and the removed sample data, which may have held real numbers and names. The old repository's history, which still holds them, stays on the owner's machine and is never pushed.

### 18.2 Keep and adapt

`internal/objectstorage` becomes `internal/gcs`, adding create-only-if-absent, generation-match writes, ranged and suffix reads, and listing.

The new layout and the dependencies, §18.3 and §18.4 in revision 5, are now §0.3 and §0.1.

---

## 19. Spikes

These run in Phase 0. Each has a pass/fail result that changes the plan.

| ID | Question | Pass when | If it fails |
|---|---|---|---|
| S1 | fake-gcs-server with the Go client via `STORAGE_EMULATOR_HOST`: create-only-if-absent, generation-match overwrite, ranged and suffix reads, 17 MiB single-request upload, 512 MiB resumable upload with `ifGenerationMatch=0` and 16 MiB chunks, a streaming GET resumed by a generation-pinned ranged GET, paginated listing, a retried create whose first attempt succeeded (412, §4.4), and the CRC32C of an object | Everything behaves like GCS | The failing cases run against a dev GCS bucket in CI |
| S2 | Real GCS in asia-south1, on the revision 4 layout, with the Go reader only (D18):<br>• 1 MiB ranged reads at 1,100/s, with and without hedging;<br>• the same with 256 KiB and 512 KiB row groups, to see what smaller reads save in latency and CPU;<br>• tail reads by tier (§10.3);<br>• CPU per lookup (TLS, zstd, decrypt, JSON) | p99 < 100 ms with hedging at 1,000 req/s, within ≈ 6 cores, ≤ 1.15 GCS reads per lookup | Use smaller row groups (the base index grows to ≈ 70–140 MB per pod), more hedging, or more lookup pods; if it still fails, we discuss a cache tier |
| S3 | iceberg-go: can it write manifests, manifest lists and metadata for files we wrote, with our summary property and our conditional create? Do DuckDB and pyiceberg read an evolved table: several schemas, older files lacking newer columns, and new field IDs below `last-column-id` (§5.5)? Do they read the shared L0 manifest, which holds files of every shard, alongside per-shard manifests? | Yes | We write our own on hamba/avro, validated by DuckDB and pyiceberg. If readers reject IDs below `last-column-id`, we reserve protobuf field numbers up front or map them to new IDs (needs a short design addendum) |
| S4 | Encoder prototype on the sample schema | 0 allocations; ≥ 50 MB/s raw per core; readable by parquet-go, pyarrow and DuckDB. Also measures bytes per row (to check 115 B), the bloom false-positive rate at 10 and 14 bits per row (to check ≈ 1% and ≈ 0.2%, §5.4; the Parquet spec's own table suggests ≈ 1.2% and ≈ 0.3%), and whether readers accept bloom sizes that aren't a power of two | Fix the encoder and revise the sizing. Power-of-two-only filters could double filter memory. |
| S5 | franz-go v1.22.4 with `WithPools` (`PoolDecompressBytes`, `PoolRecords`) and `Record.Recycle` (§6.9): bytes allocated per record and per second at 50k and 88k records/s; memory held by fetches and pools under the §6.6 settings; `KeepControlRecords` against a topic with transaction markers; revoke → flush → commit | With `GOGC=off` and `GOMEMLIMIT=2500MiB`, at 2× per-pod peak for 1 h: at most one GC cycle and no pause over 1 ms (I17) | Find what's left with the allocation profiler; pool it, or replace franz-go's decompressor with our own (`WithDecompressor`); shrink the arena pool to give `GOMEMLIMIT` more room |
| S6 | Phone token (AES-256) + XChaCha20 + nonce generation | 0 allocations; ≥ 200k operations/s per core | — |
| S7 | Real `.proto` (I1) and registry (I12): fetch by ID; `GET /schemas/ids/{id}/versions` and `GET /subjects/{subject}/versions/{v}`, on Karapace (local) and on the production registry, with its authentication; compile with protocompile, resolving schema references (e.g. `google/type/date.proto`) from the registry; read the message-index path producers use; build the decoder table, decode with zero allocations | Message is flat, every type is supported, references resolve, and both registries answer the calls | Extend the type mapping, or map nested fields to IDs (needs a short design addendum). If `/schemas/ids/{id}/versions` is missing, list the subject's versions and match the ID. |

S2 needs a GCP project, a bucket, and a VM or pod in the target region.

Spike code lives under `spikes/` (§0.3) and is never imported by production code. Each spike's task (T0.1–T0.7) ends by writing its results into this table.

---

## 20. Phases

Each phase's tasks, with their acceptance criteria and dependencies, are in [`docs/tasks.md`](tasks.md).

| Phase | Delivers | Done when |
|---|---|---|
| 0. Spikes | S1–S7 results written into this plan | Every spike passed, or the plan has been updated |
| 1. Foundations | Repo cleanup, Go 1.27, layout, `scripts/check.sh` and CI, conformance cases, config, observability, `e164`, `pii`, `wire`, `registry`, `tableschema` (additivity, groups), `kafka`, `arena`, the decoder, `groupmerge`, `gcs`, our topics' messages, docker-compose, loadgen | Loadgen messages decode with zero allocations; the merge property tests pass |
| 2. Parquet | `parquetenc`, `parquetread` | Files read correctly in parquet-go, pyarrow and DuckDB; zero allocations |
| 3. Iceberg and committer | Metadata and manifest writing, schema evolution, committer, announcements, shard events, snapshot expiry, skip files, gap check and `close` (§8.4) | DuckDB and pyiceberg read the table before and after a schema change; restart, two-committer and crash tests show no lost or duplicated commits |
| 4. Writer | Arenas; decode → merge → encode → upload → descriptor → commit; file widening; rebalancing; backpressure; coverage, skips and the pause (§6.8) | End to end works locally; the accounting test passes; at 2× per-pod peak for 1 h, memory ≤ 2 GiB, at most one GC cycle and no pause over 1 ms (§6.9); zero hot-path allocations; chaos tests pass |
| 5. Compactor and GC | Minor and major jobs, the merge by group, orphan GC | The oracle passes after compactions, including the schema-change test; under fault injection, GC never deletes a referenced or pending file |
| 6. Lookup | API, the Go index and reader (§10.2–10.3), hedging, degrade mode, startup without Kafka, the shared 404 reload, the freshness metric, zone spread | The oracle passes for every `/vN`; p99 < 100 ms at 1,000 req/s on GCP; ≤ 1.15 GCS reads per lookup; startup time measured |
| 7. Hardening | 24 h GCP soak, schema-change rehearsal (§11.4), zone-drain drill, dashboards, alerts, runbooks | Every §15 alert tested; cost within 20% of §16 |

---

## 21. Risks

| Risk | Impact | Mitigation |
|---|---|---|
| GCS tail latency | p99 over 100 ms | S2 runs first; hedged reads; smaller row groups |
| The real proto isn't flat or uses unsupported types | Data model rework | S7 before Phase 1 ends |
| Peak above 3× average | Lag until writers scale out | Writers autoscale on lag (D30); the ceilings are Redpanda's throughput and 256 partitions |
| Client libraries allocate | GC runs more than once an hour on writers | franz-go's pools (§6.9); S5 measures; our own decompressor if needed |
| The day-0 dump in the wrong order (I21) | A change published before its number's dump record loses to the older dump value, until the number's next change | Upstream holds changes back until the dump is published (D28) |
| A 3× peak lasting hours after go-live | Size-triggered majors (D29) need ≈ 7–11 cores against the compactors' 8. Compaction falls behind, and lookups make more reads (up to ≈ 2.9 per lookup, N2 at risk) | Compactors autoscale on overdue shards (D30) |
| The day-0 dump outlasts raw retention | Records deleted before they are read | ≈ 6 h of ingest against 7 days of retention; the gap check catches anything lost (§8.4) |
| Upstream clocks out of step (I15) | Several processes publish changes for one number; a change sent by a lagging clock within the skew of an earlier one loses to it, until the next change | Upstream keeps clocks in sync (NTP); `writer_record_ahead_seconds` shows clocks running ahead, and times more than 5 min ahead are refused (§4.3, §6.1). A lagging clock can't be detected here. |
| Held-back changes stamped when made, not when sent (I15) | A change made during the dump loses to the dump record of a number read before it but sent after it | Producers stamp at send time, the Kafka client's default (§11.5) |
| A producer uses a partitioner other than murmur2 | All its records are skipped and its partitions pause | I18; the writer's partition check; the flood pause (§6.8) |
| Kafka traffic between zones (I19) | ≈ $32–93/day, mostly replication | Follower fetching (§6.5); producers' zstd; measured in T7.4 |
| A refused schema pauses every partition its producer writes to | Ingest stops for all producers until an operator acts | Alert at once; an approved move-past can come before the re-publish (I16, §14) |
| Compaction falls behind | Slower lookups, more memory | Alerts, degrade mode, ≈2× spare compactor capacity |
| Writing our own Parquet and Iceberg code | Spec bugs | Three independent readers in CI |
| Key bytes differ between producers and the API | Lookups silently miss | I2; golden tests; writers check partition = murmur2(key) |
| ≈ 1.1 GB/s of GCS reads at the lookup peak | CPU or network limits on lookup pods | S2 measures; smaller row groups; more pods |
| The shared L0 manifest grows if compaction stalls | Bigger rewrites every commit, more decoding per reader | Minors cap it at ≈ 2,560 entries normally; `compactor_last_major_age_seconds` and the bloom budget alert first (§15) |
| GCS operation prices in asia-south1 differ from the figures used | §16 is off by the ratio | Confirm on the pricing page before Phase 7; `gcs_ops_total` measures counts either way (§15) |
| A non-additive schema reaches the topic | Its partitions pause until someone acts | Strict registry compatibility (I7); our check alerts at once; runbook (§14) |
| Registry down during a schema rollout | Commits wait for the new schema | Add the schema at committer startup before producers switch (§11.4) |

---

## Appendix A. Alternatives considered

| Option | Why not |
|---|---|
| Copy-on-write on every commit | Every commit touches all shards, so it would rewrite the whole table |
| Plaintext E.164 key on a locked-down topic, hashed by writers | You (2026-12-22): numbers must not travel on Kafka in plaintext (D32) |
| HMAC-SHA256 cut to 128 bits as the key | Collisions are unlikely (≈ 10⁻¹⁹), not impossible, and nothing could detect one. With so few possible numbers, an HMAC is no more one-way than AES. AES gives the same 16 bytes with no collisions at all (D32). |
| vtprotobuf for decoding | You (2026-12-22). It generates code for schemas known at build time, but writers learn new versions from the registry at run time, so fields added later would be dropped until a rebuild. Its structs also allocate per `optional` value and add a copy; our `protowire` decoder copies each value once into the arena with no allocation (§6.1). Our own topics carry a few messages a second, so faster code there saves nothing. |
| Merge-on-read with positional deletes or deletion vectors | Needs an index of all 7.5B keys to find old rows |
| Merge-on-read with equality deletes | 10B delete rows a day and slow reads |
| Kafka transactions | With a Deployment, a crashed pod's open transaction blocks `e164hub.files` until it times out |
| StatefulSet with static membership | Your decision |
| Consistent hashing for shards | The partition count is fixed, and identity mapping is exact and even |
| Pub/Sub notifications; polling `version-hint.text` as the main way to find versions | Your decisions. A 30-s hint read stays only as a safety net (D15, D31); 5 s was too aggressive (2026-12-22). |
| DuckDB in the request path, warmed by Go | Rejected in revision 6 (§10.7). At best it equals the Go reader, and only if cache behavior its docs don't describe goes its way. It costs more CPU per lookup, cgo, and HMAC keys or a third-party GCS extension. |
| Building both readers and letting S2 choose (revision 5) | Doubles the lookup work in S2 and Phase 6 for a variant unlikely to win (§10.7) |
| One manifest per shard holding all its tiers (revision 3) | L0 files arrive every minute in every shard, so ≈ 403k manifest writes a day (§5.5) |
| One manifest per group of 16 shards for L1 and base | Saves only ≈ $0.04/day over one per shard, and loses exact per-shard pruning (§5.5) |
| Closing per-partition L0 files sooner than 60 s | Closing at 30 s instead costs ≈ $2.4/day more, for ≤ 30 s fresher (§16.3) |
| One L0 file per writer pod, for all its partitions, every 15 s | You (2026-12-22): every component would need bookkeeping for which shard owns which part of a file, plus a second partition layout, for ≈ 24 s less delay and ≈ $1.8/day. Revision 4 had deferred it. |
| Carrying bloom filters or file lists to lookups over Kafka, instead of reading manifests and file tails | Saves under $0.5/day after D25, and adds a second source of truth next to Iceberg |
| Keeping L0 files out of Iceberg until minor compaction | A lookup pod started during a Kafka outage couldn't find them from GCS alone (D23), and ad-hoc readers would lag ≤ 10 min (spec N7) |
| GCS Anywhere Cache in front of lookups | A cache tier (D10), and the base is rewritten every 90 min, so cached data keeps turning over |
| One table per schema ID (revision 2) | Needs a fill job and an extra base (0.86 TB) per version, paired compaction across tables, and still misses late records two or more versions old. Additive schemas make one table enough. |
| Iceberg itself resolving partial updates (per-column last-write-wins, as in Cassandra) | Iceberg has no per-cell timestamps or merge logic: an update deletes the old row with delete files (rejected above) and writes a whole new one. Apache Paimon's partial-update merge with sequence groups does what §11.3 does, but needs Flink or Spark. |
| One `groups` count per row instead of one offset per group | Simpler, but a re-ingested record older than a later older-schema record loses entirely (§11.3 example, third event) |
| Skipping records whose schema isn't additive | Every later record of that schema would be skipped too; pausing and alerting is safer (D22) |
| Router stage that re-keys the topic | Not needed, because producers key by the phone token with murmur2 |
| Two open files per partition during a schema switch | Older-schema records fit in the wider file; only a wider schema closes it (§6.3) |
| A topic for rejected records, even encrypted | Your decision (D20). The skip files account for every record without copying personal data. The price: a bad record's contents can be inspected only while the raw topic keeps it (I6). |
| Accounting for skips with log lines and a counter only (revision 4) | Logs expire, a rewind counts twice, and nothing would show a record that vanished without being skipped |
| Our own zero-allocation Kafka fetch client | franz-go's pools remove the per-record garbage (§6.9); S5 shows whether anything worth replacing is left |
| Bloom filters in mmap'd memory in lookup pods | `GOMEMLIMIT` is enough: the filters are pointer-free, so the collector doesn't scan them. Freeing mmap'd memory by hand as snapshots retire would risk use-after-free bugs. |
| A bootstrap job loading base files from an export | You chose a day-0 dump through Kafka (D28): one path for all data, and no export of plaintext numbers to handle |
| A go-live gate keeping lookups off during the dump | Not needed: answers are correct throughout, and you want lookups to behave as always (2026-12-22) |
| Marking dump records so changes can come in any order | Upstream holds changes back instead (D28) |
| Ordering by Kafka offset, with or without an epoch in the high bits | You: offsets can't be relied on (2026-12-22). A recreated or migrated topic, or a forgotten epoch bump, would let old values win silently |
| Ordering by a version or event-time field in the payload | You chose the Kafka record timestamp (2026-12-22); the sample data had no such field |
| A new file name for each upload retry | Leaves an uncommitted copy after a lost reply, and can't spot another writer using our path; you chose the CRC32C check (§4.4) |
| Resumable uploads for writer files | Up to one more GCS operation per file, ≈ $1.8/day; you chose the CRC32C check (§4.4) |
| Marking a lookup pod not ready when its snapshot is old | If Kafka were unreachable from every lookup pod, all of them would go unready at once. The shared 404 reload (§10.4) keeps them serving. |

## Appendix B. Configuration

| Variable | Used by | Default | Meaning |
|---|---|---|---|
| `E164HUB_BUCKET` | all | required | GCS bucket |
| `E164HUB_PREFIX` | all | `e164hub` | Object prefix |
| `KAFKA_BROKERS` | all | required | Broker list |
| `SCHEMA_REGISTRY_URL` | writer, committer | required | Registry URL |
| `SCHEMA_REGISTRY_USERNAME`, `SCHEMA_REGISTRY_PASSWORD` | writer, committer | unset (I12) | Basic auth, when the registry needs it |
| `E164HUB_SCHEMA_SUBJECT` | writer, committer | `e164hub.phone-profiles-value` (I1) | The registry subject whose versions define the columns and groups |
| `E164HUB_RAW_TOPIC` | writer | `e164hub.phone-profiles` (I5) | Raw topic name |
| `E164HUB_TOKEN_KEY`, `E164HUB_TOKEN_KEY_VERSION` | lookup, loadgen, partcheck; committer (version only) | required | AES-256 key for phone tokens (base64, 32 bytes) and its version (D32). Upstream producers hold the same key. |
| `E164HUB_ENC_KEY_VERSIONS` | writer | `1` | Name-key versions upstream may use, e.g. `1,2`. Writers check each sealed value's first byte against them; they hold no keys. |
| `E164HUB_ENCRYPTED_FIELDS` | writer, committer | `19` | Field numbers upstream seals (`elected_name`). The committer records them in `e164hub.encrypted-fields`; a schema in which one isn't `bytes` is refused. |
| `E164HUB_ENC_KEYS` | lookup | required | `version:base64key,…` for decryption |
| `E164HUB_ARENAS`, `E164HUB_ARENA_BYTES` | writer | 48, 16 MiB | Arena pool |
| `E164HUB_OUTBUFS`, `E164HUB_OUTBUF_BYTES` | writer | 8, 17 MiB | Output buffers |
| `E164HUB_FILE_MAX_AGE` | writer | 60 s | Close a file after this long |
| `E164HUB_BAD_PAUSE_FRACTION`, `E164HUB_BAD_PAUSE_MIN` | writer | 0.01, 100 | Pause a partition when more than this share of a minute's records are bad, and at least this many (§6.8). A share of 1 never pauses. |
| `E164HUB_SKIP_RUNS` | writer | 1,024 | Skip list size per partition (§6.8) |
| `GOGC`, `GOMEMLIMIT` | writer | `off`, `2500MiB` | Garbage collector (§6.9) |
| `GOMEMLIMIT` | committer, compactor, lookup | `800MiB`, `3000MiB`, `3000MiB` | Heap limit; `GOGC` stays at its default (§9.4, §10.5) |
| `E164HUB_MAX_FUTURE_SKEW` | writer | 5 min | A time further ahead of the writer's clock is skipped as a bad record (§6.1) |
| `E164HUB_RAW_MESSAGE_INDEX` | writer | `0` | Message-index path of the message in the subject's schema (§6.1, I1) |
| `E164HUB_RAW_TRANSACTIONS` | writer | `false` | `false`: a transactional record pauses its partition (§6.1, I5) |
| `E164HUB_KAFKA_RACK` | writer | unset: the zone from the GCE metadata server | Rack for fetching from a same-zone replica (§6.5, I19) |
| `E164HUB_FETCH_MAX_BYTES`, `E164HUB_FETCH_CONCURRENCY` | writer | 8 MiB, 4 | `FetchMaxBytes` and `MaxConcurrentFetches` (§6.6) |
| `E164HUB_DECOMPRESS_POOL_BYTES`, `E164HUB_DECOMPRESS_BATCH_MAX` | writer | 160 MiB, 16 MiB | Decompression free list, and `MaxDecompressBatchBytes` (§6.9) |
| `E164HUB_RECORD_POOL` | writer | 550,000 | `kgo.Record`s in the record free list (§6.9) |
| `E164HUB_COMMIT_INTERVAL`, `E164HUB_COMMIT_MAX_DESCRIPTORS` | committer | 15 s, 2,000 | Commit cycle |
| `E164HUB_SNAPSHOT_RETENTION` | committer | 60 min | Snapshot expiry |
| `E164HUB_ORPHAN_GC_AT` | committer | 03:00 UTC | Daily orphan GC |
| `E164HUB_MINOR_L0_COUNT`, `E164HUB_MINOR_MAX_AGE` | compactor | 10, 10 min | Minor triggers |
| `E164HUB_MAJOR_INTERVAL` | compactor | 90 min | Major cycle per shard |
| `E164HUB_MAJOR_RECENT_ROWS`, `E164HUB_MAJOR_MIN_INTERVAL` | compactor | 2,400,000, 30 min | Size trigger for majors (D29) |
| `E164HUB_ACTIVATION_DELAY` | committer | 5 s | Time from a commit to the moment every lookup pod switches to it (D31) |
| `E164HUB_HINT_POLL` | lookup | 30 s | How often a lookup pod reads `version-hint.text`, the safety net for a missed announcement (D15, D31) |
| `E164HUB_BASE_FILE_BYTES` | compactor | 512 MiB | Base file size (D25) |
| `E164HUB_UPLOAD_CHUNK_BYTES` | compactor | 16 MiB | Resumable upload chunk; a multiple of 256 KiB |
| `E164HUB_BLOOM_BITS_RECENT`, `E164HUB_BLOOM_BITS_BASE` | writer, compactor | 14, 10 | Bloom filter bits per row for L0/L1 files and for base files (§5.4) |
| `E164HUB_JOBS_PER_POD` | compactor | 4 | Concurrent jobs |
| `E164HUB_API_VERSIONS` | committer, lookup | required | `/vN` → schema ID, e.g. `1:101,2:117`. The committer adds these schemas at startup (§8.2). |
| `E164HUB_AUTH_ISSUER`, `E164HUB_AUTH_AUDIENCE` | lookup | unset: no authentication (local, dev) | OIDC issuer URL and expected audience; required in production (I10) |
| `E164HUB_RATE_LIMIT` | lookup | `200` | Requests a second per caller per pod, with a burst of twice that; applies only with authentication on |
| `E164HUB_FILTER_BUDGET` | lookup | 1.25 GiB | Bloom filter memory cap |
| `E164HUB_TAIL_READ_BYTES` | lookup | 256 KiB, 1 MiB, 4 MiB | First suffix read for L0, L1 and base files (§10.3) |
| `E164HUB_HEDGE_MAX_FRACTION` | lookup | 0.10 | Hedged read cap |
| `STORAGE_EMULATOR_HOST` | all (dev) | unset | fake-gcs-server address |

---

### Sources

- [Cloud Storage pricing](https://cloud.google.com/storage/pricing) and [pricing examples](https://cloud.google.com/storage/pricing-examples)
- [Cloud Storage resumable uploads](https://cloud.google.com/storage/docs/resumable-uploads) ("a completed resumable upload is considered one Class A operation")
- [DuckDB lakehouse formats (native Iceberg, file- and row-group-level pruning)](https://duckdb.org/docs/lts/lakehouse_formats.html)
- [DuckDB Iceberg extension overview](https://duckdb.org/docs/current/core_extensions/iceberg/overview.html)
- [Parquet Bloom Filters in DuckDB](https://duckdb.org/2025/03/07/parquet-bloom-filters-in-duckdb)
- [DuckDB configuration reference](https://duckdb.org/docs/current/configuration/overview.html) (`enable_external_file_cache`, `validate_external_file_cache`, `parquet_metadata_cache`)
- [DuckDB S3 API and GCS secrets](https://duckdb.org/docs/current/core_extensions/httpfs/s3api.html) (GCS through HMAC interoperability keys)
- [What Is Inside an Iceberg Table? (DuckDB, 2026-10-13)](https://duckdb.org/2026/10/13/inside-iceberg-table) (manifest-list and column-bound pruning)
- [fake-gcs-server](https://github.com/fsouza/fake-gcs-server)
- [Apache Paimon partial-update merge engine](https://paimon.apache.org/docs/master/primary-key-table/merge-engine/partial-update)
- [franz-go `kgo` package](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo) and its [changelog](https://github.com/twmb/franz-go/blob/master/CHANGELOG.md) (`WithPools`, `PoolDecompressBytes`, `PoolRecords`, `Record.Recycle` in v1.19; `MaxDecompressBatchBytes` and `ServerSideBalancer` in v1.22; `KeepControlRecords`; `Rack`)
- [DuckDB community `gcs` extension](https://duckdb.org/community_extensions/extensions/gcs) (GCS with ADC, service accounts or access tokens instead of HMAC keys)
- [Go `runtime/metrics`](https://pkg.go.dev/runtime/metrics) (GC cycles, pauses, assists, allocations)
- [VPC network pricing](https://cloud.google.com/vpc/network-pricing) (traffic between zones of one region)
