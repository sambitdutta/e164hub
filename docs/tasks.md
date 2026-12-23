# e164hub: tasks

**Status:** revision 1, for the signed-off spec and plan · **Date:** 2026-12-23 · **Spec:** [`docs/spec.md`](spec.md), revision 6 · **Plan:** [`docs/plan.md`](plan.md), revision 6

The spec says what must be true, and the plan says how. This file splits the plan into tasks small enough to build, test and review one at a time. **No task starts until the spec, the plan and this list are signed off** (spec: Ask first).

## How to use this list

- **One task, one branch, one pull request** (plan §0.6). Start a task only when every task under **Needs** is merged.
- **Read** the spec, plan §0, and the sections the task lists. Nothing else is needed.
- **Files:** a task changes only the paths it lists. Two tasks in flight never share a path. If you need another path, ask.
- **Shared contracts** (plan §0.7) are already settled in the plan. A task that finds one wrong stops and asks; it doesn't change it.
- **Done** means every acceptance criterion has a passing test or a recorded measurement, `scripts/check.sh` passes, and the PR walks through the criteria, marking any that aren't met or weren't tested.
- **Tests** name the requirement IDs they cover (plan §0.4). Code built on a default from plan §2 is marked `OPEN(Ix)`.
- Every task also inherits the spec's **Never** list: no secrets or binaries in commits, no phone number, name, payload or key in logs, metrics or errors, no weakened tests, no history rewrites.

Each task has the same fields:
- **Covers:** the spec requirements it moves forward.
- **Read:** the plan sections it needs.
- **Needs:** the tasks that must be merged first.
- **Files:** the paths it owns.
- **Build:** what to make, in a sentence or two.
- **Acceptance:** numbered, each one checkable by a test or a measurement.
- **Verify:** the commands that show it.
- **Not here:** nearby work that belongs to another task.

## Order and parallel work

A task's wave is one more than the latest wave among the tasks it needs, so tasks in the same wave can run in parallel. Start with two or three agents, and add more only once waves 1–4 are merged.

| Wave | Tasks | Notes |
|---|---|---|
| 0 | T0.1, T0.3–T0.6, and T0.7's Karapace half, in parallel | Spikes. Their results can change the plan, so the plan is updated before wave 1. T0.2 (needs GCP) and T0.7's production-registry half gate only T6.7 and T1.13's production test. |
| 1 | T1.1 |  |
| 2 | T1.2 |  |
| 3 | T1.3, T1.4, T1.5, T1.6, T1.7, T1.9, T1.11, T1.12, T1.16, T1.23 | Leaf packages and fixtures |
| 4 | T1.8, T1.10, T1.13, T1.14, T1.17, T1.20, T1.21 |  |
| 5 | T1.15, T1.18, T1.22, T2.1, T7.7 |  |
| 6 | T1.19, T2.2, T3.1 |  |
| 7 | T2.3, T2.4, T2.5, T3.2, T4.1 |  |
| 8 | T2.6, T3.3, T4.2, T4.3, T5.2, T6.1 |  |
| 9 | T3.4, T3.5, T3.6, T3.7, T4.4, T4.6, T6.3 | The committer tasks plug into hooks T3.3 leaves, so they don't share files |
| 10 | T3.8, T3.10, T4.5, T4.7, T4.8, T5.1, T6.2, T6.4 |  |
| 11 | T3.9, T4.9, T5.3, T6.5, T6.9 |  |
| 12 | T5.4 |  |
| 13 | T5.5, T7.1 |  |
| 14 | T6.6, T7.2 |  |
| 15 | T6.7, T6.8, T7.3, T7.5 |  |
| 16 | T7.4 |  |
| 17 | T7.6 |  |

---

## Phase 0. Spikes

Spike code goes under `spikes/` and is never imported by production code (plan §0.3). Each spike ends by writing its results into the plan's §19 table and proposing any plan change it implies. Plan changes need your OK.

### T0.1 S1: fake-gcs-server behavior

- **Covers:** N9, N4 · **Read:** §4.4, §6.3 (step 5), §9.2, §17.1, §19 (S1) · **Needs:** none
- **Files:** `spikes/s1-fakegcs/`
- **Build:** a Go test program that exercises each GCS behavior e164hub depends on, against fake-gcs-server through `STORAGE_EMULATOR_HOST`.
- **Acceptance:**
  1. Each of these is recorded as pass or fail on fake-gcs-server: a second create-only-if-absent returns 412; an overwrite with a stale generation returns 412; ranged and suffix reads return the right bytes; a 17 MiB single-request upload; a 512 MiB resumable upload with `ifGenerationMatch=0` in 16 MiB chunks; a streaming GET resumed by a generation-pinned ranged GET; paginated listing; an object's CRC32C matches what was sent.
  2. A simulated lost answer (the upload succeeds, the client retries) shows the 412 that §4.4 settles with CRC32C.
  3. Each failing case is listed in §19 with the dev-bucket fallback it needs in CI.
- **Verify:** `go test -tags=e2e ./spikes/s1-fakegcs/`
- **Not here:** the production `gcs` package (T1.21).

### T0.2 S2: GCS latency and lookup cost on GCP

- **Covers:** N2, N8 · **Read:** §3.5, §10.2, §10.3, §19 (S2) · **Needs:** a GCP project with a bucket and a VM or pod in asia-south1 (blocked until available)
- **Files:** `spikes/s2-gcs-latency/`
- **Build:** a load generator that issues ranged reads like the Go reader does, with hedging, and measures latency and CPU.
- **Acceptance:**
  1. p50, p95 and p99 of 1 MiB ranged reads at 1,100/s over 30 min, with and without hedging at p95 (capped at 10% of reads).
  2. The same for 256 KiB and 512 KiB reads.
  3. Tail-read latency for each tier's suffix size (§10.3).
  4. CPU per lookup for TLS, zstd, decryption and JSON, measured on the sample schema.
  5. Pass mark recorded: p99 < 100 ms with hedging at 1,000 lookups/s within ≈ 6 cores, ≤ 1.15 reads per lookup. If it fails, the §19 fallbacks are tried and the results written up.
- **Verify:** the results table in §19, with the raw numbers in `spikes/s2-gcs-latency/RESULTS.md`
- **Not here:** the lookup service (T6.x).

### T0.3 S3: Iceberg metadata writer and reader acceptance

- **Covers:** N7 · **Read:** §5.1, §5.2, §5.5, §19 (S3) · **Needs:** none
- **Files:** `spikes/s3-iceberg/`
- **Build:** a hand-built table on local disk, written once with `iceberg-go` (if it can) and once with `hamba/avro`, then read by DuckDB and pyiceberg.
- **Acceptance:**
  1. Recorded: whether `iceberg-go` can write manifests, manifest lists and metadata for files it didn't write, with our snapshot-summary property and our create-only-if-absent step.
  2. The table has two schemas, an older file that lacks the newer columns, new field IDs below `last-column-id`, one shared L0 manifest with files of several shards, and per-shard manifests.
  3. DuckDB `iceberg_scan` and pyiceberg `StaticTable` return the same rows, with nulls for the columns the older file lacks.
  4. The choice of library is written into §19 and §0.1.
- **Verify:** `python3 spikes/s3-iceberg/check.py` (compares both readers' rows)
- **Not here:** the production `iceberg` package (T3.1, T3.2).

### T0.4 S4: Parquet encoder prototype

- **Covers:** N5, N7 · **Read:** §3.2, §5.4, §7, §19 (S4) · **Needs:** none
- **Files:** `spikes/s4-encoder/`
- **Build:** a throwaway encoder for the 43-column sample schema, enough to measure.
- **Acceptance:**
  1. 0 allocations per file after warm-up (`testing.AllocsPerRun`).
  2. Throughput ≥ 50 MB/s of raw rows per core.
  3. parquet-go, pyarrow and DuckDB read the files with identical values.
  4. Measured and recorded: bytes per row (against 115 B), the bloom false-positive rate at 10 and 14 bits per row over 1M absent keys, and whether each reader accepts filter sizes that aren't a power of two.
- **Verify:** `go test -bench . -benchmem ./spikes/s4-encoder/` and the readers' comparison script
- **Not here:** the production encoder (T2.1–T2.4).

### T0.5 S5: franz-go allocations and the ingest GC gate

- **Covers:** N5, N1 · **Read:** §6.1, §6.5, §6.6, §6.9, §19 (S5) · **Needs:** none (uses Redpanda from a local `docker run`)
- **Files:** `spikes/s5-franz/`
- **Build:** a consumer on franz-go v1.22.4 with `WithPools` (`PoolDecompressBytes`, `PoolRecords`), `Record.Recycle`, the §6.6 fetch settings and `GOGC=off`, copying each record into a preallocated buffer.
- **Acceptance:**
  1. Bytes allocated per record and per second at 50k and 88k records/s, from `/gc/heap/allocs:bytes`.
  2. At 88k records/s for 1 h with `GOMEMLIMIT=2500MiB`: GC cycles counted and the longest pause recorded. Pass: at most one cycle and no pause over 1 ms (I17).
  3. Heap held by fetches and pools stays within the §6.6 rows.
  4. With `KeepControlRecords`, transaction markers on a test topic are returned and can be told apart from data records.
  5. Revoke → flush → offset commit inside `OnPartitionsRevoked` works.
  6. Whatever still allocates is listed in §19, with its rate.
- **Verify:** `go run ./spikes/s5-franz/ -rate 88000 -duration 1h`, with the results in §19
- **Not here:** the production `kafka` package (T1.17).

### T0.6 S6: token and name sealing cost

- **Covers:** N5, F7 · **Read:** §12.1, §12.2, §19 (S6) · **Needs:** none
- **Files:** `spikes/s6-crypto/`
- **Acceptance:**
  1. An AES-256 phone token into a caller's buffer, and XChaCha20-Poly1305 sealing with a `crypto/rand` nonce, each make 0 allocations per call.
  2. Each runs at ≥ 200k operations/s per core.
- **Verify:** `go test -bench . -benchmem ./spikes/s6-crypto/`

### T0.7 S7: the real schema and registry

- **Covers:** F1, F4, F5 · **Read:** §5.3, §6.1 (unknown schema ID), §11.2, §19 (S7), I1, I12 · **Needs:** the real `.proto` and registry access (I1, I12) for criteria 3–4; Karapace alone for 1–2
- **Files:** `spikes/s7-registry/`
- **Acceptance:**
  1. On Karapace: fetch a schema by ID; `GET /schemas/ids/{id}/versions`; `GET /subjects/{subject}/versions/{v}` and the version list with `?deleted=true`.
  2. protocompile compiles the subject's versions, resolving references such as `google/type/date.proto` from the registry.
  3. With the real `.proto`: the message is flat, every field type is in §5.3, and the message-index path producers use is recorded.
  4. The same calls work on the production registry with its authentication, once it is known (I12).
  5. A decoder table built from the compiled schema decodes a sample record with 0 allocations.
- **Verify:** `go test -tags=e2e ./spikes/s7-registry/`, with the findings in §19

---

## Phase 1. Foundations

### T1.1 Clean the repository

- **Covers:** constraint "replace most of `internal/`; no binaries or real data committed" · **Read:** §18.1, §18.2 · **Needs:** none
- **Files:** the paths in §18.1, `.gitignore`, `go.mod`, `go.sum`
- **Build:** delete what §18.1 lists and tidy the module.
- **Acceptance:**
  1. Every path in §18.1 is gone; `internal/objectstorage` stays.
  2. `.gitignore` covers `importer`, `build/`, `sample-data/` and Go binaries in general, so real data can't be added back by mistake.
  3. `go mod tidy` leaves no dependency that only deleted code used.
  4. `go build ./...` and `go vet ./...` pass.
  5. Git history is untouched (no rewrite, no force-push).
- **Verify:** `go build ./... && go vet ./... && git status`

### T1.2 Toolchain, check script and CI

- **Covers:** spec "Always" · **Read:** §0.1, §0.2, §0.6, I20 · **Needs:** T1.1
- **Files:** `go.mod`, `go.sum`, `scripts/check.sh`, `.github/workflows/ci.yml`, §0.1's version column
- **Acceptance:**
  1. `go.mod` says `go 1.27` and `toolchain go1.27.5`.
  2. Every dependency in §0.1 is pinned, and the version column in §0.1 is filled in.
  3. `scripts/check.sh` runs build, `gofmt -l` (failing on any output), vet, tests and race tests, and exits non-zero on any failure.
  4. GitHub Actions runs `scripts/check.sh` on every pull request, on GitHub-hosted Ubuntu runners with Go 1.27.5 (I20).
- **Verify:** `scripts/check.sh`; a PR with a badly formatted file fails CI
- **Not here:** e2e jobs (added by T1.12).

### T1.3 Test schemas

- **Covers:** F1, N9 · **Read:** §5.3, §11.2, §17.1, I1 · **Needs:** T1.2
- **Files:** `testdata/schemas/phone_profile_v2.proto`, `testdata/README.md`, a test under `internal/testutil/`. `proto/e164hub/phone/v1/phone_profile.proto` (v1) already exists (I1).
- **Build:** a test-only v2: the same package and message as v1, plus two fields. It sits outside `proto/`, so buf never sees two definitions of `PhoneProfile`.
- **Acceptance:**
  1. v1 compiles with protocompile: 40 fields, every one with presence (I8).
  2. v2 is v1 plus two new fields numbered 41 and 42, with the same package and message name.
  3. A test compiles both and checks that v2 differs from v1 only by those two fields.
  4. `testdata/README.md` says v2 is test-only, and that v1 is the contract with upstream: changing it needs review (spec: Ask first).

### T1.4 Conformance cases

- **Covers:** F2, F3, F4, N4 · **Read:** §10.1, §11.2, §11.3, §17.2 · **Needs:** T1.2
- **Files:** `testdata/conformance/merge.yaml`, `testdata/conformance/README.md`, `internal/testutil/conformance/`
- **Build:** language-independent cases: each case is a list of records (offset, schema version, fields) and the stored row and `/vN` answers they must produce. A small Go loader for tests.
- **Acceptance:**
  1. The §11.3 example is case 1, with all four stored states and the `/v1` and `/v2` answers after the third event, exactly as §11.3 shows.
  2. At least ten more cases: duplicates; the same records in every order; a rewind that re-ingests a skipped record; a null that overwrites a value; an old-schema record after a newer one; a group no record has set (null); a schema version that adds no field; a schema with no API version (`recorded_under_schema` is null); records arriving in reverse order of their order keys; two records stamped in the same millisecond (the offset breaks the tie); a raw topic recreated mid-stream, so offsets restart but order keys don't (D27); a day-0 dump record followed by changes to the same number (§11.5).
  3. The loader parses every case, and a test fails on an unknown key.
  4. Every number in the cases is synthetic and obviously fake.
  5. The README says that changing a case needs review (plan §0.7).
- **Verify:** `go test ./internal/testutil/conformance/`

### T1.5 `config`

- **Covers:** N6 (no secrets in errors) · **Read:** Appendix B, §12 · **Needs:** T1.2
- **Files:** `internal/config/`
- **Build:** one typed struct per binary, filled from env vars with Appendix B's defaults.
- **Acceptance:**
  1. Every Appendix B variable a binary uses is parsed, with its default.
  2. A missing required variable fails startup with an error that names it.
  3. Key variables are validated (base64, 32 bytes) and never appear in an error, a log line or a `String()` result (test).
  4. Sizes (`16MiB`), durations (`60s`) and `E164HUB_API_VERSIONS` (`1:101,2:117`) parse, and malformed values are refused.
- **Verify:** `go test ./internal/config/`

### T1.6 `observability`

- **Covers:** N6, F8, N5 · **Read:** §6.9, §12.3, §15 · **Needs:** T1.2
- **Files:** `internal/observability/`
- **Build:** the Prometheus registry and HTTP handler; helpers that resolve label children at startup; a `runtime/metrics` exporter for GC; a `slog` handler that only passes allowed attributes.
- **Acceptance:**
  1. Incrementing a pre-resolved counter or histogram makes 0 allocations.
  2. `writer_gc_cycles_total`, `writer_gc_pause_seconds`, `writer_gc_assist_seconds_total` and `writer_heap_alloc_bytes_total` come from the `runtime/metrics` names in §6.9.
  3. The log handler passes only allowlisted keys (partition, offsets, reason, schema ID, file path, token prefix, counts, durations, error kind). Any other attribute is dropped and counted (test).
  4. The metrics endpoint serves the registry.
- **Verify:** `go test ./internal/observability/`

### T1.7 `e164`: key check, murmur2 and shard

- **Covers:** F1, N5 · **Read:** §6.1 (step 3), §10.2 (step 1), I2 · **Needs:** T1.2
- **Files:** `internal/e164/key.go`, `internal/e164/murmur2.go` and their tests
- **Acceptance:**
  1. `murmur2` and `toPositive` match the test vectors of Kafka's Java `Utils.murmur2`.
  2. `Shard(key) = toPositive(murmur2(key)) % 256`.
  3. The key check accepts exactly 16 bytes, a phone token (D32). Anything else is refused.
  4. Both make 0 allocations.
  5. A fuzz test never panics.
- **Verify:** `go test ./internal/e164/ && go test -fuzz FuzzKey -fuzztime 30s ./internal/e164/`

### T1.8 `e164`: lookup normalization

- **Covers:** F4 · **Read:** §10.1, I2 · **Needs:** T1.7
- **Files:** `internal/e164/normalize.go` and its test
- **Acceptance:**
  1. `+` followed by 1–15 digits, the first not 0, is accepted as E.164 unchanged, after a syntax check only.
  2. A national number with `region` is parsed with `nyaruka/phonenumbers` and formatted as E.164 without `IsValidNumber`, so a number in a range newer than the library still works (test with such a number).
  3. `%2B` in the path is handled.
  4. Bad input returns a typed error that the API maps to 400; the error doesn't contain the input.
  5. For synthetic numbers, normalizing the E.164 form returns it unchanged.
  6. A number with neither `+` nor `region` is bad input: there is no default region (I2).
- **Verify:** `go test ./internal/e164/`

### T1.9 `pii`: phone tokens and keys

- **Covers:** F7, N5, N6 · **Read:** §12.1, D32, §0.5 (example) · **Needs:** T1.2
- **Files:** `internal/pii/token.go`, `internal/pii/keys.go`, `testdata/token_vectors.json` and their tests
- **Acceptance:**
  1. The AES-256 block matches the FIPS-197 AES-256 known answer, and `AppendToken` pads the number with zero bytes to 16.
  2. Decrypting a token gives back its number (test only), and 10,000 synthetic numbers give 10,000 different tokens.
  3. It makes 0 allocations.
  4. `testdata/token_vectors.json` lists at least 20 synthetic numbers (country code 999, every length from the shortest to 15 digits) and their tokens under a published test key, and a test checks them.
  5. A `KeyProvider` interface has an env-var implementation for `E164HUB_TOKEN_KEY` and its version; a bad key fails without echoing it.
- **Verify:** `go test ./internal/pii/`

### T1.10 `pii`: sealing `elected_name`

- **Covers:** F7, N5 · **Read:** §12.2 · **Needs:** T1.9
- **Files:** `internal/pii/seal.go`, `testdata/seal_vectors.json` and their tests. Upstream seals (D33); in e164hub, lookups open, and loadgen and `e164hub-partcheck` seal and open with the test key.
- **Acceptance:**
  1. The sealed form is `key version (1 B) ‖ nonce (24 B) ‖ ciphertext ‖ tag (16 B)`, with `phone_token` as associated data.
  2. Opening uses the version → key map; an unknown version, a changed byte, or another row's token fails.
  3. Seal and open into caller buffers make 0 allocations.
  4. Nonces come from `crypto/rand`; a test hook allows a fixed nonce for a known-answer test.
  5. `testdata/seal_vectors.json` lists at least 10 synthetic names (empty, ASCII, non-Latin scripts, 291 bytes long) with key, nonce, token and sealed bytes, for upstream producers to check their code, and a test checks them.
- **Verify:** `go test ./internal/pii/`

### T1.11 `wire`: Confluent framing

- **Covers:** F1, F6 · **Read:** §6.1 (steps 1–2), D5, I1 · **Needs:** T1.2
- **Files:** `internal/wire/frame.go` and its test
- **Acceptance:**
  1. Parses the magic byte, the big-endian schema ID and the message-index array, including the single `0` shorthand, and returns the payload slice.
  2. Errors name a skip reason: bad magic byte, short frame, bad varint.
  3. A message index other than the configured one is a separate error kind, which the writer treats as a pause (§6.1).
  4. `AppendFrame` builds a frame, for loadgen and tests.
  5. 0 allocations; a fuzz test never panics.
- **Verify:** `go test ./internal/wire/`

### T1.12 Local stack

- **Covers:** N9 · **Read:** §4.3, §17.1, §0.2 · **Needs:** T1.2
- **Files:** `deploy/docker-compose.yml`, `deploy/init/`, the e2e job in `.github/workflows/ci.yml`
- **Acceptance:**
  1. `docker compose -f deploy/docker-compose.yml up -d --wait` starts fake-gcs-server, Redpanda and Karapace 6.2.x, all healthy, on a machine with no GCP access.
  2. The init step creates the four topics with the §4.3 settings, including `LogAppendTime` on `e164hub.files`, and the bucket, and sets Karapace's global compatibility to `FULL_TRANSITIVE` (I7).
  3. Every image is pinned to a version.
  4. CI runs `go test -tags=e2e ./...` against the stack.
- **Verify:** `docker compose -f deploy/docker-compose.yml up -d --wait && go test -tags=e2e ./...`

### T1.13 `registry` client

- **Covers:** F1, F5 · **Read:** §6.1 (unknown schema ID), §11.2, I12, §19 (S7 results) · **Needs:** T1.5, T1.12, T0.7
- **Files:** `internal/registry/`
- **Acceptance:**
  1. Fetches a schema by ID, with its references.
  2. Finds an ID's subject and version with `GET /schemas/ids/{id}/versions`, falling back to listing the subject's versions when that call is missing.
  3. Lists a subject's versions with `?deleted=true`.
  4. Sends basic auth when the env vars are set; has timeouts and bounded retries.
  5. Compiles a version with protocompile, resolving references and well-known types.
  6. An e2e test registers `phone_profile.proto` and `testdata/schemas/phone_profile_v2.proto` in Karapace as versions 1 and 2 of one subject, and reads them back.
- **Verify:** `go test ./internal/registry/ && go test -tags=e2e ./internal/registry/`

### T1.14 `tableschema`: protobuf to Iceberg

- **Covers:** F4, F5, N7 · **Read:** §5.1, §5.2, §5.3 · **Needs:** T1.3
- **Files:** `internal/tableschema/schema.go`, `internal/tableschema/types.go` and their tests
- **Acceptance:**
  1. Every protobuf type in §5.3 maps to the Iceberg and Parquet types shown.
  2. The system columns have the §5.2 IDs and types; `_ord_k` columns get `1,000,001,000 + k`.
  3. Unsupported types (uint64, fixed64, other messages, repeated, map) fail with an error naming the field number.
  4. Fields in `E164HUB_ENCRYPTED_FIELDS` become `binary`; a schema in which one isn't `bytes` is refused.
  5. A golden test pins the schema built from `proto/e164hub/phone/v1/phone_profile.proto`.
- **Verify:** `go test ./internal/tableschema/`

### T1.15 `tableschema`: additivity and column groups

- **Covers:** F3, F5 · **Read:** §11.1, §11.2 · **Needs:** T1.14
- **Files:** `internal/tableschema/groups.go` and its test
- **Acceptance:**
  1. A removed, renamed, renumbered or retyped field between consecutive versions is refused, with the kind of violation.
  2. A version that adds no field adds no group.
  3. Soft-deleted versions count toward group numbers.
  4. Learning versions out of order (v3 before v2) gives the same groups.
  5. `e164hub.schema-groups` and `e164hub.field-groups` strings round-trip (e.g. `101:1,117:2`).
  6. A registry history that disagrees with stored `field-groups` is reported as an error.
- **Verify:** `go test ./internal/tableschema/`

### T1.16 Messages on our topics

- **Covers:** N4, F6 · **Read:** §4.3, §6.7, §8.3 · **Needs:** T1.2
- **Files:** `proto/e164hub/v1/`, `buf.yaml`, `buf.gen.yaml`, the generated Go package under `internal/kafka/pb/`. `buf.yaml` depends on `buf.build/googleapis/googleapis` for `google/type/date.proto`.
- **Build:** `descriptor.proto` as in §6.7 (revision 6 fields included), plus `commit.proto` and `compaction.proto` as in §8.3. Adding `buf` and `protoc-gen-go` needs the §0.1 OK.
- **Acceptance:**
  1. The messages match §6.7 and §8.3 field for field and number for number.
  2. The generated code is committed and regenerates without a diff.
  3. Round-trip tests for each message.
  4. `buf lint` passes with the STANDARD rules for every file under `proto/`, `phone_profile.proto` included. Go code is generated only for `proto/e164hub/v1/`: the raw message is compiled at run time from the registry (§6.1).
- **Verify:** `buf lint && buf generate && git diff --exit-code && go test ./internal/kafka/pb/`

### T1.17 `kafka`: clients and memory pools

- **Covers:** F1, N5 · **Read:** §4.3, §6.1, §6.5, §6.6, §6.9, Appendix B, §19 (S5 results) · **Needs:** T1.5, T1.6, T1.16, T0.5
- **Files:** `internal/kafka/` (except `pb/`)
- **Build:** constructors for every client e164hub uses, and the free-list pools.
- **Acceptance:**
  1. The writer consumer is configured as §6.5 and §6.6 say: group, cooperative-sticky, session and heartbeat times, `FetchMaxBytes`, `MaxConcurrentFetches`, `MaxDecompressBatchBytes`, `KeepControlRecords`, `Rack` (from config or the GCE metadata server), and `WithPools`.
  2. The pools are fixed free lists preallocated at startup; `Get` and `Put` make 0 allocations; an empty list falls back to allocating and counts `writer_pool_fallback_total`.
  3. The descriptor producer is idempotent with `acks=all`.
  4. Topic names and per-topic settings come from one place.
- **Verify:** `go test ./internal/kafka/ && go test -tags=e2e ./internal/kafka/`

### T1.18 `arena`

- **Covers:** N5 · **Read:** §6.2, §6.6 · **Needs:** T1.14
- **Files:** `internal/arena/`
- **Acceptance:**
  1. Arenas are mmap'd once at startup and hold no Go pointers.
  2. The layout comes from a table schema: fixed-width regions, string bytes plus offsets, a null bitmap per nullable column.
  3. Appending each column type makes 0 allocations, and a full region is reported, not overrun.
  4. Re-laying out for a wider schema doesn't allocate.
  5. The pool's `Get` reports empty instead of blocking, so the writer can pause fetching (§6.4).
- **Verify:** `go test ./internal/arena/`

### T1.19 `wire`: payload decoder

- **Covers:** F1, F2, F6, N5 · **Read:** §5.3, §6.1 (step 5), §11.2 · **Needs:** T1.11, T1.15, T1.18
- **Files:** `internal/wire/decode.go` and its test
- **Acceptance:**
  1. A decoder table built from a schema version maps field number → column and group.
  2. Every §5.3 type decodes into the arena; presence fields that are absent become null; plain proto3 scalars take their default (`OPEN(I8)`).
  3. Unknown field numbers are skipped; a scalar that appears twice keeps the last value.
  4. A malformed payload returns the "payload doesn't decode" skip reason.
  5. 0 allocations per record; a fuzz test never panics.
- **Verify:** `go test ./internal/wire/`

### T1.20 `groupmerge`

- **Covers:** F2, F3, N4 · **Read:** §11.3 · **Needs:** T1.4
- **Files:** `internal/groupmerge/`
- **Acceptance:**
  1. The rule works over a small row-source interface that the writer, compactor and lookup can each implement.
  2. Property tests: any split of a number's records, merged in any order and with duplicates, gives the same row.
  3. Every case in `testdata/conformance/merge.yaml` passes.
  4. Merging makes 0 allocations.
- **Verify:** `go test ./internal/groupmerge/`

### T1.21 `gcs`

- **Covers:** N4, N8, F8 · **Read:** §4.4, §6.3 (step 5), §9.2, §10.2, §15 (`gcs_ops_total`), §19 (S1 results) · **Needs:** T1.6, T1.12, T0.1
- **Files:** `internal/gcs/` (moved from `internal/objectstorage/`)
- **Acceptance:**
  1. Create-only-if-absent; a 412 on a retry is treated as success only if the object's CRC32C matches what was sent, and as an error otherwise.
  2. Overwrite with a generation match.
  3. Ranged and suffix reads; a generation-pinned streaming read that resumes from the next unread byte.
  4. Resumable upload with a chosen chunk size; paginated listing.
  5. Every request is counted in `gcs_ops_total{class,op,component}`.
  6. e2e tests against fake-gcs-server for each of the above.
- **Verify:** `go test -tags=e2e ./internal/gcs/`

### T1.22 `loadgen`

- **Covers:** N9 · **Read:** §17.1, §6.1, D27 · **Needs:** T1.3, T1.7, T1.11, T1.13, T1.17
- **Files:** `cmd/e164hub-loadgen/`
- **Acceptance:**
  1. Generates synthetic `PhoneProfile` rows: numbers with country code 999, made-up names, and other fields drawn to match `testdata/sample-profile.json` (plan §0.4), except that `spammer` is always true or false where the sample left it empty (I1). It registers the test schemas in Karapace.
  2. Produces Confluent-framed protobuf keyed by phone tokens and with names sealed under the test keys (D32, D33), and partitioned with murmur2 over 256 partitions.
  3. Flags set the rate, the mix of schema versions, duplicates, late and out-of-order delivery, and bad records of each skip reason in §6.1, bad timestamps included.
  4. Records are stamped when sent, from a configurable number of producers whose clocks can be skewed on purpose (D27, I15).
  5. A dump mode sends one record for every test number, then changes (§11.5).
  6. Its output, logs and errors never contain a number, name or payload (test captures them).
- **Verify:** `go test ./cmd/e164hub-loadgen/` and a 1-minute run against the local stack

### T1.23 `orderkey`

- **Covers:** F2, F6, N4 · **Read:** D27, §6.1 (step 7 and skip reasons), §11.3, I15 · **Needs:** T1.2
- **Files:** `internal/orderkey/`
- **Build:** the order key of a record, from its Kafka timestamp and offset.
- **Acceptance:**
  1. Key = `ms × 2²⁰ + (Kafka offset mod 2²⁰)`. A later millisecond always gives a higher key, whatever the offsets; within one millisecond, the higher offset wins (property test).
  2. A missing, zero or negative timestamp fails with `no_order_value`; one more than `E164HUB_MAX_FUTURE_SKEW` ahead of the clock passed in fails with `order_in_future`; one past the int64 range fails too.
  3. 0 allocations; a fuzz test never panics.
- **Verify:** `go test ./internal/orderkey/ && go test -fuzz FuzzKey -fuzztime 30s ./internal/orderkey/`

---

## Phase 2. Parquet

### T2.1 `parquetenc`: Thrift footer

- **Covers:** N5, N7 · **Read:** §5.4, §7 · **Needs:** T1.14, T0.4
- **Files:** `internal/parquetenc/thrift.go`, `internal/parquetenc/footer.go` and their tests
- **Acceptance:**
  1. Writes `FileMetaData` in the Thrift compact protocol into a preallocated buffer: schema elements with field IDs and logical types, row groups, column chunks, min/max on `phone_token`, bloom filter offsets.
  2. 0 allocations.
  3. parquet-go parses the footer and reports exactly the expected metadata.
- **Verify:** `go test ./internal/parquetenc/`

### T2.2 `parquetenc`: pages, column chunks and row groups

- **Covers:** F2, N5 · **Read:** §5.4, §7 · **Needs:** T2.1, T1.18
- **Files:** `internal/parquetenc/pages.go`, `internal/parquetenc/file.go` and their tests
- **Acceptance:**
  1. PLAIN values, RLE/bit-packed definition levels, data page v1, 64 KiB pages, zstd through one reused encoder per goroutine.
  2. Row groups of ≈ 1 MB cut at row boundaries, sized from the previous file's bytes per row.
  3. Rows are taken through one row-index array per column group (§7).
  4. A whole file is encoded into one caller buffer with 0 allocations.
  5. ≥ 50 MB/s of raw rows per core.
- **Verify:** `go test -bench . -benchmem ./internal/parquetenc/`

### T2.3 `parquetenc`: bloom filters

- **Covers:** N2 · **Read:** §5.4, §7 · **Needs:** T2.2
- **Files:** `internal/parquetenc/bloom.go` and its test
- **Acceptance:**
  1. A split-block bloom filter per row group on `phone_token`, with xxhash64 as the Parquet spec requires.
  2. Bits per row come from config (14 for L0 and L1, 10 for base).
  3. Filters sit after the last row group and before the footer.
  4. Measured false-positive rate within 20% of S4's figures.
  5. DuckDB's bloom-filter pushdown skips row groups that don't hold the key (test).
- **Verify:** `go test ./internal/parquetenc/`

### T2.4 `parquetenc`: streaming output

- **Covers:** N5 · **Read:** §7 (Output), §9.2 · **Needs:** T2.2
- **Files:** `internal/parquetenc/stream.go` and its test
- **Acceptance:**
  1. Each finished row group goes to a sink immediately; only filters and footer wait until the end of the file.
  2. Memory held for a 512 MB file stays under ≈ 8 MB of filters and footer plus one row group.
  3. 0 allocations per row.
- **Verify:** `go test ./internal/parquetenc/`

### T2.5 `parquetread`

- **Covers:** F4, N2, N5 · **Read:** §7 (reader), §10.2 (step 6), §9.3 · **Needs:** T2.2
- **Files:** `internal/parquetread/`
- **Acceptance:**
  1. Parses our footers and walks a row group's page headers.
  2. Decompresses pages and decodes PLAIN values and definition levels.
  3. Projects by field ID: a column the file lacks reads as null.
  4. Finds a row by binary search on `phone_token` within a row group.
  5. Per-column cursors advance one value at a time, decoding a page only when the last one is used up.
  6. 0 allocations per row or page after warm-up; a file we didn't write fails with a clear error.
- **Verify:** `go test ./internal/parquetread/`

### T2.6 Reader compatibility

- **Covers:** N7 · **Read:** §7, §17.2 · **Needs:** T2.3, T2.5
- **Files:** `internal/parquetenc/compat_test.go`, `testdata/scripts/read_parquet.py`, `testdata/requirements.txt`
- **Acceptance:**
  1. Random schemas and rows, covering every type and nulls, are encoded by us.
  2. parquet-go, pyarrow, DuckDB and `parquetread` all read identical values.
  3. The Python versions are pinned, and CI runs the test.
- **Verify:** `go test -tags=e2e -run Compat ./internal/parquetenc/`

---

## Phase 3. Iceberg and the committer

### T3.1 `iceberg`: metadata and the version hint

- **Covers:** N7, N4 · **Read:** §4.4, §5.1, §5.5, §8.2 (step 2), §19 (S3 results) · **Needs:** T1.14, T1.15, T0.3
- **Files:** `internal/iceberg/metadata.go`, `internal/iceberg/hint.go` and their tests
- **Acceptance:**
  1. Reads and writes v2 `metadata.json`: schemas, `current-schema-id`, `last-column-id`, the §5.1 properties, snapshots with the `e164hub.files-offset` summary, and the snapshot and metadata logs.
  2. New field IDs below `last-column-id` are allowed.
  3. Finds the latest version from `version-hint.text` and steps forward while `v(N+1)` exists.
  4. pyiceberg `StaticTable` loads what it writes.
- **Verify:** `go test ./internal/iceberg/`

### T3.2 `iceberg`: manifests and manifest lists

- **Covers:** N7 · **Read:** §5.5 · **Needs:** T3.1
- **Files:** `internal/iceberg/manifest.go`, `internal/iceberg/manifestlist.go` and their tests
- **Acceptance:**
  1. Avro manifests carry the §5.5 headers and data-file fields.
  2. `ADDED`, `EXISTING` and `DELETED` entries keep their snapshot and sequence numbers as §5.5 says.
  3. The shared L0 manifest's partition summary spans 0–255; each shard manifest's is its shard.
  4. DuckDB and pyiceberg read a table built from these, with files of many shards in the L0 manifest.
- **Verify:** `go test ./internal/iceberg/ && go test -tags=e2e -run Readers ./internal/iceberg/`

### T3.3 Committer: the cycle and the append path

- **Covers:** F1, N4 · **Read:** §6.7, §8.1, §13.1 · **Needs:** T3.2, T1.16, T1.17, T1.21
- **Files:** `internal/committer/cycle.go`, `internal/committer/append.go`, `internal/committer/hooks.go`, `cmd/e164hub-committer/`
- **Build:** the 15 s cycle with named hooks for the steps later tasks fill in (replace, schemas, skip files, announcements, expiry), so they add files instead of editing this one.
- **Acceptance:**
  1. Reads descriptors and validates appends: schema known, shard 0–255, path inside the table, `LogAppendTime − object_created ≤ 12 h`.
  2. Writes the L0 manifest, the manifest list and `v(N+1).metadata.json` create-only-if-absent, then updates the hint with a generation match.
  3. On a lost race it reloads, drops descriptors already included by `e164hub.files-offset`, and retries.
  4. Two committers running at once never lose or duplicate a file (property test over interleavings).
  5. A crash after creating the metadata and before the hint is recovered by stepping forward.
- **Verify:** `go test ./internal/committer/ && go test -tags=e2e ./internal/committer/`

### T3.4 Committer: the replace path

- **Covers:** N4 · **Read:** §8.1 (steps 2, 4), §13.1 · **Needs:** T3.3
- **Files:** `internal/committer/replace.go` and its test
- **Acceptance:**
  1. A replace is accepted only if every input is still live; otherwise it is rejected and counted in `committer_replace_rejected_total`.
  2. Accepted replaces go into a `replace` snapshot after the cycle's `append`, in the same metadata version.
  3. Only the manifests of shards it touches are rewritten.
- **Verify:** `go test ./internal/committer/`

### T3.5 Committer: schema changes

- **Covers:** F4, F5 · **Read:** §8.1 (step 3), §8.2 (step 3), §11 · **Needs:** T3.3, T1.13, T1.15
- **Files:** `internal/committer/schema.go` and its test
- **Acceptance:**
  1. At startup it adds every schema in `E164HUB_API_VERSIONS` the table lacks; schemas already there need no registry call.
  2. A descriptor with a new schema ID adds its groups in the same metadata version, ahead of the snapshots that need them.
  3. A non-additive schema is refused, `schema_rejected_total` goes up, and the descriptors behind it wait.
  4. A registry outage delays only cycles that need a new schema.
- **Verify:** `go test ./internal/committer/`

### T3.6 Committer: announcements, shard events, restart and failover

- **Covers:** N8, N4 · **Read:** §8.1 (steps 7–8, 10), §8.2, §8.3 · **Needs:** T3.3
- **Files:** `internal/committer/announce.go`, `internal/committer/startup.go` and their tests
- **Acceptance:**
  1. Each new version is announced on `e164hub.commits` after the hint is updated, with `activate_at_ms` = commit time + `E164HUB_ACTIVATION_DELAY` (D31).
  2. One shard event per touched shard goes to `e164hub.compaction`, in partition = shard, with every §8.3 field, `recent_rows` included.
  3. Startup follows §8.2 and re-announces the current version.
  4. With two replicas, killing the active one hands over with no lost or duplicated commit.
- **Verify:** `go test -tags=e2e ./internal/committer/`

### T3.7 Committer: coverage, skip files, gap check and `close`

- **Covers:** F6, N4, F8 · **Read:** §6.7, §6.8, §8.1 (step 2, coverage), §8.4 · **Needs:** T3.3
- **Files:** `internal/committer/coverage.go`, `internal/committer/skipfile.go`, `cmd/e164hub-committer/close.go` and their tests
- **Acceptance:**
  1. Writes `skip`, `reread`, `closed` and `mismatch` lines as §8.4 says, before the metadata version.
  2. Keeps `e164hub.covered-offsets` per raw topic ID and partition.
  3. A gap alerts through `committer_oldest_offset_gap_seconds` after 5 min, not before; out-of-order batches inside 5 min don't alert.
  4. Coverage from a topic ID the table hasn't seen starts its own accounting and counts `committer_raw_topic_changes_total`; the old topic's unread tail stays a gap until it's read or closed.
  5. Control records count as covered.
  6. A crash between the skip file and the metadata loses no skip.
  7. `e164hub-committer close` sends a `Close`, and the status query (DuckDB `read_json`) shows each skipped offset as recovered, closed or open.
- **Verify:** `go test ./internal/committer/ && go test -tags=e2e ./internal/committer/`

### T3.8 Committer: snapshot expiry and metadata cleanup

- **Covers:** N4, N8 · **Read:** §8.1 (step 9), §13.2 · **Needs:** T3.4
- **Files:** `internal/committer/expire.go` and its test
- **Acceptance:**
  1. Snapshots older than the retention are left out of the next metadata version.
  2. Files only they referenced are deleted after that version is created, never before.
  3. The last 100 `metadata.json` files are kept.
  4. Under fault injection, no file a retained snapshot references is ever deleted.
- **Verify:** `go test ./internal/committer/`

### T3.9 Committer: orphan GC

- **Covers:** N4 · **Read:** §13.2 · **Needs:** T3.8
- **Files:** `internal/committer/orphans.go` and its test
- **Acceptance:**
  1. It lists the table first, then reads the metadata.
  2. It deletes only candidates created before the cutoff: 24 h, or the oldest pending descriptor's `LogAppendTime` minus 24 h.
  3. It never touches `skipped/`.
  4. Tests with pending descriptors, late uploads and running compactions delete nothing that could still be committed.
- **Verify:** `go test -tags=e2e ./internal/committer/`

### T3.10 Iceberg compatibility

- **Covers:** N7 · **Read:** §17.2 (Spec row) · **Needs:** T3.5, T2.6
- **Files:** `internal/committer/compat_test.go`, `testdata/scripts/read_table.py`
- **Acceptance:**
  1. A table the committer wrote locally, before and after a schema change, is read by DuckDB `iceberg_scan` (`allow_moved_paths`) and pyiceberg `StaticTable`.
  2. Both return the same rows as our own reader, with nulls for the columns older files lack.
- **Verify:** `go test -tags=e2e -run Compat ./internal/committer/`

---

## Phase 4. Writer

### T4.1 Writer: consume loop and per-record path

- **Covers:** F1, F2, F6, N5, N6 · **Read:** §6.1, §6.2, §6.9, D27 · **Needs:** T1.7, T1.9, T1.10, T1.11, T1.17, T1.18, T1.19, T1.23
- **Files:** `internal/writer/consume.go`, `internal/writer/record.go`, `internal/writer/skips.go`, `cmd/e164hub-writer/`
- **Acceptance:**
  1. Per record: frame, key check, token copy, decode, sealed-field check, append; the whole function makes 0 allocations (`testing.AllocsPerRun` with a pooled record).
  2. Each record is recycled once copied.
  3. Each §6.1 skip reason goes into the batch's preallocated skip list and `writer_skipped_total{reason}`, with one log line per run of skips (partition, offsets, reason only).
  4. A wrong message index or a transactional record (with transactions off) pauses the partition and sets `writer_paused_partitions{reason}`.
  5. Control records are counted, not written.
  6. Each record's order key comes from `orderkey`. A `LogAppendTime` batch pauses the partition (`reason="log_append_time"`), and `writer_record_ahead_seconds` is exported.
- **Verify:** `go test ./internal/writer/`

### T4.2 Writer: schema setup and wider files

- **Covers:** F3, F5 · **Read:** §6.1 (unknown schema ID), §6.3 (schema changes), §11 · **Needs:** T4.1, T1.13, T1.15
- **Files:** `internal/writer/schema.go` and its test
- **Acceptance:**
  1. An unknown schema ID is set up once per pod (registry, additivity, groups, decoder table, index arrays) and cached.
  2. A registry outage pauses only partitions that need the new ID, until it answers.
  3. A non-additive schema, or one from another subject, pauses the partition and counts `schema_rejected_total`; nothing is skipped.
  4. A wider schema closes the open file and starts a wider one; older-schema records go into the open file with nulls and count in `writer_old_schema_records_total`.
  5. The I16 procedure (re-publish, then move past and close as `ACCEPTED_LOSS`) runs end to end in a test (I16, spec F5).
- **Verify:** `go test ./internal/writer/ && go test -tags=e2e -run Schema ./internal/writer/`

### T4.3 Writer: closing a file

- **Covers:** F1, F2, N4, N5 · **Read:** §6.3, §6.4, §7, §4.4 · **Needs:** T4.1, T2.3, T1.20, T1.21, T1.16
- **Files:** `internal/writer/close.go`, `internal/writer/outbuf.go` and their tests
- **Acceptance:**
  1. A file closes on each trigger in §6.3; the first file of a partition gets a random 30–90 s deadline.
  2. Sort, merge by group and encode make 0 allocations.
  3. The arena goes back to the pool before the upload.
  4. Uploads retry with backoff and settle a 412 by CRC32C.
  5. The descriptor (with `object_created_ms` and `src_ts_min_ms`) is acknowledged before the offset commit, and a partition's offsets are committed in order.
- **Verify:** `go test ./internal/writer/`

### T4.4 Writer: coverage and accounting

- **Covers:** N4, F6 · **Read:** §6.7 (Coverage), §6.8 · **Needs:** T4.3
- **Files:** `internal/writer/coverage.go` and its test
- **Acceptance:**
  1. Every descriptor carries `first_offset`, `next_offset`, `records_read`, `records_accepted`, `control_records`, the skip runs and the raw topic ID.
  2. An offset jump closes the batch first.
  3. A batch with only bad records sends its coverage without a file.
  4. In every batch, `records_read + control_records = next_offset − first_offset`, and `records_read = records_accepted + skipped`.
- **Verify:** `go test ./internal/writer/`

### T4.5 Writer: pausing on a flood of bad records

- **Covers:** F6, F8 · **Read:** §6.8 (pausing) · **Needs:** T4.4
- **Files:** `internal/writer/flood.go` and its test
- **Acceptance:**
  1. At ≥ 100 bad records in a minute that are > 1% of those read, the batch closes and the partition pauses, with `writer_paused_partitions{reason="bad_records"}`.
  2. `E164HUB_BAD_PAUSE_FRACTION=1` never pauses but still records every skip.
  3. A restart or rebalance resumes the partition, and it pauses again if the flood continues.
- **Verify:** `go test ./internal/writer/`

### T4.6 Writer: rebalancing, shutdown and backpressure

- **Covers:** N4, N8 · **Read:** §6.4, §6.5 · **Needs:** T4.3
- **Files:** `internal/writer/rebalance.go`, `internal/writer/backpressure.go` and their tests
- **Acceptance:**
  1. On revoke, the partition's open files are flushed and their offsets committed inside the callback.
  2. On loss, arenas are dropped without uploading.
  3. SIGTERM flushes every partition and leaves the group within 60 s at per-pod peak (measured).
  4. An empty arena pool or busy output buffers pause fetching; nothing in the pod grows without bound under a GCS slowdown (test with toxiproxy).
- **Verify:** `go test -tags=e2e -run Rebalance ./internal/writer/`

### T4.7 Writer: memory and the GC gate

- **Covers:** N5 · **Read:** §6.6, §6.9, §17.2 (GC row) · **Needs:** T4.4, T4.6
- **Files:** `internal/writer/soak_test.go`, `deploy/soak/`
- **Acceptance:**
  1. At 2× per-pod peak (88k records/s) for 1 h on the local stack, with `GOGC=off` and `GOMEMLIMIT=2500MiB`: at most one GC cycle, no pause over 1 ms, records/s during the cycle within 5% of the rate around it, the allocation rate under ≈ 0.5 MB/s, and `writer_pool_fallback_total` zero.
  2. RSS stays within §6.6's ≈ 1.6 GiB, and under 2 GiB.
  3. A 5-minute version runs on every PR and fails if the allocation rate regresses; the 1-hour run is a nightly workflow on a larger runner or a GCP VM (I20).
- **Verify:** `go test -tags=e2e -run Soak -timeout 2h ./internal/writer/`

### T4.8 Ingest end to end, accounting and chaos (local)

- **Covers:** F1, F2, F3, N4, N9 · **Read:** §17.2 (End to end, Accounting, Chaos) · **Needs:** T4.4, T4.6, T3.7, T1.22
- **Files:** `test/e2e/ingest_test.go`
- **Acceptance:**
  1. loadgen → writer → committer: for every number, the committed table (read with DuckDB) matches the conformance oracle.
  2. Every produced offset is covered, and read = accepted + skipped (+ control records).
  3. Killing a writer mid-file, SIGSTOPping one for 30 s, and injecting GCS errors lose nothing and leave no unexplained gap.
  4. Moving an offset forward, deleting raw records before they are read, and sending a late descriptor each raise the gap alert, and `close` clears it.
  5. Delivering records late and out of order, and recreating the raw topic mid-run and replaying it from the start, leave every answer matching the oracle; the topic change raises `committer_raw_topic_changes_total`.
  6. With two producers whose clocks are 50 ms apart, the only wrong answers are changes sent less than 50 ms after a change to the same number from the clock that runs ahead, as D27 predicts; the oracle replays the same skew to confirm.
- **Verify:** `go test -tags=e2e ./test/e2e/ -run Ingest`

### T4.9 Bad records end to end

- **Covers:** F6 · **Read:** §6.1, §6.8, §8.4, §17.2 (Bad records) · **Needs:** T4.5, T4.8
- **Files:** `test/e2e/badrecords_test.go`
- **Acceptance:**
  1. One record of each skip reason: each shows in a skip file, the counter, the alert and the log line, and later records are served.
  2. A decoder made to reject good records, then fixed, then rewound: those records are served and their skips show as recovered.
  3. A partition with only bad records still moves on.
  4. A flood pauses its partition, and it resumes both ways §6.8 describes.
- **Verify:** `go test -tags=e2e ./test/e2e/ -run BadRecords`

---

## Phase 5. Compactor

### T5.1 Compactor: shard ownership and scheduling

- **Covers:** N2, N8 · **Read:** §9.1, §9.2 (triggers), D29 · **Needs:** T3.6, T1.17
- **Files:** `internal/compactor/schedule.go`, `cmd/e164hub-compactor/`
- **Acceptance:**
  1. Pods share `e164hub.compaction` as group `e164hub-compactor`; owning partition s means owning shard s.
  2. At most one job per shard runs at a time.
  3. A minor starts at `l0_count ≥ 10` or when the oldest L0 file is 10 min old; a major runs in shard s's slot every 90 min.
  4. A major also starts once `recent_rows` passes `E164HUB_MAJOR_RECENT_ROWS` and 30 min have passed since the shard's last one, and a slot within 30 min of the last major is skipped (D29).
  5. A pod taking over a shard reads its latest state and runs an overdue job at once.
  6. `compactor_overdue_shards` counts the owned shards whose job is due but not running (D30).
- **Verify:** `go test ./internal/compactor/`

### T5.2 Compactor: k-way merge

- **Covers:** F2, F3, N5 · **Read:** §9.3, §11.3 · **Needs:** T2.4, T2.5, T1.20
- **Files:** `internal/compactor/merge.go` and its test
- **Acceptance:**
  1. A min-heap by (`phone_token` ascending, `src_order` descending) over inputs read with `parquetread`.
  2. Rows are merged by group with `groupmerge`, and the output is in strictly increasing token order.
  3. Inputs written under older schemas are projected to the current schema.
  4. 0 allocations per row.
  5. Every conformance case, split across random inputs, gives the expected rows.
- **Verify:** `go test ./internal/compactor/`

### T5.3 Compactor: minor jobs

- **Covers:** N2 · **Read:** §9.2 · **Needs:** T5.1, T5.2, T3.4
- **Files:** `internal/compactor/minor.go` and its test
- **Acceptance:**
  1. Reads each of the shard's L0 files with one GET and writes one L1 file with 14-bit filters.
  2. Sends a `Replace` descriptor; a rejected replace leaves its output for orphan GC.
- **Verify:** `go test -tags=e2e -run Minor ./internal/compactor/`

### T5.4 Compactor: major jobs and streaming I/O

- **Covers:** N2, N5 · **Read:** §9.2, §9.4 · **Needs:** T5.3, T1.21
- **Files:** `internal/compactor/major.go` and its test
- **Acceptance:**
  1. Reads each base file with one streaming GET, resuming from a generation-pinned range if the stream fails.
  2. Writes 512 MB base files, each with one resumable upload in 16 MiB chunks.
  3. Each output uses the table's current schema, so old base files gain new columns.
  4. Memory per job stays within ≈ 145 MiB (measured); four jobs run per pod.
  5. The counting transport shows one GET per base file and one upload per output.
- **Verify:** `go test -tags=e2e -run Major ./internal/compactor/`

### T5.5 Compaction end to end and chaos

- **Covers:** F2, F3, F4, N4 · **Read:** §17.2 (Schema change, Chaos) · **Needs:** T5.4, T4.8
- **Files:** `test/e2e/compaction_test.go`
- **Acceptance:**
  1. The oracle holds after minors and majors.
  2. Schema change: v1 → v2 mid-stream with v1 stragglers and a rewind that re-ingests skipped v2 records; the oracle holds across writer, minor, major and lookup, and majors rewrite old files with the new columns.
  3. Killing a compactor mid-job commits no partial output, and a stale job's replace is rejected.
- **Verify:** `go test -tags=e2e ./test/e2e/ -run Compaction`

---

## Phase 6. Lookup

### T6.1 Lookup: loading the index

- **Covers:** N2, N8 · **Read:** §10.3, §10.4 (startup), §10.5 · **Needs:** T3.2, T2.5, T1.21
- **Files:** `internal/lookup/index.go`, `internal/lookup/load.go` and their tests
- **Acceptance:**
  1. Startup needs only GCS: the hint, stepping forward, metadata, manifests, then one suffix read per file sized by tier.
  2. Per shard: a sorted base row-group array and, for recent files, row-group ranges and bloom filters, held in pointer-free arrays.
  3. A new snapshot is swapped in atomically once all its files are loaded.
  4. The pod is ready only after the first load; load time is measured.
  5. Memory stays within §10.5 with `GOMEMLIMIT=3000MiB`.
- **Verify:** `go test ./internal/lookup/ && go test -tags=e2e -run Load ./internal/lookup/`

### T6.2 Lookup: updates, the version switch and the shared 404 reload

- **Covers:** N3, N8 · **Read:** §10.4, D31 · **Needs:** T6.1, T3.6
- **Files:** `internal/lookup/updates.go`, `internal/lookup/switch.go` and their tests
- **Acceptance:**
  1. After loading, it subscribes to `e164hub.commits` at the end offset, re-reads the hint, and from then on reads the hint every `E164HUB_HINT_POLL`.
  2. Each newer version is loaded incrementally in the background, in order, and swapped in at its `activate_at_ms` by the pod's clock; a version found only through the hint read is swapped in as soon as it's loaded, without failing readiness (§10.4).
  3. A pod that hasn't swapped in a version whose switch time has passed fails readiness until it has, and `lookup_behind_seconds` reports how long (test with a fake clock and a slowed GCS).
  4. Older announcements are ignored.
  5. A 404 starts one incremental reload for the whole pod; requests that hit 404 wait for it and retry once.
  6. With Kafka down, the pod keeps serving and still finds new versions through the hint; a restarted pod still starts.
- **Verify:** `go test ./internal/lookup/ && go test -tags=e2e -run Updates ./internal/lookup/`

### T6.3 Lookup: the read path

- **Covers:** F2, F4, F7, N2 · **Read:** §10.2, §11.3, §12 · **Needs:** T6.1, T1.8, T1.9, T1.10, T1.20
- **Files:** `internal/lookup/read.go`, `internal/lookup/hedge.go` and their tests
- **Acceptance:**
  1. Number → E.164 → token → shard; binary search in the base; bloom probes for recent files.
  2. Candidate row groups are read in parallel with ranged GETs, hedged after the recent p95 and capped at 10% of reads.
  3. Rows are found by binary search and merged by group for vN's groups only; `elected_name` is opened.
  4. Over the budget, the oldest filters are dropped and their files read as "maybe" (§10.3).
  5. The counting transport shows ≤ 1.15 GCS reads per lookup, and no metadata or manifest read, in the e2e test.
- **Verify:** `go test ./internal/lookup/`

### T6.4 Lookup: HTTP API

- **Covers:** F4, N6 · **Read:** §10.1 · **Needs:** T6.3, T1.4
- **Files:** `internal/lookup/api.go`, `cmd/e164hub-lookup/`
- **Acceptance:**
  1. `GET /v{N}/numbers/{number}` returns the §10.1 statuses and bodies.
  2. `fields` holds exactly vN's columns with proto names, `elected_name` opened; `number` is the row's token decrypted; `recorded_under_schema` and `as_of` describe the newest record merged in.
  3. A sealed value that fails to open gives a 500 and increments `lookup_open_failures_total`.
  4. Every conformance case passes through HTTP.
  5. Error responses and logs hold no number or name; logs hold at most an 8-hex-character token prefix.
- **Verify:** `go test ./internal/lookup/`

### T6.5 Lookup: freshness and lookup metrics

- **Covers:** N3, F8 · **Read:** §10.4 (freshness), §15 · **Needs:** T6.2
- **Files:** `internal/lookup/metrics.go` and its test
- **Acceptance:**
  1. `lookup_freshness_seconds` records now − `src_ts_min` for each new writer file when its snapshot is swapped in.
  2. `lookup_snapshot_age_seconds`, `lookup_behind_seconds`, `lookup_latency_seconds`, `lookup_requests_total{status}`, `lookup_gcs_reads_per_request` and `lookup_filter_bytes` are exported.
- **Verify:** `go test ./internal/lookup/`

### T6.6 Lookup end to end and availability (local)

- **Covers:** F1–F4, N3, N4, N8, N9 · **Read:** §17.2 (End to end, Availability, No stale lookups) · **Needs:** T6.4, T6.5, T5.5
- **Files:** `test/e2e/lookup_test.go`
- **Acceptance:**
  1. On one machine with no GCP access, loadgen → writer → committer → compactor → lookup: for every number and every `/vN`, the answer matches the oracle.
  2. Lookups keep succeeding while a lookup pod is killed, Kafka is stopped, a lookup pod restarts with Kafka down, and ingest is stopped.
  3. Freshness is reported (p50, p99, max).
  4. The no-stale-lookups test in §17.2 passes: after each switch time, no pod answers from an older version, while one pod is slowed, misses announcements and has its clock skewed by 50 ms (N3).
- **Verify:** `go test -tags=e2e ./test/e2e/ -run Lookup`

### T6.7 Lookup performance on GCP

- **Covers:** N2 · **Read:** §3.5, §10.2, §19 (S2 results) · **Needs:** T6.6, T0.2
- **Files:** `deploy/perf/`
- **Acceptance:**
  1. On GCP in asia-south1, at 1,000 lookups/s for 30 min: p99 < 100 ms.
  2. ≤ 1.15 GCS reads per lookup.
  3. CPU within ≈ 6 cores across pods.
  4. Startup time is measured and written into §10.4.
- **Verify:** the results in `deploy/perf/RESULTS.md`

### T6.8 Day-0 dump end to end (local)

- **Covers:** F1–F4, N2, N4 · **Read:** §11.5, §17.2 (Day-0 dump) · **Needs:** T6.6
- **Files:** `test/e2e/dump_test.go`
- **Acceptance:**
  1. loadgen sends a dump of every test number, then changes, while lookups run throughout.
  2. During the dump, every answer is either the number's dump value or 404; after it, every answer matches the oracle.
  3. A writer killed mid-dump loses nothing.
  4. Reads per lookup and lookup latency are recorded through the dump.
- **Verify:** `go test -tags=e2e ./test/e2e/ -run Dump`


### T6.9 Lookup: authentication and rate limits (production)

- **Covers:** N10, N6 · **Read:** §10.1 (Access), I10 · **Needs:** T6.4
- **Files:** `internal/lookup/auth.go`, `internal/lookup/ratelimit.go` and their tests
- **Acceptance:**
  1. With `E164HUB_AUTH_ISSUER` set, a request without a token, or with one that is expired, for another audience, from another issuer or wrongly signed, gets a 401. A test runs its own issuer with a local key set.
  2. With it unset, requests pass without a token, and the pod logs once at startup that authentication is off.
  3. Each caller (`sub`) gets `E164HUB_RATE_LIMIT` requests a second with a burst of twice that; the next request gets a 429 with `Retry-After`. Limiters for idle callers are dropped, so memory stays bounded.
  4. Metrics count requests, 404s, 401s and 429s per caller; no number, name or token appears in them or in logs.
- **Verify:** `go test ./internal/lookup/`
---

## Phase 7. Hardening

### T7.1 Kubernetes manifests

- **Covers:** N1, N5, N8, N10 · **Read:** §4.2, §6.5, §6.6, §10.1, §10.6, D30, Appendix B · **Needs:** T4.6, T5.4, T6.4, T6.9, T3.6
- **Files:** `deploy/k8s/`, `deploy/kafka/`
- **Acceptance:**
  1. One Deployment per component with the §4.2 resources; no StatefulSets.
  2. Writers: `GOGC=off`, `GOMEMLIMIT=2500MiB`, a 60 s grace period, `maxUnavailable: 0`, `maxSurge: 2`.
  3. Lookups: one pod per zone at least, a PodDisruptionBudget, readiness on the index load.
  4. Keys come from env vars set from Secrets, never from the manifests themselves.
  5. Writer pods get their zone for `kgo.Rack` from the GCE metadata server, or `E164HUB_KAFKA_RACK` where that isn't reachable.
  6. HorizontalPodAutoscalers as D30 says: writers 8–64 on lag and CPU with a 15-min scale-down window, one pod at a time; compactors 2–8 on `compactor_overdue_shards`; lookups 3–9 on CPU.
  7. `deploy/kafka/` creates the four §4.3 topics on Redpanda with their settings, `e164hub.phone-profiles` included, and sets ACLs: upstream producers may only write to `e164hub.phone-profiles`, and each of our components gets only the reads and writes §4.3 lists for it (I5). Run twice, it changes nothing.
  8. Production lookups sit behind an external HTTPS load balancer (GKE Gateway) with TLS, and have `E164HUB_AUTH_ISSUER` and `E164HUB_AUTH_AUDIENCE` set; the dev environment's manifests leave them unset (I10).
- **Verify:** `kubectl apply --dry-run=server -f deploy/k8s/` and `deploy/kafka/` against the local Redpanda

### T7.2 Alerts and dashboards

- **Covers:** F8 · **Read:** §15 · **Needs:** T7.1
- **Files:** `deploy/monitoring/`
- **Acceptance:**
  1. Every §15 alert exists with its threshold.
  2. Each alert spec F8 lists has been made to fire in a test or a drill, and the result is recorded.
  3. A dashboard per component.
- **Verify:** the firing record in `deploy/monitoring/FIRED.md`

### T7.3 Privacy sweep

- **Covers:** F7, N6 · **Read:** §12, §17.2 (Privacy) · **Needs:** T6.6, T4.9
- **Files:** `test/e2e/privacy_test.go`
- **Acceptance:**
  1. After the end-to-end and bad-record runs, every stored object is decoded, and every log line, metric and error response is collected.
  2. None contains a test number, a name, a payload or a key.
- **Verify:** `go test -tags=e2e ./test/e2e/ -run Privacy`

### T7.4 GCP soak, zone drain and operations budget

- **Covers:** N1, N2, N3, N5, N8 · **Read:** §16, §17.2 (Availability, Ops budget, GCP load test) · **Needs:** T7.1, T7.2, T6.7
- **Files:** `deploy/soak/gcp/`
- **Acceptance:**
  1. 24 h at 116k rows/s with 3× bursts, and lookups at 100/s with bursts to 1,000/s.
  2. Lag recovers after each burst; lookup p99 stays under 100 ms; freshness p99 (`lookup_freshness_seconds`) stays at or under 120 s (N3); no pod exceeds 4 GiB.
  3. No writer pod runs more than one GC cycle in any hour, pauses for more than 1 ms, or loses more than 5% of its throughput during a cycle.
  4. Lookups keep succeeding while a pod is killed, a zone is drained, a deploy rolls out, Kafka is down and ingest is stopped.
  5. Daily GCS operation counts are within 10% of §16.2; cost within 20% of §16.
  6. Bytes per record on the raw topic, and Kafka's traffic between zones (replication, produce, fetch), are measured from the GCP billing export and written into §16.2's Kafka table. Writers' cross-zone fetch traffic is near zero (follower fetching).
  7. Writers scale out on lag during bursts and back in afterwards, as D30 sets; compactors scale on overdue shards.
- **Verify:** the results in `deploy/soak/gcp/RESULTS.md`

### T7.5 Runbooks

- **Covers:** F5, F6, N4 · **Read:** §6.8, §8.4, §11.4, §14 · **Needs:** T7.2
- **Files:** `docs/runbooks/`
- **Acceptance:** one runbook each for the day-0 dump (§11.5), a bad record (ours or the producer's), a flood pause, a gap and `close`, a refused schema: re-publish and an approved move-past (I16), rolling out a new schema version (§11.4), a rewind, and moving to a new raw topic (§14). Each was followed once in a drill.

### T7.6 Day-0 dump rehearsal on GCP

- **Covers:** F1, N1, N5 · **Read:** §11.5, §16 · **Needs:** T7.4, T6.8
- **Files:** `deploy/dump-rehearsal/`
- **Build:** day 0 happens once, in production. Rehearse it at scale first, on a test topic and bucket.
- **Acceptance:**
  1. At least 1B synthetic records are published as a dump, then changes, at the rate upstream will use.
  2. Writers hold their peak rate with no pod over 4 GiB and no more than one GC cycle in any hour.
  3. Time from the first dump record to the last one being served is measured and scaled to 7.5B in `RESULTS.md`. Any estimate in §11.5 that's off by more than 20% is corrected.
  4. Lookups run throughout at 100/s, with bursts to 1,000/s; reads per lookup, bloom filter memory and p99 are recorded and compared with N2.
- **Verify:** the results in `deploy/dump-rehearsal/RESULTS.md`

### T7.7 Token and partitioner check before the day-0 dump

- **Covers:** F1 · **Read:** §6.1 (step 3), §12.1, D32, I18 · **Needs:** T1.7, T1.9, T1.17
- **Files:** `cmd/e164hub-partcheck/`
- **Build:** a tool that reads a test topic with the raw topic's 256 partitions. Each upstream producer sends the numbers in `testdata/token_vectors.json`, given to it in varied formats (spaces, dashes, national form), through its own normalize-and-encrypt code under the test key. The tool checks every record's key and partition.
- **Acceptance:**
  1. Reports, per producer (from a header the test sets), how many records had the expected token for their vector (also from a header), an `elected_name` that opens under the test key with that token and equals the vector's name, and a partition of `murmur2(key) % 256`, and how many didn't, and exits non-zero on any mismatch.
  2. Prints partitions and offsets only, never a key or a name.
  3. Run against every upstream producer before the day-0 dump, with the result recorded in the runbook (T7.5).
- **Verify:** `go test ./cmd/e164hub-partcheck/` and a run against the local stack with one murmur2 and one CRC32 producer

