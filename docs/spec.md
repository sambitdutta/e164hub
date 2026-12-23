# e164hub: specification

**Status:** signed off, revision 6 · **Date:** 2026-12-23 · **How:** `docs/plan.md` · **Tasks:** `docs/tasks.md`

Revision 6 makes N5 say that ingest has no GC pauses, with numbers to test it by, points agents to the task list, adds the day-0 dump (F1, N1), orders values by each record's Kafka timestamp instead of its offset (F1, F2), says how a refused schema's records are released (F5), makes lookups never serve stale data (N3), renames the project to e164hub, and adds open questions from the plan review. Revision 5 added success criteria, always/ask/never boundaries and who calls the API, and made every record accountable (N4, F6, F8).

## Purpose

Upstream systems publish every change to a phone number's data on Kafka. e164hub keeps the current data for each of 7–8 billion numbers and serves it by number over a versioned HTTP API.

Callers are authenticated users who send a token and use the answers in their own workflows. Checking the token is out of scope for now.

## For agents

- This spec says what must be true and why. The plan says how; the **Plan** column points to the section. `docs/tasks.md` splits the work into tasks: take one, and read only the plan sections it lists.
- Stack and versions, commands, repository layout, tests, code style, git workflow and shared contracts: plan §0.
- Where an input is still open (plan §2), build against its default and mark the code `OPEN(Ix)`.
- Before calling a task done, check it against the success criteria for its requirement IDs. List any that aren't met or weren't tested.

**Always:**
- Cite requirement IDs in PR descriptions and tests.
- Run the plan §0.2 checks (`scripts/check.sh`) before every commit.

**Stop and ask first:**
- Before writing any code, until this spec and the plan are signed off.
- If the spec and the plan disagree, or a requirement can't be met.
- Before changing a shared contract: topics, messages, object layout, table and file formats, API, config (plan §4–§10, Appendix B).
- Before adding a dependency that isn't in plan §0.1.

**Never:**
- Commit secrets, keys or binaries.
- Print or log a phone number, name or payload.
- Commit a real phone number or name. Test data is synthetic (plan §0.4).
- Remove, skip or weaken a failing test without approval.
- Rewrite git history.

## Functional requirements

| ID | What | Why | Plan |
|---|---|---|---|
| F1 | Ingest every record from the raw topic: Confluent-framed protobuf, keyed by a token of the number: its E.164 form encrypted with AES-256 under a secret key that upstream and the lookup share, partitioned with murmur2 over 256 partitions. On day 0 upstream publishes every number there once, as a full dump, holding changes back until it's done; after that, only changes. Records are ordered by their Kafka timestamps (`CreateTime`); a record carrying newer state always has a later timestamp. Several upstream processes may publish changes for one number, so their clocks are kept in sync. | It is the only source. After the dump, upstream never re-publishes. | §6, §11.5 |
| F2 | Keep the current data for each number: every field holds its value from the record with the latest Kafka timestamp whose schema has that field, nulls included, whatever order records arrive in. | Lookups need current values only; record history isn't needed. Kafka offsets can't be relied on for order: a recreated or migrated topic starts them again. | §11.3, D27 |
| F3 | Accept older-schema records at any time, including after a rewind. They update only the fields their schema has; newer fields keep their values. | An old producer or a replay must not wipe fields it doesn't know about. | §11.3 |
| F4 | `GET /v{N}/numbers/{number}` returns the number's current data with exactly vN's fields. Fields added after vN are left out; vN fields that no record has set are null. The response says which version wrote the latest record. Every configured `/vN` keeps working after producers move to newer versions. | Clients built for vN keep getting the shape they expect. | §10 |
| F5 | Schema changes are additive. A version that removes, renames, renumbers or retypes a field is refused with an alert, and its records wait. Upstream re-publishes them under a fixed schema; with approval, the originals are moved past and recorded as accepted loss. Nothing else skips them. | Additive changes let every API version answer from the same data. A bad schema affects all of its records, so skipping them without a decision would silently drop a whole stream. Records keep their schema ID, so fixing the registry alone can't release them. | §11.1 |
| F6 | Skip a bad record (bad framing, payload, key or timestamp, or a name that isn't encrypted): it can't be processed, but it must be accounted for. Before moving past it, durably record its partition, offset and reason, and alert; never store or log its key or payload. If the fault was e164hub's, recover it by rewinding the partition after the fix; if it was the producer's, the skip is final. If bad records become frequent, pause the partition and alert instead. | One bad record mustn't stop its partition, but a flood means the stream itself is bad, as in F5. The raw topic already keeps the record for its retention, so no extra copy of personal data is made. | §6.1, §6.8, §8.4 |
| F7 | Never receive or store phone numbers in plaintext: they arrive and are kept only as tokens. `elected_name` arrives encrypted and is kept that way. A lookup's answer holds both the number and `elected_name`, decrypted. | Both are personal data. | §12 |
| F8 | Alert on ingest lag, skipped or missing records, paused partitions, refused schemas, data not reaching lookups in time, and lookup latency or errors. | Problems must surface before answers go stale or wrong. | §15 |

## Non-functional requirements

| ID | Requirement | Plan |
|---|---|---|
| N1 | Volume: a day-0 dump of 7–8B records, then 10B changed records/day (≈116k/s on average) across those numbers. The peak rate is unknown, so ingest scales out to keep up as fast as it can (I3). | §3, §11.5 |
| N2 | Lookup latency: p99 < 100 ms at up to 1,000 requests/s (peaks are 10× the 100/s average), without a cache tier. | §3.5, §10 |
| N3 | Freshness: lookups never return stale data. Once a change is committed, every lookup reflects it from a moment a few seconds later; no lookup pod answers from an older version after that. A pod that can't keep up stops answering rather than answer stale. The one exception is a pod that misses a version's announcement, which takes Kafka trouble: it finds the version by itself within 30 s and swaps it in, still within the target below. The delay from a record's Kafka timestamp to that moment is at most 120 s at p99, while ingest is within its sizing (I3) and isn't catching up (the day-0 dump, or recovery after an outage or a rewind). | §10.4, D31 |
| N4 | Correctness: every record that reaches Kafka is either ingested or recorded as skipped; none disappears silently. Replays, duplicates, rewinds, late records and a recreated or migrated raw topic never change an answer. | §6.3, §6.8, §8.4, §11.3, §13 |
| N5 | Memory and garbage collection: every pod fits in 4 GiB. Garbage collection never slows ingest: no allocations per record or while writing Parquet files, arenas live outside the Go heap, and a writer pod runs at most one GC cycle an hour at peak, with no pause over 1 ms and no drop in throughput during it. | §6.6, §6.9 |
| N6 | Privacy: no phone number, name, payload or key appears in logs, metrics or errors. | §12 |
| N7 | Openness: the stored data is standard Iceberg v2 that DuckDB and pyiceberg can read, before and after schema changes, for ad-hoc queries and independent checks. | §17.2 |
| N8 | Availability: the lookup API is as available as GCS regional Standard storage in asia-south1. Apart from GCS outages, nothing may take it down: losing a pod or a zone, a deploy, a Kafka outage, or ingest being stopped. | §10.6, §14 |
| N9 | Local development: the whole system runs locally, with fake-gcs-server in place of GCS and Karapace as the protobuf schema registry. | §17 |
| N10 | Access: in production, only authenticated external users can look up numbers, each within a rate limit, because every answer holds a number and a name. Local development and dev environments may run without either. | §10.1 |

## Success criteria

e164hub is done when all of these hold. The tests are in plan §17.2.

| For | Done when |
|---|---|
| F1–F4, N4 | For every number and every `/vN`, the answer matches one worked out directly from the raw records by F2–F4. This holds after the day-0 dump followed by changes, and after duplicates, rewinds, late records, a recreated raw topic, crashes, and a schema change with older-schema records still arriving. The example in plan §11.3 gives exactly the answers shown there. |
| F5 | A non-additive schema pauses its partitions and raises an alert, and none of its records is skipped until an approved move-past. After upstream re-publishes under a fixed schema and the move-past, every re-published record is served and the originals show as accepted loss. |
| F6 | A bad record of each kind is recorded and alerted, and the records after it are served. A record skipped because of a e164hub bug is served after the fix and a rewind, and then shows as recovered. A flood of bad records pauses its partition. |
| N4 | For every partition, records read = ingested + skipped, with no unexplained gap in offsets, even after crashes. A gap made on purpose raises an alert. |
| F7, N6 | Searching everything e164hub stored, logged, exported as metrics or returned as errors during a full test run finds no phone number, name, payload or key. |
| F8 | Every alert F8 lists has been made to fire. |
| N1, N2, N5 | In a 24-hour run on GCP at N1's volume, with 3× ingest bursts (I3's default) and N2's lookup load: lag recovers after each burst, lookup p99 stays under 100 ms, no pod exceeds 4 GiB, and no writer pod runs more than one GC cycle in any hour, pauses for more than 1 ms, or loses more than 5% of its throughput during a cycle. Allocation tests report zero. |
| N3 | After each commit's switch time, no lookup on any pod returns data from an older version, including while a pod is slow. A pod that misses an announcement serves the new version within 30 s plus its load time. The delay from Kafka to lookups is measured and reported (p50, p99, max), and its p99 stays at or under 120 s through the 24-hour GCP run. |
| N7 | DuckDB and pyiceberg return the same rows as e164hub's own reader, before and after a schema change. |
| N8 | Lookups keep succeeding while a pod is killed, a zone is drained, a deploy rolls out, Kafka is down, and ingest is stopped. |
| N9 | The end-to-end test passes on one machine with no access to GCP. |
| N10 | In production, a request without a valid token gets a 401, and a caller over its limit gets a 429. |

## Constraints

These are given, not design choices:
- Go: the latest stable release (1.27.5 as of 2026-12-10).
- GCP region asia-south1 for the bucket and every pod.
- Iceberg v2 on GCS, with a GCS-only catalog (no REST catalog).
- The raw topic keeps 256 partitions forever.
- Kubernetes Deployments only: no StatefulSets, no Kafka static membership.
- No cache tier and no Pub/Sub. Change notices travel over Kafka. The only poll is each lookup pod reading `version-hint.text` every 30 s, a safety net for a missed notice (N3).
- DuckDB may serve lookups only if it reads Iceberg itself (plan D18).
- Keys come from env vars for the POC, from Vault later.
- Replace most of `internal/`. No binaries or real data are committed.
- The project is called e164hub, at `github.com/sambitdutta/e164hub`.
- No cost budget. Costs are estimated in plan §16 and measured on GCP (T7.4), not capped.

## Out of scope

Record history; erasure; other query engines; rotating the key that protects stored numbers; nested or repeated protobuf fields.

## Open

- Plan §2: inputs I1–I21 are all answered, except I13, which is withdrawn.
- Nothing else. Plan §16 estimates ≈ $8.4/day for the table on GCS, plus ≈ $38–112/day for Kafka (traffic between zones and raw topic storage).
