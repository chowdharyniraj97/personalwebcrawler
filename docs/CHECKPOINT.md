# Project Checkpoint

Current state of the project, for anyone picking up this work. Update it at the end of every chunk of work.

Last updated: 2026-12-12

## Sources of truth

- Design: https://app.notion.com/p/412b6fbf8e098183964ff6bd4eb4444b
- Sprint board: https://app.notion.com/p/a64b93defece49889dbeb95fff3029cb
- Repo: https://github.com/chowdharyniraj97/personalwebcrawler (public)

Read a ticket's acceptance criteria in Notion before starting it.

## Goal

Learn concurrency, parallelism and production operations by building a domain-partitioned crawler. The design targets 1B URLs. The actual target is 10 nodes and 10M URLs, developed free on an M3 Mac with 16 GB and about 27 GB of free disk.

## How we work

- Claude writes the code. The user reads it and approves each chunk once they understand it.
- Work in reasonably sized chunks, explain them, then stop and wait. Do not start the next chunk unasked.
- Run tests and lint once at the end of a chunk that changes code, not after every small step.
- Commit, push, merge, or edit Notion only when the user asks.
- Use a feature branch and merge to `main` through a pull request.
- Use Lombok `@UtilityClass` for static helpers. Follow `.claude/CLAUDE.md`.

## Decisions

| Decision | Why |
| --- | --- |
| Java 25 | First LTS where `synchronized` no longer pins virtual threads |
| Gradle, version catalog in `gradle/libs.versions.toml` | Versions shared across modules |
| Plain consumer with our own changelog, not Kafka Streams | Streams would hide what the project is meant to teach |
| The node is a Spring Boot 4.2 app; Spring for Apache Kafka runs the consumers (CRW-10) | It owns threads, polling, commits, rebalance callbacks and shutdown order, which were a lot of hand-written code. Our changelog, ordering and RocksDB stores stay ours. Boot 4.2 manages the same Kafka, Protobuf, JUnit and Lombok versions as our catalog |
| Ingest threads: `crawler.ingest-threads` consumers per node (default 4), one platform thread each, all in group `crawler-frontier` | Kafka gives each partition to one consumer, so its thread is the store's single writer. Threads across all nodes beyond the 64 partitions sit idle |
| A failed batch is retried forever (1 s doubling to 30 s), never skipped | Spring's default skips after 10 tries and commits, losing URLs. Bad records never fail a batch (they are skipped), so failures are Kafka or RocksDB outages, which retrying heals; replay is idempotent |
| One instance of everything first, then scale | Saves memory; a node joins a consumer group from day one, so scaling needs no new code |
| 64 partitions | Partition count is the one setting that is hard to change later |
| Topics created by `infra/kafka/create-topics.sh` in a one-shot Compose service, `kafka-init` | Kafka has no config file that declares topics, and its own CLI needs no Java from us |
| Protobuf `DiscoveredUrl`, zstd on the producer | Four fields, safe schema evolution; batch compression is what makes URLs small |
| Key is the registered domain, ICANN suffixes only | One node owns a whole company's traffic for politeness; `*.github.io` is one domain |
| Normalizer keeps URLs distinct when unsure | A duplicate fetch is acceptable, a lost URL is not |
| One RocksDB database per partition, with column families `records` and later `due` (CRW-9) | Moving a partition is closing and deleting one folder. Column families allow atomic batches across a record and its index entry |
| The URL is a field of `FrontierRecord`, not a separate map | The design's fingerprint cannot be turned back into a URL. The compacted changelog keeps only the latest message per key, so each message must be complete anyway. One map means one lookup, no cross-map batch, and identical RocksDB and changelog values. The cost is larger RocksDB rewrites, fine at 10M URLs |
| `FrontierRecord` is a Protobuf message, with the raw ETag as a string | RocksDB only stores bytes. Protobuf was already in the project, needs no hand-written codec, writes nothing for empty fields, and allows adding fields later. `If-None-Match` needs the exact ETag, so it cannot be a hash |
| All partition stores share one block cache (256 MB planned) and one `WriteBufferManager` (128 MB planned) that counts memtables inside that cache | 64 databases with default settings would use several GB. One shared cache caps all of RocksDB's memory with one number, as the RocksDB wiki recommends for several databases in one process. Sizes are passed in by the caller, not hardcoded |
| No leases. The due index key starts with a status byte, WAITING (0) or IN_PROGRESS (1): `status|next_due|fp`. The scheduler scans only WAITING, moves what it queued to IN_PROGRESS, a finished fetch puts the entry back to WAITING at the new due time, and opening a store moves every IN_PROGRESS entry back to WAITING (CRW-9) | Scans never return or step over queued URLs, a crash loses nothing, and "in progress" lives on disk, so there is no in-memory in-flight set, no expiry and no sweeper. Safe without expiry because only the owner node opens a partition. Status is not in the record or the changelog, so a restore starts with everything WAITING. Costs one extra write batch per scan. Replaces CRW-12 as written in Notion, and an earlier plan for an in-memory in-flight set |
| Changelog records go to the same partition number as their input record (CRW-10) | The default partitioner would scatter one partition's state across all changelog partitions |
| Wait for the changelog write to be confirmed before writing RocksDB (CRW-10) | Otherwise a crash between the two leaves a URL only on local disk, and a replay skips the changelog |
| Virtual threads for fetching, fixed pool for parsing, platform threads for RocksDB | JNI calls pin virtual threads |
| Dev free on the Mac; short AWS runs later, Hetzner as fallback | AWS credits are a one-time pot |

## Ticket status

Done: CRW-2 to CRW-10. CRW-2 to CRW-8 are marked Done in Notion; CRW-9 and CRW-10 are still Backlog there. In progress: CRW-1. Everything else has not started.

- **CRW-1:** still needs the `frontier` and `fetcher` modules and pins for RocksDB and Caffeine.
- **CRW-5:** partitioning by domain key is proven: 1,000 URLs across 100 domains were loaded and read back, and each domain stayed on one partition. The ticket is marked Done.

Planned order. Sprint 1: 2, 3, 7. Sprint 2: 8, 9, 12, 10, 11, 13, plus 27 (metrics). Sprint 3: 15, 14, 16, 17, 18, 19, 20. Sprint 4: 21, 22, 24, 23, 25, 26. Sprint 5: 29, scale-up to 3 brokers and 10 nodes, 28, 31, 30, 32.

**The Notion tickets are out of date, and the user chose not to edit them.** Follow the decisions above instead where they differ: CRW-1 says Java 21, CRW-2 says 3 brokers, CRW-3 says 1024 partitions and RF=3, CRW-27 is listed in Sprint 5, CRW-30 describes a StatefulSet with local SSD, and no scale-up ticket exists.

## Current state

`main` contains CRW-2 to CRW-10, merged through PR #5 (which carried PR #6): `url-core` (`UrlNormalizer`, `RegisteredDomain`, `Fingerprint`, the `DiscoveredUrl` Protobuf schema), the local stack in `compose.yaml` with `kafka-init` creating topics, `synthetic-web`, `seed-loader`, `frontier` (`FrontierRecord`, `PartitionStore` with the due index, `FrontierStores`) and `node`, a Spring Boot app that ingests `incoming` into the stores and the changelog.

Ingest is verified on the local stack (2026-12-12): 1,000 fresh seeds were loaded, `./gradlew :node:run` consumed them with four threads over 64 partitions, lag reached 0, the changelog held 1,000 messages on the same partitions as their input, and the stores were inspected with `rocksdb_ldb`. To inspect a store, stop the node (RocksDB allows one process per store), `brew install rocksdb`, then for example `rocksdb_ldb --db=node/data/frontier/partition-5 --column_family=records scan --key_hex` or `--column_family=due`. Due keys print as one hex string: status byte, 8-byte due time, 8-byte fingerprint. Values are Protobuf, so only the URL text is readable.

CRW-2 is complete and merged to `main` through PR #2. It added `compose.yaml`, `node/`, `synthetic-web/`, `infra/unbound/`, `.dockerignore` and `README.md`. The Notion ticket is marked Done.

Verified: `./gradlew check` passes with 165 tests. All three containers are healthy. The synthetic web serves pages and 429s, `dig` resolves `*.test` from the Mac, and `./gradlew :node:run` logs `Connected to 1 broker(s)`.

Environment: Colima, Docker and Compose are installed. Colima was last left running with 2 CPUs and 4 GB, with the stack up. Start it with `colima start --cpu 2 --memory 4`, and free the memory with `docker compose down` and `colima stop`. Gradle downloads JDK 25 itself; the system JDK is 17.

## Next steps

1. CRW-8 chunks (a), (b) and (c) are merged to `main` through PR #4 (merge commit `f2a3cf5`). Chunk (a): the `frontier` module with the Protobuf `FrontierRecord` message (`frontier/src/main/proto/crawler/v1/frontier_record.proto`), `FrontierRecords.scheduled`, tests, and the RocksDB 11.8.1 pin in the version catalog. The same branch also fixes the seed loader to leave `DiscoveredUrl.source` empty, as the schema says for seeds.
2. CRW-8 chunk (b): `FrontierRecord` lost its lease fields and LEASED state and was renumbered 1 to 7 with no gaps, since no data existed yet. `PartitionStore` uses plain RocksDB (no `TransactionDB`, no Bloom filter, which the user declined for now) with `records` and `due` column families. The API is batch-first and has no lock: `findAbsent(fingerprints)` with one `multiGet`, then `insertAll(records)` writing records and due entries in one `WriteBatch`, so CRW-10 can confirm the changelog in between. Also `get` and `close`. One ingest thread per partition is the documented rule. `./gradlew check` passed with 207 tests.
3. CRW-8 chunk (c): `FrontierStores.create(root, cacheBytes, writeBufferBytes)` makes one `LRUCache` and one `WriteBufferManager` charged to it, and stores in `root/partition-<n>/`. Methods: `open(n)`, `get(n)`, `close(n)` (keeps the folder), `delete(n)` (closes, then removes the folder) and `close()`. `PartitionStore` gained a package-private `open(Path, Cache, WriteBufferManager)`; `open(Path)` still uses RocksDB defaults. No lock: `open`, `close(n)` and `delete` come from the consumer thread, and the caller stops a partition's workers before closing or deleting it. `./gradlew check` passes with 226 tests. CRW-8 is complete except the partition-count check from Known limits, which belongs with the consumer in CRW-10.
4. CRW-9 is merged to `main` through PR #5. `PartitionStore` gained `scanDue(nowMs, limit)` (WAITING entries due at or before now, earliest first, with their records, as `DueRecord`), `markInProgress` and `markWaiting` (move entries between statuses in one batch), and `update(fp, record)` (after a fetch: new record, old entry removed whatever its status, WAITING entry at the new due time, one batch). `open` requeues IN_PROGRESS entries. The test-only `isIndexedAsDue` is gone; with the user's permission, existing tests now use `scanDue`. New tests are in `DueIndexTest`. `./gradlew check` passes with 247 tests.
5. CRW-10 is merged to `main` (PR #6 into `due-index`, then PR #5) and verified on the local stack, see Current state. `node` is now a Spring Boot app (`NodeApplication`, `application.yaml`, `CrawlerProperties`). `IngestListener` (batch `@KafkaListener`, `idIsGroup = false` so the configured group is used) groups each poll by partition and calls `Ingestor`: decode, normalize, fingerprint, `findAbsent`, send to `frontier-changelog` on the same partition keyed by fingerprint and wait for every ack, then `insertAll`. `StoreOpener` opens stores on assignment and closes them on revocation or loss. `TopicCheck` refuses to start unless both topics have the same partition count. `FrontierConfig` defines the stores, `Ingestor` and the retry-forever error handler. Tests: `IngestorTest` (real RocksDB, mock producer), `NodeIntegrationTest` (embedded Kafka), `TopicsTest`, `FrontierConfigTest`. `./gradlew check` passes with 269 tests. A replay on the real stack (reset the group to earliest, rerun, changelog count unchanged) was not run; `IngestorTest` covers it.
6. Next, as the user chose: the crawl loop first, each piece built fully, no thin versions. CRW-13 (scheduler and host queues, absorbing CRW-12; no in-flight set needed), then the fetcher (Sprint 3), record update after a fetch (CRW-19, using `update`) and the link extractor (Sprint 4), then a full end-to-end crawl test against the synthetic web. After that CRW-11 (restore) and CRW-27 (metrics). Plan each with the user before writing code.
7. CRW-13 is in progress on branch `scheduler`. The agreed design is the Notion page "CRW-13 Scheduler — Design" (https://app.notion.com/p/43db6fbf8e098151848dc083511e8ae4), second draft, approved on 2026-12-24 with decisions A (host = registered domain), B (scan skips full hosts and caps entries examined) and C (revocation waits for the scheduler's pass). Key rule: a host, once in the `DelayQueue` heap, never leaves it; only fetch threads take and put back hosts; the scheduler only adds URLs and adds a host once via `computeIfAbsent`. Built in three chunks, each reviewed by the user:
   - (a) Done, not committed: `PartitionStore.scanDue(nowMs, limit, maxExamined, accept)`, which skips rejected URLs without counting them and reads at most `maxExamined` index entries, loading records in chunks of 256. The two-argument form now delegates to it. 11 new tests at the end of `DueIndexTest`; `./gradlew check` passes with 280 tests.
   - (b) Done, not committed: `HostQueues` in `node`. A `ConcurrentHashMap` of hosts, each with a bounded `LinkedBlockingQueue`, and a `DelayQueue` of heap entries that point at the `Host` object (not just its name), so entries left from a dropped partition are recognised and discarded. `dropPartition` also removes the partition's heap entries at once (user's request); the identity check remains for a fetch held across a drop, whose `complete` must not put the old host back. The guard that threw when a host appeared under two partitions was removed at the user's request: it could only catch a producer keying by something other than the registered domain. `offer(partition, host, url)`, `isFull(host)`, `take()`, `poll(timeout)`, `complete(task)` and `dropPartition(p)`. `take`/`poll` return a `FetchTask`; completing one twice is rejected, since it would put the host in the heap twice. An idle host goes back after its idle delay, which doubles up to `idleMax` and resets after a fetch; `idleMax` must be positive. 24 tests in `HostQueuesTest` with short real delays, stable over repeated runs; `./gradlew check` passes with 304 tests.
   - (c) Written and wired, tests still to write: `PartitionGuards` (one `ReentrantLock` per owned partition plus an owned flag; `ifOwned(p, work)` for scheduler steps and, later, fetch-result writes; `revoke(p, whileLocked)` on the consumer thread; a partition assigned again gets a new guard). `StoreOpener` marks a partition owned after opening its store, and on revocation drops its host queues and closes the store under the guard. Ingest does not take the guard: it runs on the consumer thread, like revocation, and only inserts absent fingerprints. `Scheduler` is a `SmartLifecycle` bean on one platform thread: each pass, for each owned partition under its guard, `scanDue` with a skip test that counts room per host including URLs accepted this pass, then queue, then `markInProgress` only what was queued (the user's order; safe because fetch results will be written under the same guard). `SchedulerProperties` (`crawler.scheduler.*`: interval, batch-size, max-examined, host-queue-capacity, host-delay, host-idle-max) and a `HostQueues` bean in `FrontierConfig`. `HostQueues` gained `remainingCapacity(host)` and package-private `queued(host)`. `./gradlew check` passes with 304 tests and the scheduler starts in `NodeIntegrationTest`. Still to do: tests for `PartitionGuards` and `Scheduler`, and an integration check that ingested URLs reach the host queues.
   - Notion design page updated with a "Key nuance: revocation vs work in flight" section at the top.

CRW-3 and CRW-7 were merged to `main` directly, without a PR, at the user's request, each after CI passed on its branch. The local `incoming` topic holds 1,000 test URLs from verifying CRW-7 until `docker compose down -v`.

## AWS, for later

Free Plan with $100 credits, up to $200 with activities. It ends 6 months after account creation or when credits run out. Never join an AWS Organization or Control Tower, because that ends the credits. Allowed EC2 types: `t3.micro`, `t3.small`, `t4g.micro`, `t4g.small`, `c7i-flex.large`, `m7i-flex.large`. The full cluster needs 28 vCPUs and the default quota may be 5, so a quota increase to 32 in `us-east-2` is needed. The user's actual quota and any request are unconfirmed.

## Known limits and traps

- Colima's SSH port forwarding cannot carry UDP, and UDP 5353 on a Mac is multicast DNS. From the Mac, reach `unbound` with `dig +tcp -p 15353`.
- Spotless must target `src/*/java/**`, or it fails on generated Protobuf code in CI.
- In the version catalog, a name like `protobuf-plugin` turns `protobuf` into a group. Keep version names from sharing a prefix.
- `EffectiveTldFinder`'s third argument means exclude private suffixes.
- Hosts under a suffix missing from the list are not shortened, so `www.site1.test` stays as is.
- The normalizer rejects raw `|`, `<` and `[` in paths. Fix in CRW-21.
- `java.net.IDN` uses the older standard, so `faß.de` becomes `fass.de`.
- The bundled Public Suffix List is from December 2025, and nothing calls `RegisteredDomain.reload` yet.
- The synthetic web lacks HTTPS, redirects, compression, `ETag`/304, large or slow bodies and dropped connections. Add each with the ticket that needs it, such as `ETag` in CRW-19.
- Retention limits are needed on `incoming` locally because disk is small, and they can drop unread URLs.
- `kafka-topics.sh --if-not-exists` leaves an existing topic unchanged even if its settings differ from the script. A node should fail fast on a wrong partition count when it starts consuming in CRW-8.
- With no reachable broker, the seed loader waits up to 60 seconds per URL (`max.block.ms`) before counting a failure. On a large file, stop it by hand.
- `min.insync.replicas` is 1, the broker default. Set it when moving to 3 brokers.
- `incoming` keeps messages for 7 days (Kafka's default `retention.ms`). Test data left unread longer expires: offsets keep counting, but the earliest offset moves up to the latest. Count messages still stored as latest minus earliest (`kafka-get-offsets.sh --time -1` and `--time -2`), not by summing end offsets.
- A consumer group with no members and no committed offsets is removed by Kafka, so `kafka-consumer-groups.sh --describe` says "not found" until the node has run.
- In zsh, a command stored in a variable (`$K/...`) is not split into words. Use a function: `kt() { docker compose exec -T kafka /opt/kafka/bin/"$@"; }`.
- No URL length limit yet. A URL whose changelog message exceeds Kafka's 1 MB limit would fail its batch on every retry and block its partition. Proposed fix, not agreed yet: skip URLs over `crawler.max-url-length` (8,192) in `Ingestor`.
- A store damaged on disk makes its partition's batches fail and retry forever; it needs a person or a restore (CRW-11).
