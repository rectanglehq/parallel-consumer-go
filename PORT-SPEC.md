# Parallel Consumer Go Port: Behavioral and API Specification

Status: implementation in progress; this document is the behavioral target.

## Goal and scope

Build an idiomatic Go library that processes Kafka records concurrently while allowing callers to choose key ordering, partition ordering, or no ordering. The existing Java core is the behavioral reference for scheduling and recovery semantics.

The Go library is a core-only port. It does not include Java stream APIs, framework adapters, or transactional consume-process-produce. Handlers are ordinary synchronous Go functions. The library may invoke them concurrently in goroutines; synchronous describes the handler/API model, not serial execution.

The library provides at-least-once processing. It commits Kafka consumer offsets synchronously and preserves Java's sparse completion metadata, allowing the committed position to advance past completed records while recording incomplete holes. It does not claim exactly-once effects in external systems. Handler side effects may repeat after a crash or rebalance if their source offset was not committed.

## User-facing API

Use a small generic API. Names below are illustrative, not frozen:

```go
type Handler[K, V any] func(context.Context, []Record[K, V]) error

type Processor[K, V any] interface {
	Run(context.Context, Handler[K, V]) error
	Pause()
	Resume()
	Close(context.Context) error
}

type Options[K, V any] struct {
	Consumer       Consumer[K, V]
	Ordering       Ordering
	MaxConcurrency int
	BatchSize      int
	Retry          RetryPolicy
	CommitInterval time.Duration
	InitialLoadFactor int
	MaximumLoadFactor int
	MessageBufferSize int
	KeyIdentity       func(K) string
}
```

The concrete API should follow Go naming and error conventions. Prefer a constructor that validates options and returns an error. Use `context.Context` for cancellation and bounded shutdown. Avoid a builder, a custom callback framework, or a Java-shaped class hierarchy. Do not require `K` to be Go-comparable: common Kafka keys are byte slices. Define a key identity/equality strategy that supports arbitrary decoded keys.

Defaults follow the Java core: key ordering, concurrency 16, batch size 1, a 5-second commit interval, a 1-second retry delay, and load factor bounds 2 through 100. In the initial API, key ordering requires a caller-supplied `KeyIdentity` so byte-slice and custom decoded keys have explicit stable identity.

`Consumer` is a project-owned interface, not a concrete franz-go client. The processor and scheduler depend only on this interface and project-owned record, assignment, and offset types. A franz-go adapter implements it; a deterministic fake implements it for unit tests. Do not expose `*kgo.Client`, `kgo.Fetches`, or other franz-go types in the public processor API. Keep the adapter narrow, but include polling, synchronous commits, pause/resume, lifecycle, and rebalance notifications. The adapter translates franz-go's group callbacks into the processor's synchronous rebalance-handler interface; that wiring stays internal to the client boundary.

The franz-go adapter must let callers configure a group balancer compatible with the other members of their consumer group. Keep franz-go balancer types inside the adapter package/configuration; do not add them to the core processor interface.

Batching follows Java behavior: the handler receives a slice of up to `BatchSize` records; the default is 1. If the handler returns an error, every record in that batch is retried, and retries are not promised to group those records together again.

Buffer sizing also follows Java behavior. The base in-flight target is `MaxConcurrency * BatchSize`; the intake/backpressure threshold is that target multiplied by the current load factor. The load factor starts at 2 by default, may increase by 1 no more often than every 2 seconds after a 2-second warm-up, and stops at the configured maximum (default 100). It steps up only when the processing queue is below its target and the previous work request was fulfilled. `MessageBufferSize`, when set, pins the factor to the ceiling needed to provide at least that many buffered records and disables stepping. Keep this buffer bounded and use it consistently for consumer pause/resume and dispatch admission.

## Ordering guarantees

Ordering is per processor instance and applies to handler start/completion scheduling for records in the same ordering lane:

| Mode | Lane identity | Guarantee |
|---|---|---|
| `Key` | Topic plus partition plus key | At most one active handler per lane; later records in a lane wait for earlier work to finish successfully. This matches Java's partition-scoped key shards. |
| `Partition` | Topic plus partition | At most one active handler per partition; records are handled in partition order. |
| `Unordered` | No shared lane | Any eligible records may run concurrently, bounded by configured concurrency and buffer limits. |

Independent lanes may run concurrently up to the configured limit. A failed record remains in its lane until it succeeds or shutdown/rebalance recovery returns it to Kafka; later records in that lane must not pass it in ordered modes. Java treats null keys as equal within a partition and uses deep equality for array keys. The Go port should preserve those semantics or expose a documented key function that makes identity explicit; ordinary interface equality is not sufficient for arbitrary Go values.

## Work lifecycle

Track each admitted record through explicit states equivalent to queued, running, retry-delayed, succeeded, and retired. State transitions must be safe across poller, scheduler, and worker goroutines. Keep Kafka consumer operations on the owning poll/control goroutine unless the selected client explicitly guarantees another model.

Use bounded admission. The processor must stop admitting excess work and apply broker-side pause/backpressure where supported, while continuing the polling/heartbeat activity required by the chosen Kafka client. Queue and retry counts must not drift from actual work; derive or reconcile aggregate counts where practical.

Retry handler errors with a configurable delay/backoff. Do not silently classify arbitrary errors as permanent. The initial API may expose a retry policy, but needs a documented escape hatch for fatal processor errors. Cancellation must not mark unfinished records successful.

## Offset and commit behavior

Only synchronously commit offsets. The commit position for each partition is the next offset after the highest completed offset; a later completed record may advance past earlier incomplete records only when the commit includes the incomplete-offset metadata needed to recover those holes. Preserve this sparse completion behavior and Java wire format.

The committed Kafka offset is the next record expected by the consumer. The metadata's base-offset interpretation must match this convention exactly; off-by-one errors can skip a record. Preserve this invariant in code comments and golden-vector tests.

Commit on a configured interval and during orderly shutdown/revocation when safe. Commits must run on the consumer owner path, with explicit timeout/error handling. A failed commit leaves work eligible for replay; it must never be treated as committed. Do not use transactions or producer coordination.

## Java offset-metadata interoperability

Interop is required when Java and Go processors may use the same consumer group or read each other's committed offsets. Treat the current Java codec as the wire-format authority until a deliberate format migration is designed.

The metadata is Base64 text in Kafka's offset metadata field. Its decoded bytes start with a magic byte selecting a codec/version; payloads encode completion status relative to the committed base offset. Current source defines bitset and run-length encodings, compressed and uncompressed forms, and Zstandard compression for compressed variants. Kafka Streams metadata and unknown/corrupt payloads are also explicit cases in the Java decoder.

Franz-go supports both sides of this path. `OnOffsetsFetched` exposes fetched metadata for decoding, `AdjustFetchOffsetsFn` can adjust starting offsets before fetching begins, and `kgo.PreCommitFnContext` lets the caller modify the actual `OffsetCommitRequest` immediately before it is issued. The adapter can therefore call the normal group-aware `CommitOffsetsSync` API and use the pre-commit hook to set encoded metadata per topic-partition. Keep franz-go's generated group and generation fields intact; do not construct a raw request or replace the client's group management.

Required compatibility work:

1. Enumerate every encoding the current Java writer can emit, not just the default or smallest sample.
2. Decode every emitted Java encoding in Go. Use the fetched metadata to resume at the earliest incomplete offset and suppress records below the committed base that Java metadata says were already complete. Encode Go commits in a format Java reads, attaching metadata through `PreCommitFnContext` on the group's synchronous commit path.
3. Preserve historical encodings that can exist in deployed consumer-group metadata, or document and implement an intentional fallback policy.
4. Match signedness, byte order, bit numbering, run-length state alternation, offset base, compression framing, and Base64 behavior.
5. Enforce the broker metadata size limit and handle empty, truncated, malformed, and unknown-magic payloads according to an explicit configurable policy.
6. Keep a checked-in set of Java-produced golden vectors with expected decoded base offset and incomplete offsets. Test Go decoding and encoding against those vectors, including Java reading Go-written metadata and restart/recovery in both directions.

Unreadable metadata handling matches Java: default to warning, discarding the unreadable map, and resuming from the committed offset; offer a strict option that fails processing instead. Apply the policy to Kafka Streams metadata as well as malformed, unknown, or unsupported encodings. The default can replay previously completed but uncommitted work, so it must never silently skip records.

Do not implement Java object serialization unless inspection confirms a reachable on-wire encoding requires it. Avoid choosing a new Go-only format while claiming shared-group compatibility.

Primary Java references: `parallel-consumer-core/src/main/java/bz/stub/parallelconsumer/offsets/OffsetEncoding.java`, `EncodedOffsetPair.java`, `OffsetMapCodecManager.java`, `BitSetEncoder.java`, `RunLengthEncoder.java`, and `OffsetSimpleSerialisation.java`.

## franz-go integration and rebalance, pause, and shutdown

Use `kgo.PollRecords` behind the consumer interface, disable franz-go autocommit, and commit from the processor's own contiguous completion state. Check every returned fetch and partition error. Do not run application handlers on the polling goroutine.

franz-go may invoke rebalance callbacks while polling or processing. The adapter must deliver assignment, revocation, and loss events into the processor's synchronized ownership state. Fence each assignment with a local epoch so completions from revoked ownership cannot advance commits after reassignment. A record returned by a poll is admitted only if its partition is still owned; unknown or stale work is left uncommitted for replay. franz-go documents that after `OnPartitionsRevoked` returns, subsequent polls will not return records for those revoked partitions.

Do not hold `BlockRebalanceOnPoll` across handler execution: handlers may perform slow I/O and outlive the rebalance interval. If the adapter uses that option for a short poll-to-dispatch critical section, it must call `AllowRebalance` promptly, including on errors and shutdown. The default design should rely on callback fencing and bounded callbacks instead.

In the revoke callback, stop dispatch for the revoked assignment epoch and attempt a synchronous commit of its current safe progress, including Java-compatible sparse completion metadata. Use a non-blocking commit guard shared by every commit path: franz-go's `CommitOffsetsSync` waits for any active commit, while Java skips the revoke-time commit if another commit is active. If the guard is unavailable, skip this commit and let Kafka replay uncommitted records. Then retire the revoked state and ignore late completions from that epoch. Do not wait for handlers; in-flight side effects may finish after revocation and may repeat on the new owner, as in Java's at-least-once behavior. Lost partitions are fenced without attempting a commit. Bound the callback and commit by franz-go's rebalance interval.

- Assignment loads the committed offset and decodes completion metadata before dispatching new work for that partition.
- Revocation stops new work for affected partitions, fences stale completions from advancing commits, commits only safe completed progress within the callback/client deadline, then releases partition state.
- Lost partitions are not treated as safely revocable: do not attempt to commit ownership that has already been lost.
- Stale worker completions after revocation must not affect a new owner or a later assignment epoch.
- Pause stops new handler dispatch; already admitted work may finish. Polling and commits continue as required by the client.
- Graceful close stops admission, drains eligible work up to the caller's context deadline, commits safe progress, and closes owned resources. A timed-out close returns an error and leaves unfinished offsets replayable.
- Fatal poller/client errors are surfaced from `Run` and cause orderly worker cancellation and cleanup.

Configure franz-go's partition-assigned, revoked, and lost callbacks through the adapter. Keep the callback contract at-least-once and never synchronously close/leave the franz-go client from inside a rebalance callback.

## Initial acceptance criteria

The Go implementation is ready for an initial release when tests establish:

- Sequential completion in key and partition modes under deliberately overlapping handlers; concurrency across independent lanes; unconstrained lane order in unordered mode.
- Later completed records can advance the committed position over an earlier incomplete record only when the emitted Java-compatible metadata preserves that hole; recovery replays the hole and skips completed records.
- Restart from committed offset metadata skips previously completed records and replays incomplete records.
- Java-produced metadata golden vectors decode identically in Go; Go-written metadata is readable by Java, with restart/recovery verified in both directions.
- Processor metrics cover handler and scheduling state; Kafka client metrics are supplied through franz-go hooks/plugins. Keep processor instrumentation optional and vendor-neutral.
- Retry delay, bounded admission, pause/resume, cancellation, and graceful-drain deadline behavior.
- Rebalance assignment, revocation, loss, stale completion fencing, and poll/heartbeat responsiveness with work in flight.
- Race-detector coverage for scheduler, completion, retry, shutdown, and rebalance paths.

Test behaviors rather than translating Java classes one for one. The Java suite contains extensive integration and concurrency evidence; use it to identify scenarios and invariants, not as a required Go test layout.

## Deliberately excluded

- Kafka producer integration and transactional commit modes.
- Java Streams, Reactor, Mutiny, Vert.x, and callback/stream adapter modules.
- Java executor/JEE integration and MDC propagation.
- Performance-oriented optimizations beyond Java-compatible load-factor behavior until correctness and boundedness are established.

## Metrics

Expose optional, vendor-neutral instrumentation for Parallel Consumer's own state: handler duration and outcomes, queued/in-flight/retry work, shard load, dynamic load factor, pause/backpressure, partition completion and commit progress, and offset encoding. The franz-go adapter/client supplies Kafka transport, request, fetch, and broker metrics through its hooks or plugins; do not duplicate those in the core or require a specific metrics vendor.

## franz-go references

- [Consumer group and offset management guide](https://github.com/twmb/franz-go/blob/master/docs/producing-and-consuming.md): autocommit defaults, manual revocation commits, rebalance behavior, and cooperative assignment.
- [kgo package documentation](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo): `PollRecords`, `OnPartitionsRevoked`, `OnPartitionsLost`, `BlockRebalanceOnPoll`, `AllowRebalance`, and `CommitOffsetsSync` contracts.

`OnOffsetsFetched` plus `AdjustFetchOffsetsFn` provide the Java-metadata read/resume path. `PreCommitFnContext` is the supported request customization seam for attaching codec output while leaving franz-go's group-aware commit construction intact.
