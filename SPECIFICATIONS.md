# Clorine Specification

**Version:** 2.1
**First authored:** 27 December 2026

## 1. Overview

Clorine is a pure Java caching library. It stores supported model data in a bounded in-memory tier and, when configured for persistence, in a disk tier. POJO fields and standalone values use separate explicit binary formats. Clorine does not use Java native object serialization and does not load arbitrary classes from cache data.

The core library has no Android dependency. The caller supplies the cache directory as a `java.io.File` for disk-backed operation.

## 2. Public API

```java
public final class Clorine {
    public static Cache create(File directory);
    public static Cache create(File directory, CacheConfig config);
    public static Cache createMemoryOnly();
    public static Cache createMemoryOnly(CacheConfig config);
}

public interface Cache extends AutoCloseable {
    void put(String key, Object value);
    <T> T get(String key, Class<T> type);
    <T> Future<T> getAsync(String key, Class<T> type);
    default <T> TypedCache<T> typed(Class<T> type);
    void remove(String key);
    void clear();
    Future<Void> flushAsync();
    void close();
}

public final class TypedCache<T> implements AutoCloseable {
    public void put(String key, T value);
    public T get(String key);
    public Future<T> getAsync(String key);
    public void remove(String key);
    public void clear();
    public Future<Void> flushAsync();
    public Class<T> type();
    public void close();
}
```

`Clorine.create(directory)` creates or reuses the supplied cache directory. `Clorine.createMemoryOnly()` creates a cache with no disk directory, files, or disk worker. A memory-only cache retains entries only while they remain within its bounded memory capacity.

### 2.1 Configuration

`CacheConfig` is an immutable Java record:

```java
public record CacheConfig(
    long maxMemoryKb,
    long maxDiskKb,
    int maxPendingOperations
) {}
```

The current source constants define these default values:

| Setting | Default | Meaning |
|---|---:|---|
| `DEFAULT_MEMORY_CAPACITY_KB` | 10 KiB | Default shared encoded-payload budget (not a hard JVM heap limit) |
| `DEFAULT_DISK_CAPACITY_KB` | 100 KB | Maximum disk capacity |
| `DEFAULT_PENDING_OPERATION_CAPACITY` | 1,024 | Maximum queued disk operations; the running operation is additional |

Capacity values are expressed in KiB and converted to bytes by multiplying by 1,024. All three configuration values must be greater than zero. Memory-only caches use `maxMemoryKb`; `maxDiskKb` is not used for disk storage in that mode.

`maxMemoryKb` is a deterministic logical payload-weight budget, not a hard bound on total JVM heap consumption. POJO entries are charged by their `PayloadCodec` encoded payload length, while the resident standalone namespace is charged by its exact encoded snapshot length. This accounting intentionally excludes JVM object headers, references, map and lookup-index nodes, cache bookkeeping, and temporary allocations. Consequently, actual retained heap depends on object shape, sharing between values, and the object layout of the runtime. Applications that need a process-level heap ceiling must size the cache using measurements from their target runtime and workload.

### 2.2 POJO model requirements

- A POJO must be a public, concrete Java class with a public no-argument constructor.
- Clorine uses reflection to read and populate model fields. No serialization interface or custom serializer is required.
- Private and inherited instance fields are supported.
- Static, transient, and synthetic fields are ignored.
- Final instance fields are not supported for restored persisted state; use mutable fields.
- Field names are serialized names. Persisted field names and types must remain compatible with stored payloads. Android applications using R8/ProGuard must preserve persisted model field names, for example:

  ```proguard
  -keepclassmembers class com.example.models.** { <fields>; }
  ```

- Missing payload fields retain values initialized by the no-argument constructor. Unknown payload fields are ignored.
- Null reference field values and null `String[]` elements are not supported. Primitive fields are supported.
- Unsupported field types cause `CacheException`; values are not silently converted.
- Class field and constructor metadata is cached using `ClassValue`.

Example:

```java
public final class User {
    private String name;
    private int age;

    public User() {}
    public User(String name, int age) {
        this.name = name;
        this.age = age;
    }
}

cache.put("user:1", new User("Ada", 37));
User restored = cache.get("user:1", User.class);
```

### 2.3 Supported POJO field types

| Scalar field | Supported one-dimensional array |
|---|---|
| `String` | `String[]` |
| `boolean` / `Boolean` | `boolean[]` |
| `int` / `Integer` | `int[]` |
| `long` / `Long` | `long[]` |
| `float` / `Float` | `float[]` |
| `byte` / `Byte` | `byte[]` |

Arrays are one-dimensional. Null reference fields and null string-array elements are rejected.

### 2.4 Standalone values and maps

Standalone values do not require a wrapper POJO:

```java
cache.put("version", 5);
int version = cache.get("version", Integer.class);

cache.put("enabled", Boolean.TRUE);
Boolean enabled = cache.get("enabled", Boolean.class);

Map<String, Object> settings = new HashMap<>();
settings.put("theme", "dark");
settings.put("retries", 3);
cache.put("settings", settings);
Map<String, Object> restored = cache.get("settings", Map.class);
```

Supported standalone scalar types are `String`, `Boolean`, `Integer`, `Long`, `Float`, `Double`, `Short`, `Byte`, and `Character`. Supported one-dimensional arrays are `byte[]`, `boolean[]`, `int[]`, `long[]`, `float[]`, and `String[]`. `Map<String, Object>` values may contain null, nested string-keyed maps, or supported standalone scalar/array values. Map keys must be non-null strings. Arbitrary POJOs, collections other than maps, multidimensional arrays, and unsupported array types are rejected.

All standalone values and maps share one logical namespace and one root-level `standalone.clor` file. Arrays and maps are defensively copied on `put()` and `get()`. A key cannot simultaneously identify a POJO and a standalone value. To change a key between these categories, remove it and wait for `flushAsync()` before reusing the key. The standalone namespace reserves memory from the shared memory budget before POJO entries are admitted.

### 2.5 Homogeneous typed POJO views

`Cache.typed(Class<T>)` creates a `TypedCache<T>` view over the same underlying cache. The requested type must be a concrete supported POJO model class; standalone value types are not accepted. The view is not an independently owned cache.

Creating the view binds the entire backing cache to the exact runtime model class for the remainder of that cache instance's lifetime. Clorine checks resident values and known model-class associations before publishing the binding. Creation fails with `CacheException` if known POJO values use a different class, or if standalone values or pending standalone namespace transitions are present. After binding, writes through either the typed view or an ordinary `Cache` reference must use that exact class; lookups through the typed view use the bound class.

The POJO entry format is field-based and does not store the original Java class name. Persisted entries that have not yet been loaded are therefore decoded against the typed view's declared model schema when read; they are not verified by comparing a stored class name. Persisted fields are checked using the POJO compatibility rules in §2.2: missing fields retain constructor defaults, unknown fields are ignored, and incompatible field types or invalid model data fail through the normal `CacheException` decoding path.

`TypedCache<T>` exposes `put`, `get`, `getAsync`, `remove`, `clear`, `flushAsync`, and `type`. Its operations delegate to the backing cache. Calling `close()` on the view closes the backing cache itself. The default `Cache.typed(Class<T>)` method is supported by Clorine's native cache implementation; another `Cache` implementation that does not provide this capability reports `CacheException`.

## 3. Cache directory layout

A disk-backed cache uses this directory structure:

```text
<cache-root>/
    standalone.clor
    standalone.clor.patch
    entries/
        <sha256-of-cache-key>.clor
    temporary/
        <temporary-files>
```

`standalone.clor` is the shared standalone namespace snapshot. `standalone.clor.patch` is a temporary undo journal used only while applying an eligible in-place standalone update; it is removed after successful completion or recovery. `entries/` contains one POJO file per cache key. `temporary/` contains temporary files used during replacement writes and journal installation.

POJO filenames are the lowercase hexadecimal SHA-256 digest of the cache key's UTF-8 bytes, followed by `.clor`. The original key is embedded in each POJO file and checked during reads. Raw cache keys are never used as filesystem paths.

Cache keys must be non-null, non-empty, and no longer than 1,024 UTF-8 bytes. Keys are encoded without Unicode normalization.

## 4. POJO entry file format

Each POJO `.clor` file contains the following fields in order:

1. Magic byte.
2. Format version.
3. Cache-key UTF-8 byte length and bytes.
4. Payload byte length.
5. Payload bytes.
6. CRC-32 checksum.

All fixed-width numeric fields use little-endian byte order. Strings use UTF-8.

| Field | Encoding |
|---|---|
| Magic | One byte: `0x43` |
| Format version | Four-byte signed integer: `1` |
| Key length | Four-byte signed little-endian integer |
| Key | UTF-8 bytes, exactly `key length` bytes |
| Payload length | Four-byte signed little-endian integer |
| Payload | Exactly `payload length` bytes |
| Checksum | Four-byte little-endian CRC-32 |

The checksum is CRC-32/ISO-HDLC, compatible with `java.util.zip.CRC32`. It covers all bytes from the magic byte through the final payload byte and excludes the checksum field itself. The exact file size is `1 + 4 + 4 + keyLength + 4 + payloadLength + 4` bytes. Trailing bytes are invalid.

Before constructing a model, the reader validates the magic, version, key and payload lengths, exact physical file size, checksum, and embedded key. Missing, malformed, truncated, checksum-invalid, or unsupported-version files are invalid cache entries and are treated as misses; invalid files are deleted when possible. Genuine filesystem I/O failures are reported as `CacheException`.

POJO writes are performed through a temporary file followed by atomic replacement when supported, with a regular replacement move as fallback. POJO entry writes close/flush the output stream but do not call `FileDescriptor.sync()`. A process interruption before replacement leaves the previous target untouched and may leave an abandoned temporary file, which startup removes. `ATOMIC_MOVE` provides atomic visibility only on filesystems that support it; the regular replacement fallback does not promise atomic replacement. POJO file contents and the parent directory entry are not explicitly synchronized to stable storage.

## 5. Standalone snapshot file format

### 5.1 File envelope

`standalone.clor` contains a 12-byte big-endian header, the encoded map payload, and a four-byte big-endian CRC-32 trailer.

| Field | Size | Encoding |
|---|---:|---|
| Magic | 4 bytes | Big-endian integer `0x434C4F52` (`CLOR`) |
| Format version | 4 bytes | Big-endian integer `1` |
| Payload length | 4 bytes | Big-endian signed integer |
| Payload | Variable | Standalone map encoding |
| Checksum | 4 bytes | Big-endian CRC-32 |

The checksum covers the complete 12-byte header and payload. The exact file size is `12 + payloadLength + 4`. The maximum payload size is 64 MiB. Invalid magic, version, lengths, checksum, or trailing bytes invalidate the snapshot.

### 5.2 Standalone map payload

The payload begins with a four-byte big-endian entry count. Each entry consists of a four-byte big-endian UTF-8 key length, key bytes, and one typed value. Entries are deterministically ordered by key when Clorine encodes a new snapshot. Nested maps use the same encoding recursively.

Type identifiers are fixed:

| ID | Value |
|---:|---|
| 0 | null (map values only) |
| 1 | UTF-8 `String` |
| 2 | `Boolean` |
| 3 | `Integer` |
| 4 | `Long` |
| 5 | `Float` |
| 6 | `Double` |
| 7 | `Short` |
| 8 | `Byte` |
| 9 | `Character` |
| 10 | `byte[]` |
| 11 | `boolean[]` |
| 12 | `int[]` |
| 13 | `long[]` |
| 14 | `float[]` |
| 15 | `String[]` |
| 16 | nested map |

Lengths and counts are four-byte signed big-endian integers. Strings use UTF-8. A null `String[]` element is represented by length `-1`; other negative lengths are invalid. The maximum standalone payload is 64 MiB, an individual string is limited to 16 MiB, each map is limited to 65,536 entries, each array is limited to 1,048,576 elements, and nested map depth is limited to 32. Map keys must be non-empty valid cache keys.

Readers reject unknown type identifiers, duplicate keys, malformed UTF-8, invalid Boolean bytes, invalid lengths, truncated values, excessive nesting, and trailing bytes. Type identifiers and the v1 envelope are part of the persisted format and must not be reassigned or changed incompatibly.

### 5.3 Snapshot replacement

A complete standalone snapshot is written to a temporary file in the cache's temporary directory. Clorine writes the header, payload, and checksum, calls `FileDescriptor.sync()` on the temporary file, and moves it over `standalone.clor` using `ATOMIC_MOVE` with `REPLACE_EXISTING` where supported. If atomic moves are unsupported, it uses a regular replacement move. Removing the final standalone entry deletes `standalone.clor`.

## 6. Hybrid standalone update persistence

Clorine may update an existing top-level standalone value in place rather than reconstructing the complete snapshot. This path preserves the standalone v1 file format.

### 6.1 Eligibility

An in-place patch is eligible only when all of the following conditions hold:

- Disk persistence is enabled.
- The key already exists in the standalone namespace.
- The current standalone snapshot is known to be durable: its current snapshot version equals the highest successfully persisted snapshot version.
- An encoded byte range for the existing top-level value is available.
- The encoded namespace payload is at least 1 MiB.
- The replacement value's encoded bytes have exactly the same length as the existing value's encoded bytes.
- The replacement value's encoded length is no greater than one-eighth of the complete namespace payload length.

If any condition is false, Clorine uses full snapshot reconstruction. New keys, removals, size-changing values, non-durable snapshots, and small namespaces therefore use the full snapshot path.

### 6.2 In-place patch procedure

For an eligible update, Clorine encodes only the replacement value. It uses the indexed byte range of the old top-level value to locate the bytes in the existing payload. Since the encoded lengths are identical, later offsets and the file length do not change.

Before modifying the target, Clorine installs and synchronizes `standalone.clor.patch`. The journal contains:

| Field | Size | Encoding |
|---|---:|---|
| Journal magic | 4 bytes | Big-endian `0x434C504A` (`CLPJ`) |
| Journal version | 4 bytes | Big-endian integer `1` |
| Target file length | 8 bytes | Big-endian signed long |
| Value offset | 4 bytes | Big-endian signed integer, relative to payload start |
| Value length | 4 bytes | Big-endian signed integer |
| Previous file checksum | 4 bytes | Big-endian CRC-32 value |
| Previous encoded value | Variable | Exact previous value bytes |
| Journal checksum | 4 bytes | Big-endian CRC-32 over all preceding journal bytes |

After the journal is installed, Clorine overwrites the value bytes and updates the standalone file checksum. The checksum is adjusted algebraically using the CRC-32 difference between old and new value bytes and the unchanged suffix length; the complete payload is not reread to calculate the new checksum. Clorine synchronizes the modified target file, deletes the journal, and attempts a directory metadata sync. Directory sync is best-effort because opening/synchronizing directories is not portable on all supported platforms.

### 6.3 Interrupted patch recovery

Before reading, writing, or clearing the standalone snapshot, `StandaloneFile` checks for `standalone.clor.patch`. If present, it validates the journal's length, magic, version, metadata, target-file length, and journal CRC-32. If valid and matching, it restores the previous value bytes and previous file checksum, synchronizes the target, and removes the journal. Invalid or mismatched journals produce an I/O failure; Clorine does not silently apply unvalidated journal contents.

The journal is a narrowly scoped undo record for one in-place standalone patch. It is not a general transaction log and is not used for POJO entry files.

### 6.4 Persistence and interruption guarantees

`put()` on a disk-backed cache publishes the in-memory mutation after its disk operation is accepted by the bounded queue; the disk operation may still be pending when `put()` returns. `flushAsync()` is an ordering/completion barrier for previously accepted persistence operations, and `close()` drains accepted workers and active readers. Neither operation is a general stable-storage guarantee for every file and directory entry.

An abrupt process termination during POJO temporary-file preparation leaves the previous entry file untouched; the incomplete or complete-but-uncommitted temporary file is removed during the next `FileStore` initialization. Once the replacement move succeeds, the new entry is visible as a complete validated file on filesystems providing the required atomic-move semantics. The POJO write path does not call `FileDescriptor.sync()` and does not synchronize the `entries/` directory. Consequently, sudden host or power failure may lose a recently completed POJO replacement even when its checksum was valid before shutdown.

A full standalone snapshot synchronizes the temporary file before replacement, then performs an atomic move when supported. It does not explicitly synchronize the cache-root directory after that move. An eligible in-place patch synchronizes the undo journal before modifying the target, synchronizes the patched target before journal retirement, and attempts directory metadata synchronization around journal installation/removal. Directory synchronization is best-effort and platform-dependent. If a valid patch journal is present at startup, recovery restores the previous value bytes and checksum before serving the standalone namespace. An invalid or mismatched journal fails cache initialization/read rather than being silently ignored.

These guarantees cover process interruption and recovery from the persisted protocol states. They do not claim transactional durability against arbitrary filesystem failure, sudden power loss, storage-controller cache loss, or filesystems that do not honor atomic replacement and synchronization semantics.

## 7. Standalone indexing and size accounting

For a full standalone snapshot write, `StandaloneCodec.encodeIndexedMap()` is used when the expected payload is at least 1 MiB; it writes the complete payload and records each top-level value's byte offset and encoded length during the same encoding pass. The index is used to locate eligible in-place update ranges. Smaller full snapshots use `StandaloneCodec.encodeMap()` and do not retain value offsets from that encoding pass. Startup decoding still uses `decodeIndexedMap()` to recover offsets from the exact bytes read from disk.

`StandaloneCodec.decodeIndexedMap()` decodes the logical map and records the corresponding top-level value ranges during the same read pass. Startup therefore obtains the restored map and its offset index from the validated on-disk payload without re-encoding the map or separately parsing the payload for offsets. The index is based on the exact bytes read from disk.

The standalone writer emits the same v1 wire representation while writing primitive values and UTF-8 bytes directly into a growable byte buffer. This does not change the on-disk format.

For both memory-only and disk-backed standalone mutations, Clorine maintains `standaloneMemoryBytes` as the exact encoded payload size. On the calling thread, it computes a mutation's size delta from the affected key/value rather than measuring the complete namespace:

- Updating an existing key adjusts the total by `newValueEncodedSize - oldValueEncodedSize`.
- Inserting a key adds its encoded key/value entry and adds the map-count header when inserting the first entry.
- Removing a key subtracts its encoded key/value entry and resets the total to zero when the namespace becomes empty.

The key is validated and its UTF-8 byte length is measured without allocating encoded key bytes; POJO keys are encoded only when disk persistence needs them, and standalone keys are encoded only for a required POJO-conflict check. New standalone entries reuse the validated key length. For updates, an indexed snapshot's stored value-range length supplies the previous encoded size when available. Immutable scalar standalone values are measured directly without a defensive-copy wrapper; arrays and nested maps use `StandaloneCodec.copyAndMeasureValue()` to validate, defensively copy, and compute the exact v1 encoded size in one recursive traversal. Nested map key lengths are captured in a compact primitive array while preserving deterministic key order. This avoids the previous second traversal of the copied value graph. Namespace mutations normally update the concurrent map in place under the cache state lock. A full-snapshot task lazily pins the current base map only when it wins the queue-coalescing race or a flush boundary freezes it; snapshots superseded before serialization do not allocate copy or undo state. When a later mutation follows a pinned snapshot, Clorine uses an adaptive isolation strategy: if the physical base map contains at most 1,024 entries, the first mutation makes one copy and the snapshot retains the frozen base; larger namespaces retain the live map and record only the first pre-boundary value of each changed key in sparse per-snapshot undo layers, partitioned by key-mutation stripe. Removed keys are temporarily represented by tombstones while a live base map is needed by an undo layer; the final relevant snapshot release retires those tombstones and undo records. Snapshot encoding streams the pinned base plus its undo view without materializing a merged namespace. Deterministic key sorting occurs once on the background writer when a full snapshot is actually encoded. This hybrid keeps the cheaper map-copy path for small namespaces while avoiding an O(N) copy on mutation for large namespaces; it does not change the standalone v1 on-disk format.

## 8. Memory and disk cache behavior

Clorine maintains:

- **L1 memory tier:** POJO instances, subject to memory capacity and approximate CLOCK eviction.
- **Standalone namespace:** a resident in-memory map whose encoded size is reserved from the same memory capacity before POJO entries are admitted.
- **L2 disk tier:** per-key POJO files and the shared standalone snapshot, when disk persistence is enabled.

Memory weight is the serialized payload size used for accounting, not an exact Java heap measurement or a hard process-heap ceiling. POJO entry weights do not include the retained model object's headers, its referenced object/array overhead, the key and lookup-index structures, or other Clorine bookkeeping. The standalone namespace weight is its encoded snapshot size and likewise excludes the in-memory map implementation overhead. The resulting logical budget is stable and portable across supported runtimes, but actual heap consumption can be several times larger for small-object-heavy workloads. To reduce read-side work while the tier is lightly populated, memory hits skip recency updates until used L1 weight reaches at least half of the available memory-tier capacity. Before that threshold, eviction order approximates insertion order. Once activated, recency tracking remains enabled until the tier is cleared; updates are approximate under concurrency. The memory-tier lookup path uses a concurrent lookup index. Disk reads may promote decoded POJOs into L1 if they fit. Memory eviction does not delete the corresponding POJO disk file.

Disk capacity accounts for complete POJO entry files and the standalone snapshot. Disk eviction uses file modification times as approximate recency metadata. Successful disk reads may refresh modification time, with refresh throttling implemented by the file store. Eviction removes disk entries until usage is within the configured limit; active temporary files are not treated as cache entries. Startup reconstructs exact disk-byte accounting and preserves the oldest 128-entry eviction window discovered during the same directory pass, even when startup is already within capacity. That retained window can service the first later capacity overflow without immediately rescanning the directory. If a startup capacity deficit exceeds the bytes represented by the bounded window, Clorine performs a refill scan to collect enough oldest candidates for exact eviction ordering; this keeps index memory bounded rather than retaining metadata for every file. After a refill supplies a larger candidate set, the index trims back to 128 entries and updates its ordering cutoff.

An entry larger than the memory limit is not admitted to L1, but may be persisted if it fits the disk limit. An entry larger than the disk limit may remain in L1 if it fits memory. If it fits neither layer, `put()` fails with `CacheException` without replacing the previous value. There is no time-based expiration.

## 9. Operation semantics

### 9.1 `put(key, value)`

1. Validate the key and supported value type.
2. For standalone values/maps, synchronously validate and defensively copy the value, measure the updated namespace size incrementally, and create a replacement namespace snapshot or select an eligible same-size in-place patch as defined in §6. The replacement value for an eligible in-place patch is encoded on the calling thread. For POJOs, serialize fields using cached reflection metadata.
3. Check memory/disk capacity constraints synchronously before accepting the mutation.
4. When persistence is enabled, submit the disk mutation to its bounded workers: POJO entry work is routed to a serial worker stripe derived from the key; standalone namespace work uses the dedicated standalone worker.
5. Publish the new in-memory state only after the corresponding disk operation has been accepted by the queue.

Standalone input validation, defensive copying, incremental size measurement, and capacity checks are synchronous. POJO serialization also occurs on the calling thread. The standalone namespace is backed by a concurrent map. Mutations update it in place after queue acceptance instead of eagerly copying the complete namespace. A full-snapshot task lazily pins the current base map only when it wins the coalescing race and begins serialization on the dedicated standalone worker. If a later mutation arrives while that base is pinned, namespaces with at most 1,024 physical map entries use one copy-on-write freeze; larger namespaces record sparse first-change undo values per snapshot and key stripe, leaving the live map in place. Snapshot serialization resolves the pinned view from its base map and undo records without building a merged map. Snapshots superseded while queued do not trigger a copy or undo logging. `flushAsync()` freezes the current namespace view at its flush-epoch boundary so later writes cannot alter the snapshot covered by that flush. Whole-cache `clear()` swaps in a fresh namespace while earlier queued snapshots retain their detached generation. An eligible in-place patch encodes only the replacement value on the calling thread. Disk writes do not run on the calling thread. The configured pending-operation limit is shared across all POJO stripes and the standalone worker. If queue capacity rejects an operation, `put()` fails without publishing the replacement state. Failures from accepted asynchronous full-snapshot encoding or disk operations are reported by `flushAsync()`.

Standalone full-snapshot writes are eligible for same-flush-epoch coalescing when a newer coalescible snapshot supersedes a queued snapshot that has not started. Superseding removes the queued predecessor from the worker queue and releases the pending-operation permit it reserved, so coalesced writes do not consume the configured pending-operation limit. In-place patch tasks are not coalesced. A patch is ordered after its predecessor snapshot and applies only to the durable snapshot version on which its offset is based.

### 9.2 `get(key, type)`

1. Validate the key and requested type.
2. Resolve standalone values/maps from the in-memory standalone namespace and return defensive copies.
3. For POJOs, check L1. A hit updates recency metadata and validates the entry token before returning.
4. On an L1 miss, coordinate with earlier pending disk operations affecting the key.
5. Read and validate the POJO `.clor` file.
6. Construct `type` using its public no-argument constructor and decode fields using cached metadata.
7. Promote the decoded object into L1 if it fits, then return it.

Return `null` when the key does not exist or its invalid file is discarded. Do not return partially deserialized objects. A key must consistently be used with the same model class.

### 9.3 `getAsync(key, type)`

POJO disk access and deserialization run on a Clorine worker thread. Concurrent requests for the same key, model type, and cache-visible key/clear version may share one queued or running physical L2 read. Those callers receive the same loaded model instance, including when the value is too large to be promoted into L1. Each caller receives an independently cancellable `Future`; cancelling one waiter does not cancel the physical read while other waiters remain. When the final waiter cancels, Clorine attempts to cancel the physical task subject to normal executor cancellation semantics. Requests for a different model type or a newer key/clear version are not coalesced. Standalone values are returned through an already-completed future because they are held in the in-memory namespace.

### 9.4 `remove(key)`

Remove the key from L1 immediately and queue the corresponding disk removal. For a non-final standalone key, Clorine constructs and persists a complete replacement standalone snapshot without that key. Removing the final standalone key deletes `standalone.clor`. POJO removal deletes that key's individual `.clor` file. Queue ordering prevents an earlier queued write from recreating a removed value after the removal operation completes.

### 9.5 `clear()`

Clear in-memory entries and queue deletion of the POJO entry files and standalone snapshot. The clear operation is an ordering barrier: earlier queued writes must not recreate entries after clear completes. Writes submitted after clear remain eligible for storage.

### 9.6 `flushAsync()`

Returns a `Future<Void>` that completes after disk operations submitted before the call have finished on every POJO stripe that has been used and on the standalone worker when it has been used. It establishes a barrier in each participating worker queue and begins a new standalone write-coalescing epoch. Failures from earlier accepted POJO and standalone disk operations are reported through the future. Completion means the operations have completed and are visible to the operating system and to a reopened cache on the same machine; it is not a universal guarantee against power loss or operating-system crash.

### 9.7 `close()`

Stops accepting new operations, finishes queued work on every POJO stripe and the standalone worker, and releases executor resources. It may block and should not be called on the Android main thread while disk work is pending. Closing does not delete cache files.

## 10. Concurrency, ordering and consistency

All public cache methods are designed for concurrent use within one `Cache` instance in one process.

- Cache-visible L1 and standalone namespace accounting are coordinated by the cache state monitor and the memory tier's concurrency mechanisms. A fixed set of 64 mutation-lock stripes coordinates per-key state transitions. The stripe is selected from a mixed cache-key hash; independent keys may occasionally share a stripe, but the same key always selects the same stripe.
- Disk-only POJO puts that cannot be admitted to L1 use the lifecycle read lock and their key mutation stripe to validate and publish `KeyState`, accept the ordered disk task, and publish the key version without entering the global cache state monitor. POJO write completions and other per-key disk-state callbacks use the same key stripe. This avoids coupling unrelated disk-only writers through the cache monitor while preserving same-key state publication.
- Operations that also mutate shared L1 or standalone structures take the cache state monitor before the key mutation stripe. The lock order is lifecycle read lock, cache state monitor (when required), then one key mutation stripe. Clear and close take the lifecycle write lock before the cache state monitor, preventing accepted key mutations from crossing those lifecycle boundaries. Clear completion also takes the lifecycle write lock before reconciling tracked key state.
- The disk coordinator uses a small automatically sized set of single-thread POJO worker stripes plus a separate single-thread standalone persistence worker. A key always maps to the same POJO worker stripe, preserving FIFO ordering among that key's reads, writes, and deletes; different keys can prepare and read concurrently. The number of POJO worker stripes is capped at two, and worker threads are created lazily. Their shared pending-operation limit preserves the configured aggregate backpressure bound. Mutation-lock stripes and disk-worker stripes are separate coordination mechanisms.
- Exact disk-byte accounting is serialized by the file store's accounting monitor. Capacity eviction and cache-wide destructive operations use the global disk write barrier. Standalone same-length in-place patches skip capacity accounting entirely; full standalone writes and standalone-file deletion first attempt an atomic accounting update under the accounting monitor and acquire the global write barrier only when the projected total exceeds the configured disk limit and POJO eviction is required. This keeps ordinary standalone writes from unnecessarily blocking unrelated POJO L2 readers and commits.
- Operations affecting the same key preserve submission order.
- Standalone namespace membership is held in a `ConcurrentHashMap`; reads and transition checks are lock-free. Standalone mutations and snapshot-version updates are serialized by the cache state monitor and the affected key mutation stripe.
- Full-snapshot serialization uses lazy base-map pinning with adaptive isolation. For a pinned base containing at most 1,024 physical entries, the first later mutation makes one copy and freezes that base. Larger pinned bases use sparse per-snapshot undo layers partitioned by the same 64 key-mutation stripes; only the first pre-boundary value for a changed key is recorded. A separate live-base layer list lets later mutations bypass already-frozen snapshot layers. Snapshot views stream their base-map keys and resolve undo values without materializing a merged map. Removed keys remain tombstoned only while a live base map needs them; the last relevant snapshot release removes them. Memory-only writes, in-place patches, and queued snapshots superseded before serialization do not create snapshot isolation state.
- Standalone keys are sorted once by the background snapshot writer rather than maintaining sorted insertion order on each caller-thread mutation.
- Reads coordinate with pending writes, removals, clears, and eviction to avoid returning stale values.
- Standalone snapshot coalescing is limited to queued, not-yet-started, coalescible full snapshots within the same flush epoch. Flush barriers cover every used POJO worker stripe and the standalone worker. They are inserted under the cache state monitor; per-worker FIFO order determines which already-accepted operations precede each barrier. Whole-cache clear takes the lifecycle write lock, parks every POJO worker stripe and the standalone worker after earlier work, performs the clear only after all participants arrive, and releases them after cache-visible disk-state reconciliation; key mutations submitted after clear cannot cross the lifecycle boundary or overtake it.
- Multiple processes or independent `Cache` instances sharing one directory are not supported.

## 11. Durability and recovery

Standalone full-snapshot writes synchronize the temporary file before replacement. Eligible in-place patches synchronize the undo journal before modifying the target, synchronize the patched target, and use the journal to restore the old value and checksum if an interrupted patch is detected. POJO entry writes do not call `FileDescriptor.sync()`.

Directory metadata synchronization for journal installation/removal is best-effort and may be unavailable on some platforms. Atomic file replacement is used where supported and falls back to a regular replacement move otherwise.

Clorine does not provide a general database transaction or cross-process durability protocol. `flushAsync()` is an operation-ordering and completion barrier, not a promise that every filesystem and storage device has committed all metadata against sudden power loss. POJO file corruption is detected by file validation and treated as a cache miss. An interrupted standalone in-place patch is handled through the validated undo journal. On startup, Clorine creates the required directories, recovers a pending standalone patch before reading the snapshot, reads and validates the standalone snapshot, and initializes disk usage from the existing entry files and standalone file. It does not eagerly deserialize every POJO entry.

## 12. Limits and errors

| Item | Maximum |
|---|---:|
| Cache key UTF-8 length | 1,024 bytes |
| POJO payload size | 64 MiB |
| Standalone payload size | 64 MiB |
| POJO model fields | 4,096 |
| Individual serialized string | 16 MiB |
| Standalone map entries | 65,536 per map |
| Standalone array elements | 1,048,576 |
| Standalone nested map depth | 32 |

Implementations validate lengths and counts before allocation and check arithmetic for overflow.

`CacheException` is the library's unchecked exception for invalid operations, unsupported values, serialization/deserialization failures, model-construction failures, capacity violations, queue rejection, and unrecoverable I/O failures.

The following are treated as cache misses rather than application-fatal conditions: missing keys, missing or evicted files, and invalid/corrupt POJO entry files that can be discarded. Invalid standalone snapshots or invalid/mismatched patch journals prevent safe standalone recovery and are reported as initialization or I/O failures rather than silently returning untrusted data. Asynchronous disk-operation failures are observable through `flushAsync()`.
