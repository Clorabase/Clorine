# Clorine Specification

**Version:** 2.0  
**First authored:** 17 November 2026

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
    void remove(String key);
    void clear();
    Future<Void> flushAsync();
    void close();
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
| `DEFAULT_MEMORY_CAPACITY_KB` | 10 KB | Maximum shared memory capacity |
| `DEFAULT_DISK_CAPACITY_KB` | 100 KB | Maximum disk capacity |
| `DEFAULT_PENDING_OPERATION_CAPACITY` | 1,024 | Maximum queued disk operations; the running operation is additional |

Capacity values are expressed in KiB and converted to bytes by multiplying by 1,024. All three configuration values must be greater than zero. Memory-only caches use `maxMemoryKb`; `maxDiskKb` is not used for disk storage in that mode.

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

POJO writes are performed through a temporary file followed by atomic replacement when supported, with a regular replacement move as fallback. POJO entry writes close/flush the output stream but do not call `FileDescriptor.sync()`.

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

## 7. Standalone indexing and size accounting

`StandaloneCodec.encodeIndexedMap()` writes a complete standalone payload and records each top-level value's byte offset and encoded length during the same encoding pass. The index is used to locate eligible in-place update ranges.

`StandaloneCodec.decodeIndexedMap()` decodes the logical map and records the corresponding top-level value ranges during the same read pass. Startup therefore obtains the restored map and its offset index from the validated on-disk payload without re-encoding the map or separately parsing the payload for offsets. The index is based on the exact bytes read from disk.

The standalone writer emits the same v1 wire representation while writing primitive values and UTF-8 bytes directly into a growable byte buffer. This does not change the on-disk format.

For memory-only mutations, Clorine maintains `standaloneMemoryBytes` as the exact encoded payload size. It computes a mutation's size delta from the affected key/value rather than measuring the complete namespace:

- Updating an existing key adjusts the total by `newValueEncodedSize - oldValueEncodedSize`.
- Inserting a key adds its encoded key/value entry and adds the map-count header when inserting the first entry.
- Removing a key subtracts its encoded key/value entry and resets the total to zero when the namespace becomes empty.

The key is validated and its UTF-8 byte length is measured in one pass. Nested map sizing validates and measures each nested key in one pass. The immutable-by-convention namespace snapshot is still copied when publishing a mutation; incremental accounting makes the size calculation independent of the number of existing top-level entries, not the entire mutation O(1).

## 8. Memory and disk cache behavior

Clorine maintains:

- **L1 memory tier:** POJO instances, subject to memory capacity and approximate LRU eviction.
- **Standalone namespace:** a resident in-memory map whose encoded size is reserved from the same memory capacity before POJO entries are admitted.
- **L2 disk tier:** per-key POJO files and the shared standalone snapshot, when disk persistence is enabled.

Memory weight is the serialized payload size used for accounting, not an exact Java heap measurement. A successful memory hit updates the entry's recency metadata. The memory-tier lookup path uses a concurrent lookup index; recency updates are approximate under concurrency. Disk reads may promote decoded POJOs into L1 if they fit. Memory eviction does not delete the corresponding POJO disk file.

Disk capacity accounts for complete POJO entry files and the standalone snapshot. Disk eviction uses file modification times as approximate recency metadata. Successful disk reads may refresh modification time, with refresh throttling implemented by the file store. Eviction removes disk entries until usage is within the configured limit; active temporary files are not treated as cache entries.

An entry larger than the memory limit is not admitted to L1, but may be persisted if it fits the disk limit. An entry larger than the disk limit may remain in L1 if it fits memory. If it fits neither layer, `put()` fails with `CacheException` without replacing the previous value. There is no time-based expiration.

## 9. Operation semantics

### 9.1 `put(key, value)`

1. Validate the key and supported value type.
2. For standalone values/maps, defensively copy the value and create a replacement namespace snapshot, or select an eligible same-size in-place patch as defined in §6. For POJOs, serialize fields using cached reflection metadata.
3. Check memory/disk capacity constraints.
4. When persistence is enabled, submit the disk mutation to the bounded, ordered disk executor.
5. Publish the new in-memory state only after the corresponding disk operation has been accepted by the queue.

Validation and serialization failures are synchronous. Disk writes do not run on the calling thread. If the bounded queue rejects an operation, `put()` fails without publishing the replacement state. An accepted asynchronous disk failure is reported by `flushAsync()`.

Standalone full-snapshot writes are eligible for same-flush-epoch coalescing when a newer coalescible snapshot supersedes a queued snapshot that has not started. In-place patch tasks are not coalesced. A patch is ordered after its predecessor snapshot and applies only to the durable snapshot version on which its offset is based.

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

POJO disk access and deserialization run on a Clorine worker thread. Standalone values are returned through an already-completed future because they are held in the in-memory namespace.

### 9.4 `remove(key)`

Remove the key from L1 immediately and queue the corresponding disk removal. For a non-final standalone key, Clorine constructs and persists a complete replacement standalone snapshot without that key. Removing the final standalone key deletes `standalone.clor`. POJO removal deletes that key's individual `.clor` file. Queue ordering prevents an earlier queued write from recreating a removed value after the removal operation completes.

### 9.5 `clear()`

Clear in-memory entries and queue deletion of the POJO entry files and standalone snapshot. The clear operation is an ordering barrier: earlier queued writes must not recreate entries after clear completes. Writes submitted after clear remain eligible for storage.

### 9.6 `flushAsync()`

Returns a `Future<Void>` that completes after disk operations submitted before the call have finished. It establishes a queue barrier and begins a new standalone write-coalescing epoch. Failures from earlier accepted disk operations are reported through the future. Completion means the operations have completed and are visible to the operating system and to a reopened cache on the same machine; it is not a universal guarantee against power loss or operating-system crash.

### 9.7 `close()`

Stops accepting new operations, finishes queued disk work, and releases executor resources. It may block and should not be called on the Android main thread while disk work is pending. Closing does not delete cache files.

## 10. Concurrency, ordering and consistency

All public cache methods are designed for concurrent use within one `Cache` instance in one process.

- Cache-visible state and capacity accounting are coordinated by the cache state lock and the memory tier's concurrency mechanisms.
- The disk coordinator uses a single-thread ordered executor with a bounded pending-operation queue.
- Operations affecting the same key preserve submission order.
- Standalone namespace mutations use immutable-by-convention snapshots and version checks to avoid publishing a replacement based on stale state.
- Standalone snapshot encoding and removal reconstruction are performed outside the global cache-state lock where the optimistic versioning protocol permits it.
- Reads coordinate with pending writes, removals, clears, and eviction to avoid returning stale values.
- Standalone snapshot coalescing is limited to queued, not-yet-started, coalescible full snapshots within the same flush epoch. Flush and whole-cache clear operations form ordering boundaries.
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
