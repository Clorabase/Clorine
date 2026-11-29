
<h1 align="center">
  <br>
  <a href="http://www.amitmerchant.com/electron-markdownify"><img src="https://energyeducation.ca/wiki/images/2/25/Cl.png" alt="Markdownify" width="250"></a>
  <br>
  Clorine
  <br>
</h1>

<h4 align="center">A child's play LRU In-memory & disk caching library for java apps.</h4>

<p align="center">
  <img src="https://img.shields.io/badge/Version-1.0-green?style=for-the-badge">
  <img src="https://img.shields.io/github/license/ErrorxCode/Clorine?style=for-the-badge">
  <img src="https://img.shields.io/github/stars/ErrorxCode/Clorine?style=for-the-badge">
  <img src="https://img.shields.io/github/issues/ErrorxCode/Clorine?color=red&style=for-the-badge">
  <img src="https://img.shields.io/github/forks/ErrorxCode/Clorine?color=teal&style=for-the-badge">
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Author-Rahil--Khan-cyan?style=flat-square">
  <img src="https://img.shields.io/badge/Open%20Source-Yes-cyan?style=flat-square">
  <img src="https://img.shields.io/badge/Written%20In-Java-cyan?style=flat-square">
</p>

<p align="center">
  <a href="#key-features">Key Features</a> •
  <a href="#quick-start">Quick Start</a> •
  <a href="#documentation">Documentation</a> •
  <a href="#building-from-source">Build from Source</a>
</p>

<img src="https://i.pinimg.com/originals/65/47/b7/6547b7cebfd77d52070ec6a0319bac84.png" alt="Markdownify" width="1000">

Clorine is a simple and easy to use caching library for java. It uses LRU (Least recently used) algorithim for saving and deleting cache. This library facilates In-memory cache along with disk cache. Means that your cache is actually sotred on the disk but a another in-memory cache is also created when you use that cache frequently to save time.

## 🎯 Key Features

- **Two-tier POJO caching:** Keep frequently accessed objects in memory and persist entries to disk.
- **Standalone values:** Store supported scalars directly, without creating a model class.
- **Map support:** Store nested <code>Map&lt;String, Object&gt;</code> data in one global <code>standalone.clor</code> snapshot.
- **LRU eviction:** Bound memory and disk usage with approximate least-recently-used eviction.
- **Memory-only mode:** Create a cache without disk files or a background disk worker.
- **Thread-safe API:** Coordinate concurrent cache operations and ordered disk mutations.

## ⚡ Quick Start

Clorine requires **Java 21 or newer**.

### 1. Create a cache

~~~java
import com.clorabase.clorine.Cache;
import com.clorabase.clorine.CacheConfig;
import com.clorabase.clorine.Clorine;

import java.io.File;

CacheConfig config = new CacheConfig(
    10 * 1024L,   // 10 MiB memory
    100 * 1024L   // 100 MiB disk
);

Cache cache = Clorine.create(new File("cache-data"), config);
~~~

> The default configuration is 10 KiB memory and 100 KiB disk. Set capacities explicitly when you need larger limits.

### 2. Store standalone values

~~~java
cache.put("version", 5);
cache.put("enabled", true);
cache.put("name", "Clorine");

Integer version = cache.get("version", Integer.class);
Boolean enabled = cache.get("enabled", Boolean.class);
String name = cache.get("name", String.class);
~~~

### 3. Store a map

~~~java
Map<String, Object> settings = new HashMap<>();
settings.put("theme", "dark");
settings.put("retryCount", 3);
settings.put("notifications", true);

cache.put("settings", settings);

@SuppressWarnings("unchecked")
Map<String, Object> restored =
    (Map<String, Object>) cache.get("settings", Map.class);
~~~

### 4. Store a POJO

~~~java
cache.put("user:42", new User("Rahil", 22));

User user = cache.get("user:42", User.class);
~~~

POJO classes need a public no-argument constructor and supported persisted field types.

### 5. Flush and close

Disk mutations are queued. Wait for pending operations when completion matters:

~~~java
cache.flushAsync().get();
cache.close();
~~~

For the full A-to-Z tutorial, see **[Quick Start](https://github.com/Clorabase/Clorine/wiki/Quick-Start)**.

## 📚 Documentation

The [Clorine Wiki](https://github.com/Clorabase/Clorine/wiki) contains the full documentation:

| Page | Description |
|---|---|
| [Quick Start](https://github.com/Clorabase/Clorine/wiki/Quick-Start) | Complete setup and first-cache tutorial |
| [Caching](https://github.com/Clorabase/Clorine/wiki/Caching) | Store/retrieve data and understand the storage pipeline |
| [Eviction](https://github.com/Clorabase/Clorine/wiki/Eviction) | Memory/disk capacity, LRU eviction, removal, and clearing |
| [Supported Datatypes](https://github.com/Clorabase/Clorine/wiki/Supported-Datatypes) | Supported POJO fields, standalone values, arrays, and maps |
| [FAQs](https://github.com/Clorabase/Clorine/wiki/FAQs) | Common questions and troubleshooting |

## 🛠️ Building from Source

The library is maintained in the <code>:Clorine</code> Gradle module and targets Java 21.

To build it from a checkout of this repository:

~~~bash
./gradlew :Clorine:build
~~~

To use the source module in another Gradle build, add the module to that build's project settings and depend on it:

~~~kotlin
dependencies {
    implementation(project(":Clorine"))
}
~~~

The current module build does not declare Maven-publishing coordinates. The JitPack coordinates shown in older versions of this README refer to the previous project layout/API and should not be assumed to work with the current module.

## 🆘 Support

- [Report a bug](https://github.com/Clorabase/Clorine/issues)
- [Ask a question or start a discussion](https://github.com/Clorabase/Clorine/discussions)
- Give the repository a ⭐ if Clorine is useful to you.

## You may also like...

- [CloremDB](https://github.com/Clorabase/CloremDB) — A Realm-like embedded database.
- [ClorographDB](https://github.com/ErrorxCode/ClorographDB) — Clorabase offline graph database.

## Powered by 💓

#### [Clorabase](https://github.com/clorabase)

> An account-less backend for Android.
