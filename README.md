
<h1 align="center">
  <br>
  <a href="http://www.amitmerchant.com/electron-markdownify"><img src="https://energyeducation.ca/wiki/images/2/25/Cl.png" alt="Markdownify" width="250"></a>
  <br>
  Clorine
  <br>
</h1>

<h4 align="center"> Fastest LRU In-memory & on-disk caching library for java apps.</h4>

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

<img src="/banner.png" alt="Markdownify" width="1000">

Clorine is a simple and easy to use caching library for java. It uses LRU (Least recently used) algorithim for saving and deleting cache. This library facilates In-memory cache along with disk cache. Means that your cache is actually sotred on the disk but a another in-memory cache is also created when you use that cache frequently to save time.

## 🎯 Key Features

- **Two-tier POJO caching:** Keep frequently accessed objects in memory and persist entries to disk.
- **Standalone values:** Store supported scalars directly, without creating a model class.
- **Map support:** Store nested <code>Map&lt;String, Object&gt;</code> data in one global <code>standalone.clor</code> snapshot.
- **LRU eviction:** Bound memory and disk usage with approximate least-recently-used eviction.
- **Memory-only mode:** Create a cache without disk files or a background disk worker.
- **Thread-safe API:** Coordinate concurrent cache operations and ordered disk mutations.

## 💉Implimentation 
[![](https://jitpack.io/v/ErrorxCode/Clorine.svg)](https://jitpack.io/#Clorabase/Clorine)
### Gradle :-
Add it in your root build.gradle at the end of repositories:

```groovy
	allprojects {
		repositories {
			...
			maven { url 'https://jitpack.io' }
		}
	}
```

**Step 2.**  Add the dependency

```groovy
	dependencies {
	        implementation 'com.github.ErrorxCode:Clorine:Tag'
	}
```

### Maven :-
**Step 1**. Add to project level file
```xml
	<repositories>
		<repository>
		    <id>jitpack.io</id>
		    <url>https://jitpack.io</url>
		</repository>
	</repositories>
```

**Step 2.**  Add the dependency

```xml
	<dependency>
	    <groupId>com.github.Clorabase</groupId>
	    <artifactId>Clorine</artifactId>
	    <version>Tag</version>
	</dependency>
```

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


## 🆘 Support

- [Report a bug](https://github.com/Clorabase/Clorine/issues)
- [Ask a question or start a discussion](https://github.com/Clorabase/Clorine/discussions)
- Give the repository a ⭐ if Clorine is useful to you.

## You may also like...

- [CloremDB](https://github.com/Clorabase/CloremDB) — Fastest Write-Heavy Local NoSQL database
- [ClorographDB](https://github.com/ErrorxCode/ClorographDB) — Fastest Read-Heavy Local NoSQL Document database
