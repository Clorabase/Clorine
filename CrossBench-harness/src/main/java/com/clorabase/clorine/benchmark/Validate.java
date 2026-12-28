package com.clorabase.clorine.benchmark;

import org.ehcache.Cache;
import org.ehcache.PersistentCacheManager;
import org.ehcache.config.builders.CacheConfigurationBuilder;
import org.ehcache.config.builders.CacheManagerBuilder;
import org.ehcache.config.builders.ResourcePoolsBuilder;
import org.ehcache.config.units.EntryUnit;
import org.ehcache.config.units.MemoryUnit;
import org.ehcache.core.internal.statistics.DefaultStatisticsService;
import org.ehcache.core.spi.service.StatisticsService;
import org.ehcache.core.statistics.CacheStatistics;
import org.ehcache.core.statistics.TierStatistics;

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Map;

/** Validates that the benchmark fixtures hit the intended tiers. */
public final class Validate {
    private static final int KEY_COUNT = 2048;
    private static final long DISK_CAPACITY_KB = 512L * 1024L;

    public static void main(String[] args) throws Exception {
        Path root = Files.createTempDirectory("ehcache-validate-");
        TrackingExecutionService execution = new TrackingExecutionService();
        StatisticsService stats = new DefaultStatisticsService();
        PersistentCacheManager manager = CacheManagerBuilder.newCacheManagerBuilder()
                .using(execution)
                .using(stats)
                .with(CacheManagerBuilder.persistence(root.toFile()))
                .build(true);

        Cache<String, BenchmarkRecord> disk = manager.createCache("disk",
                CacheConfigurationBuilder.newCacheConfigurationBuilder(String.class, BenchmarkRecord.class,
                        ResourcePoolsBuilder.newResourcePoolsBuilder().disk(DISK_CAPACITY_KB, MemoryUnit.KB, true))
                        .withDefaultKeySerializer()
                        .withDefaultValueSerializer()
                        .build());
        Cache<String, BenchmarkRecord> memory = manager.createCache("memory",
                CacheConfigurationBuilder.newCacheConfigurationBuilder(String.class, BenchmarkRecord.class,
                        ResourcePoolsBuilder.newResourcePoolsBuilder().heap(KEY_COUNT, EntryUnit.ENTRIES))
                        .build());
        Cache<String, BenchmarkRecord> mix = manager.createCache("mix",
                CacheConfigurationBuilder.newCacheConfigurationBuilder(String.class, BenchmarkRecord.class,
                        ResourcePoolsBuilder.newResourcePoolsBuilder()
                                .heap(KEY_COUNT, EntryUnit.ENTRIES)
                                .disk(DISK_CAPACITY_KB, MemoryUnit.KB, true))
                        .withDefaultKeySerializer()
                        .withDefaultValueSerializer()
                        .build());

        BenchmarkRecord record = new BenchmarkRecord(42L, 1024);
        for (int i = 0; i < KEY_COUNT; i++) {
            disk.put("disk:" + i, record);
            memory.put("memory:" + i, record);
            mix.put("mix:" + i, record);
        }
        execution.drain();

        long dataBytes = 0, fileCount = 0;
        try (var walk = Files.walk(root)) {
            for (Path f : walk.filter(x -> x.getFileName().toString().endsWith(".data")).toList()) {
                dataBytes += Files.size(f);
                fileCount++;
            }
        }
        System.out.println("data files: " + fileCount + ", total bytes: " + dataBytes);

        for (int i = 0; i < KEY_COUNT; i++) {
            disk.get("disk:" + i);
            memory.get("memory:" + i);
            mix.get("mix:" + i);
        }

        for (String alias : new String[] {"disk", "memory", "mix"}) {
            CacheStatistics cacheStats = stats.getCacheStatistics(alias);
            System.out.println("== " + alias + " ==");
            System.out.printf("  cache hits=%d misses=%d gets=%d puts=%d%n",
                    cacheStats.getCacheHits(), cacheStats.getCacheMisses(),
                    cacheStats.getCacheGets(), cacheStats.getCachePuts());
            for (Map.Entry<String, TierStatistics> entry : cacheStats.getTierStatistics().entrySet()) {
                TierStatistics tier = entry.getValue();
                System.out.printf("  tier=%s hits=%d misses=%d mappings=%d allocated=%d%n",
                        entry.getKey(), tier.getHits(), tier.getMisses(), tier.getMappings(), tier.getAllocatedByteSize());
            }
        }

        // Timing sanity: 2M gets against mix (heap hit) vs disk (disk hit).
        long start = System.nanoTime();
        BenchmarkRecord sink = null;
        for (int i = 0; i < 2_000_000; i++) sink = mix.get("mix:" + (i & 2047));
        long mixNanos = System.nanoTime() - start;
        start = System.nanoTime();
        for (int i = 0; i < 20_000; i++) sink = disk.get("disk:" + (i & 2047));
        long diskNanos = System.nanoTime() - start;
        System.out.printf("mix: 2M gets in %.1f ms (%.0f ns/get)%n", mixNanos / 1e6, mixNanos / 2e6);
        System.out.printf("disk: 20k gets in %.1f ms (%.0f ns/get)%n", diskNanos / 1e6, diskNanos / 2e4);
        if (sink == null) System.out.println("null sink");

        manager.close();
        execution.stop();
        Files.walkFileTree(root, new SimpleFileVisitor<Path>() {
            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                Files.delete(file);
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult postVisitDirectory(Path dir, IOException error) throws IOException {
                Files.delete(dir);
                return FileVisitResult.CONTINUE;
            }
        });
    }
}
