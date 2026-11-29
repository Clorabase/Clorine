package com.clorabase.clorine;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.*;

class StandaloneValueTest {
    @TempDir
    Path temporaryRoot;

    @Test
    void persistsSupportedScalarsArraysAndAsyncReads() throws Exception {
        File directory = temporaryRoot.resolve("standalone-values").toFile();
        Cache cache = Clorine.create(directory);
        cache.put("version", 5);
        cache.put("enabled", Boolean.TRUE);
        cache.put("name", "Clorine");
        cache.put("ratio", 1.25d);
        cache.put("count", 7L);
        cache.put("fraction", 2.5f);
        cache.put("short", (short) 7);
        cache.put("byte", (byte) 2);
        cache.put("letter", 'C');
        cache.put("ids", new int[]{3, 5, 8});
        cache.put("labels", new String[]{"alpha", null, "gamma"});
        cache.flushAsync().get();
        assertTrue(new File(directory, "standalone.clor").isFile());
        assertEquals(0, new File(directory, "entries").list().length);
        cache.close();

        Cache reopened = Clorine.create(directory);
        assertEquals(Integer.valueOf(5), reopened.get("version", Integer.class));
        assertEquals(Boolean.TRUE, reopened.get("enabled", Boolean.class));
        assertEquals("Clorine", reopened.get("name", String.class));
        assertEquals(Double.valueOf(1.25d), reopened.get("ratio", Double.class));
        assertEquals(Long.valueOf(7L), reopened.get("count", Long.class));
        assertEquals(Float.valueOf(2.5f), reopened.get("fraction", Float.class));
        assertEquals(Short.valueOf((short) 7), reopened.get("short", Short.class));
        assertEquals(Byte.valueOf((byte) 2), reopened.get("byte", Byte.class));
        assertEquals(Character.valueOf('C'), reopened.get("letter", Character.class));
        assertArrayEquals(new int[]{3, 5, 8}, reopened.get("ids", int[].class));
        assertArrayEquals(new String[]{"alpha", null, "gamma"}, reopened.get("labels", String[].class));
        Future<Integer> asyncVersion = reopened.getAsync("version", Integer.class);
        assertEquals(Integer.valueOf(5), asyncVersion.get());
        assertNull(reopened.get("missing", Integer.class));
        assertThrows(CacheException.class, () -> reopened.get("version", String.class));
        reopened.close();
    }

    @Test
    void persistsNestedMapsAndReturnsDefensiveCopies() throws Exception {
        File directory = temporaryRoot.resolve("standalone-maps").toFile();
        Cache cache = Clorine.create(directory);
        Map<String, Object> settings = new HashMap<String, Object>();
        settings.put("retries", 4);
        settings.put("debug", Boolean.FALSE);
        settings.put("label", "primary");
        settings.put("nullable", null);
        settings.put("values", new int[]{1, 2, 3});
        Map<String, Object> network = new HashMap<String, Object>();
        network.put("timeout", 250L);
        settings.put("network", network);
        cache.put("settings", settings);

        settings.put("retries", 99);
        ((int[]) settings.get("values"))[0] = 99;
        Map<?, ?> firstRead = cache.get("settings", Map.class);
        assertEquals(4, firstRead.get("retries"));
        assertEquals(Boolean.FALSE, firstRead.get("debug"));
        assertNull(firstRead.get("nullable"));
        assertEquals(250L, ((Map<?, ?>) firstRead.get("network")).get("timeout"));
        assertArrayEquals(new int[]{1, 2, 3}, (int[]) firstRead.get("values"));

        ((Map) firstRead).put("retries", 100);
        ((int[]) firstRead.get("values"))[0] = 100;
        cache.flushAsync().get();
        cache.close();

        Cache reopened = Clorine.create(directory);
        Map<?, ?> restored = reopened.get("settings", Map.class);
        assertEquals(4, restored.get("retries"));
        assertArrayEquals(new int[]{1, 2, 3}, (int[]) restored.get("values"));
        assertThrows(CacheException.class, () -> reopened.get("settings", Integer.class));
        reopened.close();
    }

    @Test
    void removeClearAndMemoryOnlyModeWorkForStandaloneValues() throws Exception {
        File directory = temporaryRoot.resolve("standalone-remove-clear").toFile();
        Cache cache = Clorine.create(directory);
        cache.put("one", 1);
        cache.put("two", 2);
        cache.remove("one");
        assertNull(cache.get("one", Integer.class));
        assertEquals(Integer.valueOf(2), cache.get("two", Integer.class));
        cache.flushAsync().get();
        cache.clear();
        cache.flushAsync().get();
        assertNull(cache.get("two", Integer.class));
        assertFalse(new File(directory, "standalone.clor").exists());
        cache.close();

        Cache memoryOnly = Clorine.createMemoryOnly();
        memoryOnly.put("flag", true);
        assertEquals(Boolean.TRUE, memoryOnly.get("flag", Boolean.class));
        memoryOnly.remove("flag");
        assertNull(memoryOnly.get("flag", Boolean.class));
        memoryOnly.close();
    }

    @Test
    void standaloneAndPojoKeysCannotSilentlyShareStorage() throws Exception {
        File directory = temporaryRoot.resolve("standalone-type-conflict").toFile();
        Cache cache = Clorine.create(directory);
        cache.put("same", 12);
        assertThrows(CacheException.class, () -> cache.put("same", new Sample("no")));
        assertThrows(CacheException.class, () -> cache.get("same", Sample.class));
        cache.remove("same");
        cache.flushAsync().get();
        cache.put("same", new Sample("pojo"));
        assertEquals("pojo", cache.get("same", Sample.class).value);
        assertThrows(CacheException.class, () -> cache.put("same", 13));
        cache.remove("same");
        cache.flushAsync().get();
        cache.put("same", 13);
        assertEquals(Integer.valueOf(13), cache.get("same", Integer.class));
        cache.close();
    }

    @Test
    void standaloneDataAndPojoL1ShareTheConfiguredMemoryBudget() {
        Cache cache = Clorine.createMemoryOnly(new CacheConfig(1, 1));
        cache.put("pojo", new Sample(repeat('p', 500)));
        Map<String, Object> settings = new HashMap<String, Object>();
        settings.put("payload", repeat('m', 600));
        cache.put("settings", settings);
        assertNull(cache.get("pojo", Sample.class));
        assertThrows(CacheException.class,
                () -> cache.put("another", new Sample(repeat('x', 500))));
        cache.remove("settings");
        cache.put("another", new Sample(repeat('x', 500)));
        assertNotNull(cache.get("another", Sample.class));
        cache.close();
    }

    @Test
    void rejectsUnsupportedMapValuesAndNonStringKeys() {
        Cache cache = Clorine.createMemoryOnly();
        Map<String, Object> unsupported = new HashMap<String, Object>();
        unsupported.put("object", new Object());
        assertThrows(CacheException.class, () -> cache.put("unsupported", unsupported));

        Map raw = new HashMap();
        raw.put(1, "not a string key");
        assertThrows(CacheException.class, () -> cache.put("bad-keys", raw));
        cache.close();
    }

    public static final class Sample {
        public String value;
        public Sample() { }
        Sample(String value) { this.value = value; }
    }

    private static String repeat(char value, int count) {
        char[] characters = new char[count];
        java.util.Arrays.fill(characters, value);
        return new String(characters);
    }
}
