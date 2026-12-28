package com.clorabase.clorine.benchmark;

import java.io.Serializable;
import java.util.Arrays;

/**
 * Fixed POJO model shared by all benchmark workloads. Field layout mirrors
 * Clorine's own {@code ClorineBenchmark.BenchmarkRecord} so the serialized
 * payload (and therefore the working-set size) is identical.
 */
public final class BenchmarkRecord implements Serializable {
    private static final long serialVersionUID = 1L;

    private long id;
    private int revision;
    private boolean enabled;
    private float score;
    private String body;
    private int[] samples;
    private String[] labels;

    public BenchmarkRecord() {
    }

    public BenchmarkRecord(long id, int payloadBytes) {
        this.id = id;
        this.revision = 3;
        this.enabled = true;
        this.score = 98.75f;
        char[] content = new char[payloadBytes];
        Arrays.fill(content, 'x');
        this.body = new String(content);
        this.samples = new int[] { 1, 2, 3, 5, 8, 13, 21, 34 };
        this.labels = new String[] { "benchmark", "clorine", "payload" };
    }
}