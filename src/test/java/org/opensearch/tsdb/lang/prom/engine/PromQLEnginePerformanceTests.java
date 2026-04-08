/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.lang.prom.engine;

import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.tsdb.core.model.ByteLabels;
import org.opensearch.tsdb.core.model.FloatSample;
import org.opensearch.tsdb.core.model.Labels;
import org.opensearch.tsdb.core.model.Sample;
import org.opensearch.tsdb.lang.prom.dsl.PromOSTranslator;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.FetchPlanNode;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.PromPlanNode;
import org.opensearch.tsdb.query.aggregator.TimeSeries;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Performance tests for the PromQL execution engine.
 * Measures evaluation throughput for various query patterns and data scales.
 */
public class PromQLEnginePerformanceTests extends OpenSearchTestCase {

    private static final int WARMUP_ITERATIONS = 3;
    private static final int MEASURE_ITERATIONS = 10;

    // ==================== Data scale tests ====================

    public void testInstantFetchPerformance() {
        int[] seriesCounts = { 10, 100, 1000 };
        int samplesPerSeries = 1000;

        for (int seriesCount : seriesCounts) {
            PerfStorageAdapter storage = buildStorage("metric", seriesCount, samplesPerSeries, 1000);
            long startMs = 500_000L;

            double avgMs = benchmark("instant_fetch_" + seriesCount + "x" + samplesPerSeries, () -> {
                EvalParams params = new EvalParams(startMs, startMs, 0, 0, true);
                PromQLEngine engine = new PromQLEngine(storage, params);
                PromPlanNode plan = PromOSTranslator.parseToPlan("metric");
                PromQLResult result = engine.evaluate(plan);
                assertFalse(result.getSeries().isEmpty());
            });

            logger.info("[perf] instant_fetch series={} samples={} avg={}ms", seriesCount, samplesPerSeries, String.format("%.3f", avgMs));
        }
    }

    public void testRangeFetchPerformance() {
        int[] seriesCounts = { 10, 100, 1000 };
        int samplesPerSeries = 1000;

        for (int seriesCount : seriesCounts) {
            PerfStorageAdapter storage = buildStorage("metric", seriesCount, samplesPerSeries, 1000);
            long startMs = 100_000L;
            long endMs = 900_000L;
            long step = 10_000L;

            double avgMs = benchmark("range_fetch_" + seriesCount + "x" + samplesPerSeries, () -> {
                EvalParams params = new EvalParams(startMs, endMs, step, 0, false);
                PromQLEngine engine = new PromQLEngine(storage, params);
                PromPlanNode plan = PromOSTranslator.parseToPlan("metric");
                PromQLResult result = engine.evaluate(plan);
                assertFalse(result.getSeries().isEmpty());
            });

            logger.info("[perf] range_fetch series={} samples={} avg={}ms", seriesCount, samplesPerSeries, String.format("%.3f", avgMs));
        }
    }

    // ==================== Function tests ====================

    public void testRatePerformance() {
        int[] seriesCounts = { 10, 100, 1000 };
        int samplesPerSeries = 1000;

        for (int seriesCount : seriesCounts) {
            PerfStorageAdapter storage = buildCounterStorage("counter", seriesCount, samplesPerSeries, 1000);
            long startMs = 100_000L;
            long endMs = 900_000L;
            long step = 10_000L;

            double avgMs = benchmark("rate_" + seriesCount + "x" + samplesPerSeries, () -> {
                EvalParams params = new EvalParams(startMs, endMs, step, 0, false);
                PromQLEngine engine = new PromQLEngine(storage, params);
                PromPlanNode plan = PromOSTranslator.parseToPlan("rate(counter[5m])");
                PromQLResult result = engine.evaluate(plan);
                assertFalse(result.getSeries().isEmpty());
            });

            logger.info("[perf] rate series={} samples={} avg={}ms", seriesCount, samplesPerSeries, String.format("%.3f", avgMs));
        }
    }

    public void testSumOverTimePerformance() {
        int seriesCount = 100;
        int samplesPerSeries = 1000;
        PerfStorageAdapter storage = buildStorage("gauge", seriesCount, samplesPerSeries, 1000);
        long startMs = 100_000L;
        long endMs = 900_000L;
        long step = 10_000L;

        double avgMs = benchmark("sum_over_time", () -> {
            EvalParams params = new EvalParams(startMs, endMs, step, 0, false);
            PromQLEngine engine = new PromQLEngine(storage, params);
            PromPlanNode plan = PromOSTranslator.parseToPlan("sum_over_time(gauge[5m])");
            PromQLResult result = engine.evaluate(plan);
            assertFalse(result.getSeries().isEmpty());
        });

        logger.info("[perf] sum_over_time series={} samples={} avg={}ms", seriesCount, samplesPerSeries, String.format("%.3f", avgMs));
    }

    // ==================== Aggregation tests ====================

    public void testSumAggregationPerformance() {
        int[] seriesCounts = { 10, 100, 1000 };
        int samplesPerSeries = 500;

        for (int seriesCount : seriesCounts) {
            PerfStorageAdapter storage = buildLabeledStorage("metric", seriesCount, samplesPerSeries, 1000, 5);
            long startMs = 100_000L;
            long endMs = 400_000L;
            long step = 10_000L;

            double avgMs = benchmark("sum_by_" + seriesCount, () -> {
                EvalParams params = new EvalParams(startMs, endMs, step, 0, false);
                PromQLEngine engine = new PromQLEngine(storage, params);
                PromPlanNode plan = PromOSTranslator.parseToPlan("sum by (env)(metric)");
                PromQLResult result = engine.evaluate(plan);
                assertFalse(result.getSeries().isEmpty());
            });

            logger.info("[perf] sum_by series={} samples={} avg={}ms", seriesCount, samplesPerSeries, String.format("%.3f", avgMs));
        }
    }

    public void testTopKPerformance() {
        int seriesCount = 1000;
        int samplesPerSeries = 100;
        PerfStorageAdapter storage = buildStorage("metric", seriesCount, samplesPerSeries, 1000);
        long startMs = 50_000L;

        double avgMs = benchmark("topk_1000", () -> {
            EvalParams params = new EvalParams(startMs, startMs, 0, 0, true);
            PromQLEngine engine = new PromQLEngine(storage, params);
            PromPlanNode plan = PromOSTranslator.parseToPlan("topk(10, metric)");
            PromQLResult result = engine.evaluate(plan);
            assertEquals(10, result.getSeries().size());
        });

        logger.info("[perf] topk(10) from {} series avg={}ms", seriesCount, String.format("%.3f", avgMs));
    }

    // ==================== Binary expression tests ====================

    public void testBinaryExprPerformance() {
        int seriesCount = 100;
        int samplesPerSeries = 500;
        PerfStorageAdapter storage = new PerfStorageAdapter();
        addSeriesGroup(storage, "requests", seriesCount, samplesPerSeries, 1000, true);
        addSeriesGroup(storage, "errors", seriesCount, samplesPerSeries, 1000, true);

        long startMs = 100_000L;
        long endMs = 400_000L;
        long step = 10_000L;

        double avgMs = benchmark("binary_div_" + seriesCount, () -> {
            EvalParams params = new EvalParams(startMs, endMs, step, 0, false);
            PromQLEngine engine = new PromQLEngine(storage, params);
            PromPlanNode plan = PromOSTranslator.parseToPlan("rate(errors[5m]) / rate(requests[5m])");
            PromQLResult result = engine.evaluate(plan);
            assertFalse(result.getSeries().isEmpty());
        });

        logger.info("[perf] binary_div series={} samples={} avg={}ms", seriesCount, samplesPerSeries, String.format("%.3f", avgMs));
    }

    // ==================== Complex query tests ====================

    public void testComplexQueryPerformance() {
        int seriesCount = 100;
        int samplesPerSeries = 500;
        PerfStorageAdapter storage = new PerfStorageAdapter();
        addSeriesGroup(storage, "http_requests_total", seriesCount, samplesPerSeries, 1000, true);

        long startMs = 100_000L;
        long endMs = 400_000L;
        long step = 10_000L;

        double avgMs = benchmark("complex_query", () -> {
            EvalParams params = new EvalParams(startMs, endMs, step, 0, false);
            PromQLEngine engine = new PromQLEngine(storage, params);
            PromPlanNode plan = PromOSTranslator.parseToPlan("sum by (env)(rate(http_requests_total[5m]))");
            PromQLResult result = engine.evaluate(plan);
            assertFalse(result.getSeries().isEmpty());
        });

        logger.info(
            "[perf] sum(rate(metric[5m])) by env series={} samples={} avg={}ms",
            seriesCount,
            samplesPerSeries,
            String.format("%.3f", avgMs)
        );
    }

    public void testLargeScaleAggregation() {
        int seriesCount = 5000;
        int samplesPerSeries = 100;
        PerfStorageAdapter storage = buildLabeledStorage("metric", seriesCount, samplesPerSeries, 1000, 10);
        long startMs = 50_000L;

        double avgMs = benchmark("large_sum_instant_" + seriesCount, () -> {
            EvalParams params = new EvalParams(startMs, startMs, 0, 0, true);
            PromQLEngine engine = new PromQLEngine(storage, params);
            PromPlanNode plan = PromOSTranslator.parseToPlan("sum by (env)(metric)");
            PromQLResult result = engine.evaluate(plan);
            assertFalse(result.getSeries().isEmpty());
        });

        logger.info("[perf] large_sum_instant series={} avg={}ms", seriesCount, String.format("%.3f", avgMs));
    }

    // ==================== Math function tests ====================

    public void testMathFunctionPerformance() {
        int seriesCount = 500;
        int samplesPerSeries = 200;
        PerfStorageAdapter storage = buildStorage("gauge", seriesCount, samplesPerSeries, 1000);
        long startMs = 100_000L;

        String[] functions = { "abs", "ceil", "floor", "sqrt", "exp", "ln" };
        for (String func : functions) {
            double avgMs = benchmark("math_" + func, () -> {
                EvalParams params = new EvalParams(startMs, startMs, 0, 0, true);
                PromQLEngine engine = new PromQLEngine(storage, params);
                PromPlanNode plan = PromOSTranslator.parseToPlan(func + "(gauge)");
                PromQLResult result = engine.evaluate(plan);
                assertFalse(result.getSeries().isEmpty());
            });

            logger.info("[perf] {}() series={} avg={}ms", func, seriesCount, String.format("%.3f", avgMs));
        }
    }

    // ==================== Benchmark harness ====================

    private double benchmark(String name, Runnable task) {
        // Warmup
        for (int i = 0; i < WARMUP_ITERATIONS; i++) {
            task.run();
        }

        // Measure
        long[] durations = new long[MEASURE_ITERATIONS];
        for (int i = 0; i < MEASURE_ITERATIONS; i++) {
            long start = System.nanoTime();
            task.run();
            durations[i] = System.nanoTime() - start;
        }

        // Compute stats
        long total = 0;
        long min = Long.MAX_VALUE;
        long max = Long.MIN_VALUE;
        for (long d : durations) {
            total += d;
            if (d < min) min = d;
            if (d > max) max = d;
        }
        double avgNs = (double) total / MEASURE_ITERATIONS;
        double avgMs = avgNs / 1_000_000.0;
        double minMs = min / 1_000_000.0;
        double maxMs = max / 1_000_000.0;

        logger.info(
            "[perf] {} iterations={} avg={}ms min={}ms max={}ms",
            name,
            MEASURE_ITERATIONS,
            String.format("%.3f", avgMs),
            String.format("%.3f", minMs),
            String.format("%.3f", maxMs)
        );

        return avgMs;
    }

    // ==================== Data generation helpers ====================

    private PerfStorageAdapter buildStorage(String metricName, int seriesCount, int samplesPerSeries, long stepMs) {
        PerfStorageAdapter storage = new PerfStorageAdapter();
        addSeriesGroup(storage, metricName, seriesCount, samplesPerSeries, stepMs, false);
        return storage;
    }

    private PerfStorageAdapter buildCounterStorage(String metricName, int seriesCount, int samplesPerSeries, long stepMs) {
        PerfStorageAdapter storage = new PerfStorageAdapter();
        addSeriesGroup(storage, metricName, seriesCount, samplesPerSeries, stepMs, true);
        return storage;
    }

    private PerfStorageAdapter buildLabeledStorage(String metricName, int seriesCount, int samplesPerSeries, long stepMs, int envCount) {
        PerfStorageAdapter storage = new PerfStorageAdapter();
        for (int i = 0; i < seriesCount; i++) {
            Map<String, String> labels = new HashMap<>();
            labels.put("__name__", metricName);
            labels.put("instance", "host-" + i);
            labels.put("env", "env-" + (i % envCount));

            List<Sample> samples = new ArrayList<>(samplesPerSeries);
            double value = nextRandomDouble() * 100;
            for (int j = 0; j < samplesPerSeries; j++) {
                samples.add(new FloatSample(j * stepMs, value + j * 0.5));
            }

            Labels byteLabels = ByteLabels.fromMap(labels);
            long minTs = 0;
            long maxTs = (long) (samplesPerSeries - 1) * stepMs;
            storage.addSeries(metricName, new TimeSeries(samples, byteLabels, minTs, maxTs, stepMs, null));
        }
        return storage;
    }

    private void addSeriesGroup(
        PerfStorageAdapter storage,
        String metricName,
        int seriesCount,
        int samplesPerSeries,
        long stepMs,
        boolean counter
    ) {
        for (int i = 0; i < seriesCount; i++) {
            Map<String, String> labels = new HashMap<>();
            labels.put("__name__", metricName);
            labels.put("instance", "host-" + i);
            labels.put("env", "env-" + (i % 5));

            List<Sample> samples = new ArrayList<>(samplesPerSeries);
            double value = counter ? 0 : nextRandomDouble() * 100;
            for (int j = 0; j < samplesPerSeries; j++) {
                if (counter) {
                    value += nextRandomDouble() * 10;
                }
                samples.add(new FloatSample(j * stepMs, value));
                if (!counter) {
                    value += nextRandomDouble() * 2 - 1;
                }
            }

            Labels byteLabels = ByteLabels.fromMap(labels);
            long minTs = 0;
            long maxTs = (long) (samplesPerSeries - 1) * stepMs;
            storage.addSeries(metricName, new TimeSeries(samples, byteLabels, minTs, maxTs, stepMs, null));
        }
    }

    private double nextRandomDouble() {
        return random().nextDouble();
    }

    /**
     * Performance-focused storage adapter that stores pre-built TimeSeries.
     */
    static class PerfStorageAdapter implements StorageAdapter {
        private final Map<String, List<TimeSeries>> seriesByMetric = new HashMap<>();

        void addSeries(String metricName, TimeSeries ts) {
            seriesByMetric.computeIfAbsent(metricName, k -> new ArrayList<>()).add(ts);
        }

        @Override
        public List<TimeSeries> fetchSamples(
            String metricName,
            Map<String, FetchPlanNode.LabelMatcherInfo> labelMatchers,
            long startMs,
            long endMs
        ) {
            if (metricName != null) {
                return seriesByMetric.getOrDefault(metricName, Collections.emptyList());
            }
            List<TimeSeries> all = new ArrayList<>();
            seriesByMetric.values().forEach(all::addAll);
            return all;
        }
    }
}
