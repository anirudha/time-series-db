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
 * Unit tests for the PromQL execution engine using a mock StorageAdapter.
 */
public class PromQLEngineTests extends OpenSearchTestCase {

    private static final long START = 1_000_000L;
    private static final long END = 1_060_000L;
    private static final long STEP = 10_000L;

    // ==================== Simple fetch tests ====================

    public void testSimpleFetch() {
        MockStorageAdapter storage = new MockStorageAdapter();
        storage.addSeries(
            "http_requests_total",
            Map.of("__name__", "http_requests_total", "job", "api"),
            List.of(sample(START, 100), sample(START + 10_000, 110), sample(START + 20_000, 120))
        );

        PromQLResult result = evaluate("http_requests_total", storage, true);
        assertNotNull(result);
        assertFalse(result.getSeries().isEmpty());
        assertEquals(1, result.getSeries().size());
    }

    public void testFetchWithLabelMatcher() {
        MockStorageAdapter storage = new MockStorageAdapter();
        storage.addSeries("http_requests_total", Map.of("__name__", "http_requests_total", "job", "api"), List.of(sample(START, 100)));
        storage.addSeries("http_requests_total", Map.of("__name__", "http_requests_total", "job", "web"), List.of(sample(START, 200)));

        PromQLResult result = evaluate("http_requests_total{job=\"api\"}", storage, true);
        assertNotNull(result);
        // Mock returns all series for the metric; actual filtering depends on StorageAdapter impl
        assertFalse(result.getSeries().isEmpty());
    }

    // ==================== Scalar tests ====================

    public void testScalarLiteral() {
        MockStorageAdapter storage = new MockStorageAdapter();
        PromQLResult result = evaluate("42", storage, true);
        assertTrue(result.isScalar());
        assertEquals(42.0, result.getScalarValue(), 0.001);
    }

    // ==================== Math function tests ====================

    public void testAbsFunction() {
        MockStorageAdapter storage = new MockStorageAdapter();
        storage.addSeries("temperature", Map.of("__name__", "temperature", "sensor", "a"), List.of(sample(START, -5.0)));

        PromQLResult result = evaluate("abs(temperature)", storage, true);
        assertFalse(result.getSeries().isEmpty());
        assertEquals(5.0, getFirstValue(result), 0.001);
    }

    public void testCeilFunction() {
        MockStorageAdapter storage = new MockStorageAdapter();
        storage.addSeries("metric", Map.of("__name__", "metric"), List.of(sample(START, 3.2)));

        PromQLResult result = evaluate("ceil(metric)", storage, true);
        assertEquals(4.0, getFirstValue(result), 0.001);
    }

    public void testFloorFunction() {
        MockStorageAdapter storage = new MockStorageAdapter();
        storage.addSeries("metric", Map.of("__name__", "metric"), List.of(sample(START, 3.8)));

        PromQLResult result = evaluate("floor(metric)", storage, true);
        assertEquals(3.0, getFirstValue(result), 0.001);
    }

    // ==================== Rate function tests ====================

    public void testRate() {
        MockStorageAdapter storage = new MockStorageAdapter();
        // Counter that increases by 10 per second over 60 seconds
        List<Sample> samples = new ArrayList<>();
        for (long t = START - 60_000; t <= START; t += 10_000) {
            samples.add(sample(t, (t - (START - 60_000)) / 100.0));  // 0, 100, 200, 300, 400, 500, 600
        }
        storage.addSeries("counter", Map.of("__name__", "counter"), samples);

        PromQLResult result = evaluate("rate(counter[1m])", storage, true);
        assertFalse(result.getSeries().isEmpty());
        // Rate should be approximately 10 per second
        double rateValue = getFirstValue(result);
        assertTrue("Rate should be positive, got: " + rateValue, rateValue > 0);
    }

    public void testIrate() {
        MockStorageAdapter storage = new MockStorageAdapter();
        storage.addSeries(
            "counter",
            Map.of("__name__", "counter"),
            List.of(sample(START - 20_000, 100), sample(START - 10_000, 150), sample(START, 200))
        );

        PromQLResult result = evaluate("irate(counter[1m])", storage, true);
        assertFalse(result.getSeries().isEmpty());
        double irateValue = getFirstValue(result);
        // (200-150) / 10s = 5 per second
        assertEquals(5.0, irateValue, 0.001);
    }

    // ==================== Aggregation tests ====================

    public void testSumAggregation() {
        MockStorageAdapter storage = new MockStorageAdapter();
        storage.addSeries("metric", Map.of("__name__", "metric", "instance", "a"), List.of(sample(START, 10)));
        storage.addSeries("metric", Map.of("__name__", "metric", "instance", "b"), List.of(sample(START, 20)));
        storage.addSeries("metric", Map.of("__name__", "metric", "instance", "c"), List.of(sample(START, 30)));

        PromQLResult result = evaluate("sum(metric)", storage, true);
        assertFalse(result.getSeries().isEmpty());
        assertEquals(60.0, getFirstValue(result), 0.001);
    }

    public void testAvgAggregation() {
        MockStorageAdapter storage = new MockStorageAdapter();
        storage.addSeries("metric", Map.of("__name__", "metric", "instance", "a"), List.of(sample(START, 10)));
        storage.addSeries("metric", Map.of("__name__", "metric", "instance", "b"), List.of(sample(START, 20)));

        PromQLResult result = evaluate("avg(metric)", storage, true);
        assertFalse(result.getSeries().isEmpty());
        assertEquals(15.0, getFirstValue(result), 0.001);
    }

    public void testCountAggregation() {
        MockStorageAdapter storage = new MockStorageAdapter();
        storage.addSeries("metric", Map.of("__name__", "metric", "instance", "a"), List.of(sample(START, 10)));
        storage.addSeries("metric", Map.of("__name__", "metric", "instance", "b"), List.of(sample(START, 20)));
        storage.addSeries("metric", Map.of("__name__", "metric", "instance", "c"), List.of(sample(START, 30)));

        PromQLResult result = evaluate("count(metric)", storage, true);
        assertFalse(result.getSeries().isEmpty());
        assertEquals(3.0, getFirstValue(result), 0.001);
    }

    public void testSumByAggregation() {
        MockStorageAdapter storage = new MockStorageAdapter();
        storage.addSeries("metric", Map.of("__name__", "metric", "job", "api", "instance", "a"), List.of(sample(START, 10)));
        storage.addSeries("metric", Map.of("__name__", "metric", "job", "api", "instance", "b"), List.of(sample(START, 20)));
        storage.addSeries("metric", Map.of("__name__", "metric", "job", "web", "instance", "c"), List.of(sample(START, 30)));

        PromQLResult result = evaluate("sum by (job) (metric)", storage, true);
        assertEquals(2, result.getSeries().size());
    }

    public void testMinAggregation() {
        MockStorageAdapter storage = new MockStorageAdapter();
        storage.addSeries("metric", Map.of("__name__", "metric", "instance", "a"), List.of(sample(START, 10)));
        storage.addSeries("metric", Map.of("__name__", "metric", "instance", "b"), List.of(sample(START, 5)));
        storage.addSeries("metric", Map.of("__name__", "metric", "instance", "c"), List.of(sample(START, 20)));

        PromQLResult result = evaluate("min(metric)", storage, true);
        assertEquals(5.0, getFirstValue(result), 0.001);
    }

    public void testMaxAggregation() {
        MockStorageAdapter storage = new MockStorageAdapter();
        storage.addSeries("metric", Map.of("__name__", "metric", "instance", "a"), List.of(sample(START, 10)));
        storage.addSeries("metric", Map.of("__name__", "metric", "instance", "b"), List.of(sample(START, 20)));

        PromQLResult result = evaluate("max(metric)", storage, true);
        assertEquals(20.0, getFirstValue(result), 0.001);
    }

    // ==================== Binary expression tests ====================

    public void testScalarBinaryOp() {
        MockStorageAdapter storage = new MockStorageAdapter();
        PromQLResult result = evaluate("2 + 3", storage, true);
        assertTrue(result.isScalar());
        assertEquals(5.0, result.getScalarValue(), 0.001);
    }

    public void testScalarMultiplication() {
        MockStorageAdapter storage = new MockStorageAdapter();
        PromQLResult result = evaluate("6 * 7", storage, true);
        assertTrue(result.isScalar());
        assertEquals(42.0, result.getScalarValue(), 0.001);
    }

    public void testScalarDivision() {
        MockStorageAdapter storage = new MockStorageAdapter();
        PromQLResult result = evaluate("10 / 3", storage, true);
        assertTrue(result.isScalar());
        assertEquals(3.333, result.getScalarValue(), 0.01);
    }

    public void testVectorScalarMultiplication() {
        MockStorageAdapter storage = new MockStorageAdapter();
        storage.addSeries("metric", Map.of("__name__", "metric"), List.of(sample(START, 5)));

        PromQLResult result = evaluate("metric * 3", storage, true);
        assertFalse(result.getSeries().isEmpty());
        assertEquals(15.0, getFirstValue(result), 0.001);
    }

    public void testVectorScalarAddition() {
        MockStorageAdapter storage = new MockStorageAdapter();
        storage.addSeries("metric", Map.of("__name__", "metric"), List.of(sample(START, 10)));

        PromQLResult result = evaluate("metric + 5", storage, true);
        assertEquals(15.0, getFirstValue(result), 0.001);
    }

    // ==================== Aggregation-over-time tests ====================

    public void testSumOverTime() {
        MockStorageAdapter storage = new MockStorageAdapter();
        storage.addSeries(
            "metric",
            Map.of("__name__", "metric"),
            List.of(sample(START - 50_000, 1), sample(START - 40_000, 2), sample(START - 30_000, 3), sample(START, 4))
        );

        PromQLResult result = evaluate("sum_over_time(metric[1m])", storage, true);
        assertFalse(result.getSeries().isEmpty());
        // sum of values in window: depends on windowing
        double val = getFirstValue(result);
        assertTrue("sum_over_time should be positive: " + val, val > 0);
    }

    public void testAvgOverTime() {
        MockStorageAdapter storage = new MockStorageAdapter();
        storage.addSeries(
            "metric",
            Map.of("__name__", "metric"),
            List.of(sample(START - 30_000, 10), sample(START - 20_000, 20), sample(START - 10_000, 30), sample(START, 40))
        );

        PromQLResult result = evaluate("avg_over_time(metric[1m])", storage, true);
        assertFalse(result.getSeries().isEmpty());
    }

    // ==================== Sort function tests ====================

    public void testSort() {
        MockStorageAdapter storage = new MockStorageAdapter();
        storage.addSeries("metric", Map.of("__name__", "metric", "instance", "a"), List.of(sample(START, 30)));
        storage.addSeries("metric", Map.of("__name__", "metric", "instance", "b"), List.of(sample(START, 10)));
        storage.addSeries("metric", Map.of("__name__", "metric", "instance", "c"), List.of(sample(START, 20)));

        PromQLResult result = evaluate("sort(metric)", storage, true);
        assertEquals(3, result.getSeries().size());
        // Verify ascending order
        double prev = Double.NEGATIVE_INFINITY;
        for (TimeSeries ts : result.getSeries()) {
            double val = ts.getSamples().getValue(ts.getSamples().size() - 1);
            assertTrue("Expected ascending sort order", val >= prev);
            prev = val;
        }
    }

    public void testSortDesc() {
        MockStorageAdapter storage = new MockStorageAdapter();
        storage.addSeries("metric", Map.of("__name__", "metric", "instance", "a"), List.of(sample(START, 10)));
        storage.addSeries("metric", Map.of("__name__", "metric", "instance", "b"), List.of(sample(START, 30)));
        storage.addSeries("metric", Map.of("__name__", "metric", "instance", "c"), List.of(sample(START, 20)));

        PromQLResult result = evaluate("sort_desc(metric)", storage, true);
        assertEquals(3, result.getSeries().size());
        double prev = Double.POSITIVE_INFINITY;
        for (TimeSeries ts : result.getSeries()) {
            double val = ts.getSamples().getValue(ts.getSamples().size() - 1);
            assertTrue("Expected descending sort order", val <= prev);
            prev = val;
        }
    }

    // ==================== Misc function tests ====================

    public void testChanges() {
        MockStorageAdapter storage = new MockStorageAdapter();
        // Values: 1, 2, 2, 3 -> 2 changes
        storage.addSeries(
            "metric",
            Map.of("__name__", "metric"),
            List.of(sample(START - 30_000, 1), sample(START - 20_000, 2), sample(START - 10_000, 2), sample(START, 3))
        );

        PromQLResult result = evaluate("changes(metric[1m])", storage, true);
        assertFalse(result.getSeries().isEmpty());
        assertEquals(2.0, getFirstValue(result), 0.001);
    }

    public void testResets() {
        MockStorageAdapter storage = new MockStorageAdapter();
        // Values: 1, 5, 2, 8 -> 1 reset (5->2)
        storage.addSeries(
            "counter",
            Map.of("__name__", "counter"),
            List.of(sample(START - 30_000, 1), sample(START - 20_000, 5), sample(START - 10_000, 2), sample(START, 8))
        );

        PromQLResult result = evaluate("resets(counter[1m])", storage, true);
        assertFalse(result.getSeries().isEmpty());
        assertEquals(1.0, getFirstValue(result), 0.001);
    }

    // ==================== Type conversion tests ====================

    public void testTimestamp() {
        MockStorageAdapter storage = new MockStorageAdapter();
        storage.addSeries("metric", Map.of("__name__", "metric"), List.of(sample(START, 42)));

        PromQLResult result = evaluate("timestamp(metric)", storage, true);
        assertFalse(result.getSeries().isEmpty());
        // timestamp() returns the timestamp in seconds
        double tsVal = getFirstValue(result);
        assertEquals(START / 1000.0, tsVal, 0.001);
    }

    // ==================== Clamp function tests ====================

    public void testClamp() {
        MockStorageAdapter storage = new MockStorageAdapter();
        storage.addSeries("metric", Map.of("__name__", "metric"), List.of(sample(START, 15)));

        PromQLResult result = evaluate("clamp(metric, 0, 10)", storage, true);
        assertFalse(result.getSeries().isEmpty());
        assertEquals(10.0, getFirstValue(result), 0.001);
    }

    public void testClampMin() {
        MockStorageAdapter storage = new MockStorageAdapter();
        storage.addSeries("metric", Map.of("__name__", "metric"), List.of(sample(START, 3)));

        PromQLResult result = evaluate("clamp_min(metric, 5)", storage, true);
        assertEquals(5.0, getFirstValue(result), 0.001);
    }

    public void testClampMax() {
        MockStorageAdapter storage = new MockStorageAdapter();
        storage.addSeries("metric", Map.of("__name__", "metric"), List.of(sample(START, 15)));

        PromQLResult result = evaluate("clamp_max(metric, 10)", storage, true);
        assertEquals(10.0, getFirstValue(result), 0.001);
    }

    // ==================== Empty result tests ====================

    public void testEmptyResult() {
        MockStorageAdapter storage = new MockStorageAdapter();
        PromQLResult result = evaluate("nonexistent_metric", storage, true);
        assertTrue(result.getSeries().isEmpty());
    }

    // ==================== Helper methods ====================

    private PromQLResult evaluate(String query, MockStorageAdapter storage, boolean isInstant) {
        EvalParams params = new EvalParams(START, isInstant ? START : END, STEP, 0, isInstant);
        PromQLEngine engine = new PromQLEngine(storage, params);
        PromPlanNode plan = PromOSTranslator.parseToPlan(query);
        return engine.evaluate(plan);
    }

    private double getFirstValue(PromQLResult result) {
        assertFalse("Expected non-empty series", result.getSeries().isEmpty());
        TimeSeries ts = result.getSeries().getFirst();
        assertTrue("Expected at least one sample", ts.getSamples().size() > 0);
        return ts.getSamples().getValue(0);
    }

    private static Sample sample(long timestamp, double value) {
        return new FloatSample(timestamp, value);
    }

    /**
     * Mock StorageAdapter that returns pre-configured time series data.
     * Series are matched by metric name.
     */
    static class MockStorageAdapter implements StorageAdapter {
        private final Map<String, List<TimeSeries>> seriesByMetric = new HashMap<>();

        void addSeries(String metricName, Map<String, String> labels, List<Sample> samples) {
            Labels byteLabels = ByteLabels.fromMap(labels);
            long minTs = samples.isEmpty() ? 0 : samples.getFirst().getTimestamp();
            long maxTs = samples.isEmpty() ? 0 : samples.getLast().getTimestamp();
            TimeSeries ts = new TimeSeries(samples, byteLabels, minTs, maxTs, 0, null);
            seriesByMetric.computeIfAbsent(metricName, k -> new ArrayList<>()).add(ts);
        }

        @Override
        public List<TimeSeries> fetchSamples(
            String metricName,
            Map<String, FetchPlanNode.LabelMatcherInfo> labelMatchers,
            long startMs,
            long endMs
        ) {
            List<TimeSeries> result = seriesByMetric.getOrDefault(metricName, Collections.emptyList());
            if (result.isEmpty() && metricName == null) {
                // Return all series if no metric name specified
                List<TimeSeries> all = new ArrayList<>();
                seriesByMetric.values().forEach(all::addAll);
                return all;
            }
            return result;
        }
    }
}
