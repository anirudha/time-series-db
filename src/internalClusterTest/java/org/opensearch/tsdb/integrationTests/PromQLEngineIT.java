/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.integrationTests;

import org.opensearch.plugins.Plugin;
import org.opensearch.tsdb.TSDBPlugin;
import org.opensearch.tsdb.framework.TimeSeriesTestFramework;
import org.opensearch.tsdb.lang.prom.dsl.PromOSTranslator;
import org.opensearch.tsdb.lang.prom.engine.EvalParams;
import org.opensearch.tsdb.lang.prom.engine.OpenSearchStorageAdapter;
import org.opensearch.tsdb.lang.prom.engine.PromQLEngine;
import org.opensearch.tsdb.lang.prom.engine.PromQLResult;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.PromPlanNode;
import org.opensearch.tsdb.query.aggregator.TimeSeries;

import java.util.Collection;
import java.util.List;

/**
 * Integration test for the PromQL execution engine running against a real OpenSearch cluster.
 * Ingests time series data via the YAML test framework, then evaluates PromQL queries
 * using the engine with OpenSearchStorageAdapter.
 */
public class PromQLEngineIT extends TimeSeriesTestFramework {

    private static final String TEST_YAML = "test_cases/example_tsdb_cluster_it.yaml";

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(TSDBPlugin.class);
    }

    /**
     * Test that the PromQL engine can fetch raw metrics from a real cluster.
     * Ingests HTTP request metrics, then queries them using the engine.
     */
    public void testSimpleFetch() throws Exception {
        loadTestConfigurationFromFile(TEST_YAML);
        ingestTestData();

        PromQLResult result = evaluatePromQL("http_requests_total", "http_metrics_cluster_test");

        assertNotNull("Result should not be null", result);
        assertFalse("Should return at least one series", result.getSeries().isEmpty());

        // Should have 4 series: GET/200, GET/404, POST/200, POST/500
        assertEquals("Should have 4 series for http_requests_total", 4, result.getSeries().size());

        // Verify all series have samples
        for (TimeSeries ts : result.getSeries()) {
            assertTrue("Each series should have samples", ts.getSamples().size() > 0);
        }
    }

    /**
     * Test sum aggregation across all series.
     */
    public void testSumAggregation() throws Exception {
        loadTestConfigurationFromFile(TEST_YAML);
        ingestTestData();

        PromQLResult result = evaluatePromQL("sum(http_requests_total)", "http_metrics_cluster_test");

        assertNotNull(result);
        // sum() with no grouping should produce exactly 1 series
        assertEquals("sum() should produce 1 series", 1, result.getSeries().size());

        TimeSeries sumSeries = result.getSeries().getFirst();
        assertTrue("Sum series should have samples", sumSeries.getSamples().size() > 0);

        // Verify sum value at each timestamp is positive
        for (int i = 0; i < sumSeries.getSamples().size(); i++) {
            double val = sumSeries.getSamples().getValue(i);
            assertTrue("Sum should be positive, got: " + val, val > 0);
        }
    }

    /**
     * Test sum aggregation grouped by label.
     */
    public void testSumByMethod() throws Exception {
        loadTestConfigurationFromFile(TEST_YAML);
        ingestTestData();

        PromQLResult result = evaluatePromQL("sum by (method) (http_requests_total)", "http_metrics_cluster_test");

        assertNotNull(result);
        // Should produce 2 series: one for GET, one for POST
        assertEquals("sum by (method) should produce 2 series", 2, result.getSeries().size());
    }

    /**
     * Test count aggregation.
     */
    public void testCountAggregation() throws Exception {
        loadTestConfigurationFromFile(TEST_YAML);
        ingestTestData();

        PromQLResult result = evaluatePromQL("count(http_requests_total)", "http_metrics_cluster_test");

        assertNotNull(result);
        assertEquals("count() should produce 1 series", 1, result.getSeries().size());

        TimeSeries countSeries = result.getSeries().getFirst();
        // Count should be 4 (we have 4 distinct label sets)
        // Note: the count at each timestamp depends on how many series have data at that point
        for (int i = 0; i < countSeries.getSamples().size(); i++) {
            double val = countSeries.getSamples().getValue(i);
            assertTrue("Count should be between 1 and 4, got: " + val, val >= 1 && val <= 4);
        }
    }

    /**
     * Test scalar arithmetic.
     */
    public void testScalarArithmetic() throws Exception {
        loadTestConfigurationFromFile(TEST_YAML);
        ingestTestData();

        PromQLResult result = evaluatePromQL("2 + 3", "http_metrics_cluster_test");
        assertTrue("2 + 3 should be scalar", result.isScalar());
        assertEquals(5.0, result.getScalarValue(), 0.001);

        result = evaluatePromQL("10 * 4", "http_metrics_cluster_test");
        assertTrue(result.isScalar());
        assertEquals(40.0, result.getScalarValue(), 0.001);
    }

    /**
     * Test vector-scalar multiplication.
     */
    public void testVectorScalarOp() throws Exception {
        loadTestConfigurationFromFile(TEST_YAML);
        ingestTestData();

        PromQLResult result = evaluatePromQL("http_requests_total * 2", "http_metrics_cluster_test");

        assertNotNull(result);
        assertFalse(result.getSeries().isEmpty());

        // All values should be doubled
        for (TimeSeries ts : result.getSeries()) {
            for (int i = 0; i < ts.getSamples().size(); i++) {
                double val = ts.getSamples().getValue(i);
                assertTrue("Doubled value should be positive", val > 0);
            }
        }
    }

    /**
     * Test math functions (abs, ceil, floor).
     */
    public void testMathFunctions() throws Exception {
        loadTestConfigurationFromFile(TEST_YAML);
        ingestTestData();

        // abs should not change positive values
        PromQLResult result = evaluatePromQL("abs(http_requests_total)", "http_metrics_cluster_test");
        assertNotNull(result);
        assertFalse(result.getSeries().isEmpty());

        // ceil should round up
        result = evaluatePromQL("ceil(http_requests_total / 3)", "http_metrics_cluster_test");
        assertNotNull(result);
        assertFalse(result.getSeries().isEmpty());
    }

    /**
     * Test sort functions.
     */
    public void testSortFunctions() throws Exception {
        loadTestConfigurationFromFile(TEST_YAML);
        ingestTestData();

        PromQLResult result = evaluatePromQL("sort(http_requests_total)", "http_metrics_cluster_test");
        assertNotNull(result);
        assertEquals(4, result.getSeries().size());

        // Verify ascending order by latest value
        double prev = Double.NEGATIVE_INFINITY;
        for (TimeSeries ts : result.getSeries()) {
            int lastIdx = ts.getSamples().size() - 1;
            if (lastIdx >= 0) {
                double val = ts.getSamples().getValue(lastIdx);
                assertTrue("sort() should produce ascending order", val >= prev);
                prev = val;
            }
        }

        result = evaluatePromQL("sort_desc(http_requests_total)", "http_metrics_cluster_test");
        assertNotNull(result);
        assertEquals(4, result.getSeries().size());

        // Verify descending order
        prev = Double.POSITIVE_INFINITY;
        for (TimeSeries ts : result.getSeries()) {
            int lastIdx = ts.getSamples().size() - 1;
            if (lastIdx >= 0) {
                double val = ts.getSamples().getValue(lastIdx);
                assertTrue("sort_desc() should produce descending order", val <= prev);
                prev = val;
            }
        }
    }

    /**
     * Test querying a nonexistent metric returns empty.
     */
    public void testNonexistentMetric() throws Exception {
        loadTestConfigurationFromFile(TEST_YAML);
        ingestTestData();

        PromQLResult result = evaluatePromQL("nonexistent_metric_xyz", "http_metrics_cluster_test");
        assertNotNull(result);
        assertTrue("Nonexistent metric should return empty series", result.getSeries().isEmpty());
    }

    // ==================== Helper ====================

    private PromQLResult evaluatePromQL(String query, String indexName) {
        // Use a wide time range that covers our test data
        // Test data is ingested from now-50m to now-10m
        long now = System.currentTimeMillis();
        long start = now - 60 * 60 * 1000; // now - 1h
        long end = now;
        long step = 600_000; // 10 minutes

        PromPlanNode plan = PromOSTranslator.parseToPlan(query);
        EvalParams evalParams = new EvalParams(start, end, step, 0, false);

        OpenSearchStorageAdapter storage = new OpenSearchStorageAdapter(client(), new String[] { indexName }, step);
        PromQLEngine engine = new PromQLEngine(storage, evalParams);

        return engine.evaluate(plan);
    }
}
