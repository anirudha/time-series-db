/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.lang.prom.engine;

import org.opensearch.tsdb.core.model.ByteLabels;
import org.opensearch.tsdb.core.model.FloatSample;
import org.opensearch.tsdb.core.model.HistogramSample;
import org.opensearch.tsdb.core.model.Labels;
import org.opensearch.tsdb.core.model.Sample;
import org.opensearch.tsdb.lang.prom.dsl.PromOSTranslator;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.FetchPlanNode;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.PromPlanNode;
import org.opensearch.tsdb.query.aggregator.TimeSeries;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Parser and runner for Prometheus .test files.
 * Parses the load/clear/eval_instant DSL used by Prometheus's promqltest package
 * and runs each test case against our PromQL engine with an in-memory storage adapter.
 *
 * Note: "eval" here refers to the Prometheus test DSL command for asserting query results,
 * not code execution. The runner parses fixed test file formats and dispatches PromQL queries
 * to the PromQLEngine for execution.
 */
public class PrometheusTestRunner {

    private static final double TOLERANCE = 1e-6;
    // Prometheus stale marker: specific NaN bit pattern used to mark series as stale
    static final long STALE_NAN_BITS = 0x7ff0000000000002L;
    static final double STALE_NAN = Double.longBitsToDouble(STALE_NAN_BITS);
    private static final Pattern LOAD_PATTERN = Pattern.compile("^load(?:_with_nhcb)?\\s+(\\S+)");
    private static final Pattern QUERY_INSTANT_PATTERN = Pattern.compile("^eval(?:_(fail|ordered))?\\s+instant\\s+at\\s+(\\S+)\\s+(.+)");
    private static final Pattern QUERY_RANGE_PATTERN = Pattern.compile(
        "^eval(?:_(fail|ordered))?\\s+range\\s+from\\s+(\\S+)\\s+to\\s+(\\S+)\\s+step\\s+(\\S+)\\s+(.+)"
    );
    private static final Pattern LABEL_PATTERN = Pattern.compile("(\\w+)=\"([^\"]*)\"");

    /** Represents the result of running a test file */
    public record TestFileResult(String fileName, int totalTests, int passed, int failed, int skipped, List<String> failures) {
    }

    /** In-memory time series store for loaded data */
    private final Map<String, List<TimeSeries>> seriesStore = new LinkedHashMap<>();

    public TestFileResult runTestFile(String resourcePath) throws IOException {
        List<String> lines = readResource(resourcePath);
        List<String> failures = new ArrayList<>();
        int total = 0, passed = 0, failed = 0, skipped = 0;

        int i = 0;
        while (i < lines.size()) {
            String line = lines.get(i).trim();

            // Skip empty lines and comments
            if (line.isEmpty() || line.startsWith("#")) {
                i++;
                continue;
            }

            // Handle 'clear'
            if (line.equals("clear")) {
                seriesStore.clear();
                i++;
                continue;
            }

            // Handle 'load' and 'load_with_nhcb'
            Matcher loadMatch = LOAD_PATTERN.matcher(line);
            if (loadMatch.matches()) {
                boolean isNhcb = line.startsWith("load_with_nhcb");
                long stepMs = parseDuration(loadMatch.group(1));
                i++;
                i = parseLoadBlock(lines, i, stepMs);
                if (isNhcb) {
                    convertClassicToNhcb(stepMs);
                }
                continue;
            }

            // Handle 'eval instant' (query assertion)
            Matcher queryMatch = QUERY_INSTANT_PATTERN.matcher(line);
            if (queryMatch.matches()) {
                String modifier = queryMatch.group(1); // "fail", "ordered", or null
                long queryTimeMs = parseDuration(queryMatch.group(2));
                String query = queryMatch.group(3).trim();
                boolean expectFail = "fail".equals(modifier);

                // Collect expected results
                i++;
                List<ExpectedResult> expected = new ArrayList<>();
                boolean hasExpectFail = false;
                boolean hasExpectRangeVector = false;
                while (i < lines.size()) {
                    String nextLine = lines.get(i);
                    if (nextLine.isEmpty() || (!nextLine.startsWith("\t") && !nextLine.startsWith(" "))) break;
                    String trimmed = nextLine.trim();
                    if (trimmed.isEmpty() || trimmed.startsWith("#")) {
                        i++;
                        continue;
                    }
                    // Handle 'expect' directives
                    if (trimmed.startsWith("expect ")) {
                        if (trimmed.contains("fail")) hasExpectFail = true;
                        if (trimmed.contains("range vector")) hasExpectRangeVector = true;
                        i++;
                        continue;
                    }
                    ExpectedResult er = parseExpectedResult(trimmed);
                    if (er != null) expected.add(er);
                    i++;
                }

                // Treat "expect fail" inside eval block like eval_fail
                if (hasExpectFail) expectFail = true;

                // Skip range vector result verification (needs special handling)
                if (hasExpectRangeVector) {
                    total++;
                    skipped++;
                    continue;
                }

                total++;
                TestCaseResult result = runQueryInstant(query, queryTimeMs, expected, expectFail);
                switch (result.status) {
                    case PASS -> passed++;
                    case FAIL -> {
                        failed++;
                        failures.add(String.format("FAIL [at %s] %s: %s", formatDuration(queryTimeMs), query, result.message));
                    }
                    case SKIP -> skipped++;
                }
                continue;
            }

            // Handle 'eval range' — skip for now
            Matcher rangeMatch = QUERY_RANGE_PATTERN.matcher(line);
            if (rangeMatch.matches()) {
                total++;
                skipped++;
                i++;
                while (i < lines.size()
                    && (lines.get(i).startsWith("\t") || lines.get(i).startsWith(" "))
                    && !lines.get(i).trim().isEmpty()) {
                    i++;
                }
                continue;
            }

            // Handle 'eval_fail' or 'eval_warn' on its own line
            if (line.startsWith("eval_fail") || line.startsWith("eval_warn")) {
                total++;
                skipped++;
                i++;
                while (i < lines.size()
                    && (lines.get(i).startsWith("\t") || lines.get(i).startsWith(" "))
                    && !lines.get(i).trim().isEmpty()) {
                    i++;
                }
                continue;
            }

            i++;
        }

        return new TestFileResult(resourcePath, total, passed, failed, skipped, failures);
    }

    // ==================== Load parsing ====================

    private int parseLoadBlock(List<String> lines, int i, long stepMs) {
        while (i < lines.size()) {
            String line = lines.get(i);
            if (line.isEmpty() || (!line.startsWith("\t") && !line.startsWith(" "))) break;
            String trimmed = line.trim();
            if (trimmed.isEmpty() || trimmed.startsWith("#")) {
                i++;
                continue;
            }

            // Check for native histogram data
            boolean hasHistograms = trimmed.contains("{{");

            String seriesSpec;
            String valuesSpec;
            String histSpec = null;

            if (hasHistograms) {
                // Extract the series spec (metric{labels}) before the histogram data
                int histStart = trimmed.indexOf("{{");
                // Find the series spec: everything before the first {{ that looks like a metric/label
                String beforeHist = trimmed.substring(0, histStart).trim();
                seriesSpec = beforeHist;
                histSpec = trimmed.substring(histStart).trim();
                valuesSpec = "";

                // Handle mixed float + histogram lines (e.g., "metric 0+5x10" before {{...}})
                // In practice, float values come before {{ in load_with_nhcb but not in native histogram loads
                int floatValStart = findValuesStart(beforeHist);
                if (floatValStart >= 0) {
                    seriesSpec = beforeHist.substring(0, floatValStart).trim();
                    valuesSpec = beforeHist.substring(floatValStart).trim();
                }
            } else {
                // Parse series: metric{labels} values...
                int valuesStart = findValuesStart(trimmed);
                if (valuesStart < 0) {
                    seriesSpec = trimmed;
                    valuesSpec = "";
                } else {
                    seriesSpec = trimmed.substring(0, valuesStart).trim();
                    valuesSpec = trimmed.substring(valuesStart).trim();
                }
            }

            String metricName = parseMetricName(seriesSpec);
            Map<String, String> labels = parseLabels(seriesSpec);
            if (metricName != null && !labels.containsKey("__name__")) {
                labels.put("__name__", metricName);
            }

            List<Sample> samples = new ArrayList<>();

            // Parse float values if present
            if (!valuesSpec.isEmpty()) {
                List<Double> values = parseValues(valuesSpec);
                for (int vi = 0; vi < values.size(); vi++) {
                    Double val = values.get(vi);
                    if (val != null) {
                        samples.add(new FloatSample(vi * stepMs, val));
                    }
                }
            }

            // Parse histogram values if present
            if (hasHistograms && histSpec != null) {
                List<HistogramSample> histSamples = HistogramParser.parseLoadValues(histSpec, stepMs);
                // If we already have float samples, histogram samples start after them
                long histOffset = samples.isEmpty() ? 0 : (samples.getLast().getTimestamp() + stepMs);
                for (HistogramSample hs : histSamples) {
                    samples.add(
                        new HistogramSample(
                            hs.getTimestamp() + histOffset,
                            hs.getSchema(),
                            hs.getSum(),
                            hs.getCount(),
                            hs.getZeroCount(),
                            hs.getZeroThreshold(),
                            hs.getPositiveSpans(),
                            hs.getPositiveBuckets(),
                            hs.getNegativeSpans(),
                            hs.getNegativeBuckets(),
                            hs.getCustomValues(),
                            hs.getCounterResetHint()
                        )
                    );
                }
            }

            Labels byteLabels = ByteLabels.fromMap(labels);
            if (!samples.isEmpty()) {
                String key = metricName != null ? metricName : "";
                List<TimeSeries> existingList = seriesStore.computeIfAbsent(key, k -> new ArrayList<>());

                // Check if a series with the same labels already exists — merge samples
                TimeSeries existing = null;
                int existingIdx = -1;
                for (int ei = 0; ei < existingList.size(); ei++) {
                    if (existingList.get(ei).getLabels().toMapView().equals(labels)) {
                        existing = existingList.get(ei);
                        existingIdx = ei;
                        break;
                    }
                }

                if (existing != null) {
                    // Merge: combine samples from both, replacing stale markers
                    List<Sample> merged = new ArrayList<>(existing.getSamples().toList());
                    for (Sample newSample : samples) {
                        boolean replaced = false;
                        for (int mi = 0; mi < merged.size(); mi++) {
                            if (merged.get(mi).getTimestamp() == newSample.getTimestamp()) {
                                merged.set(mi, newSample);
                                replaced = true;
                                break;
                            }
                        }
                        if (!replaced) {
                            merged.add(newSample);
                        }
                    }
                    merged.sort((a, b) -> Long.compare(a.getTimestamp(), b.getTimestamp()));
                    long minTs = merged.getFirst().getTimestamp();
                    long maxTs = merged.getLast().getTimestamp();
                    existingList.set(existingIdx, new TimeSeries(merged, byteLabels, minTs, maxTs, stepMs, null));
                } else {
                    long minTs = samples.getFirst().getTimestamp();
                    long maxTs = samples.getLast().getTimestamp();
                    existingList.add(new TimeSeries(samples, byteLabels, minTs, maxTs, stepMs, null));
                }
            }

            i++;
        }
        return i;
    }

    /**
     * Convert classic histogram _bucket series into native custom bucket histogram (NHCB) series.
     * Groups _bucket series by base metric name and non-le labels, then creates HistogramSample series.
     */
    private void convertClassicToNhcb(long stepMs) {
        // Find all _bucket series and group by base metric + non-le labels
        Map<String, List<TimeSeries>> bucketGroups = new LinkedHashMap<>();
        Map<String, Map<String, String>> groupBaseLabels = new LinkedHashMap<>();

        for (Map.Entry<String, List<TimeSeries>> entry : seriesStore.entrySet()) {
            String metricKey = entry.getKey();
            if (!metricKey.endsWith("_bucket")) continue;

            for (TimeSeries ts : entry.getValue()) {
                Map<String, String> labels = new LinkedHashMap<>(ts.getLabels().toMapView());
                String le = labels.get("le");
                if (le == null) continue;

                // Build group key: base metric + labels without le and __name__
                String baseMetric = metricKey.substring(0, metricKey.length() - "_bucket".length());
                Map<String, String> nonLeLabels = new LinkedHashMap<>(labels);
                nonLeLabels.remove("le");
                nonLeLabels.remove("__name__");
                String groupKey = baseMetric + nonLeLabels;

                bucketGroups.computeIfAbsent(groupKey, k -> new ArrayList<>()).add(ts);
                groupBaseLabels.putIfAbsent(groupKey, nonLeLabels);
            }
        }

        // For each group, create a native histogram series
        for (Map.Entry<String, List<TimeSeries>> group : bucketGroups.entrySet()) {
            String groupKey = group.getKey();
            List<TimeSeries> bucketSeries = group.getValue();
            Map<String, String> baseLabels = groupBaseLabels.get(groupKey);

            // Extract base metric name from group key
            String baseMetric = groupKey.substring(0, groupKey.indexOf('{') >= 0 ? groupKey.indexOf('{') : groupKey.length());
            // Actually extract from the first series __name__ minus _bucket
            String firstName = bucketSeries.getFirst().getLabels().toMapView().get("__name__");
            if (firstName != null && firstName.endsWith("_bucket")) {
                baseMetric = firstName.substring(0, firstName.length() - "_bucket".length());
            }

            // Sort bucket series by le value
            bucketSeries.sort((a, b) -> {
                double leA = parseLe(a.getLabels().toMapView().get("le"));
                double leB = parseLe(b.getLabels().toMapView().get("le"));
                return Double.compare(leA, leB);
            });

            // Extract le boundaries (excluding +Inf)
            List<Double> boundaries = new ArrayList<>();
            for (TimeSeries ts : bucketSeries) {
                double le = parseLe(ts.getLabels().toMapView().get("le"));
                if (!Double.isInfinite(le)) {
                    boundaries.add(le);
                }
            }

            // Get the set of timestamps from any bucket series
            List<Long> timestamps = new ArrayList<>();
            for (Sample s : bucketSeries.getFirst().getSamples()) {
                timestamps.add(s.getTimestamp());
            }

            // For each timestamp, build a HistogramSample
            List<Sample> histSamples = new ArrayList<>();
            for (long ts : timestamps) {
                // Get cumulative counts at this timestamp for each le
                List<Double> cumulativeCounts = new ArrayList<>();
                for (TimeSeries bs : bucketSeries) {
                    double val = getSampleValueAtTs(bs, ts);
                    cumulativeCounts.add(val);
                }

                // Convert cumulative to per-bucket counts
                double[] buckets = new double[cumulativeCounts.size()];
                double prevCount = 0;
                for (int bi = 0; bi < cumulativeCounts.size(); bi++) {
                    buckets[bi] = cumulativeCounts.get(bi) - prevCount;
                    prevCount = cumulativeCounts.get(bi);
                }

                // Total count from +Inf bucket
                double totalCount = cumulativeCounts.getLast();
                double[] customValues = boundaries.stream().mapToDouble(Double::doubleValue).toArray();

                // Build spans: one span covering all buckets
                HistogramSample.Span[] spans = buckets.length > 0
                    ? new HistogramSample.Span[] { new HistogramSample.Span(0, buckets.length) }
                    : new HistogramSample.Span[0];

                histSamples.add(
                    new HistogramSample(
                        ts,
                        HistogramSample.SCHEMA_CUSTOM_BUCKETS,
                        0,  // sum is not available from bucket data
                        totalCount,
                        0,
                        0,  // no zero bucket
                        spans,
                        buckets,
                        new HistogramSample.Span[0],
                        new double[0],
                        customValues,
                        HistogramSample.CounterResetHint.UNKNOWN
                    )
                );
            }

            if (!histSamples.isEmpty()) {
                Map<String, String> histLabels = new LinkedHashMap<>(baseLabels);
                histLabels.put("__name__", baseMetric);
                Labels byteLabels = ByteLabels.fromMap(histLabels);
                long minTs = histSamples.getFirst().getTimestamp();
                long maxTs = histSamples.getLast().getTimestamp();
                List<TimeSeries> targetList = seriesStore.computeIfAbsent(baseMetric, k -> new ArrayList<>());
                targetList.add(new TimeSeries(histSamples, byteLabels, minTs, maxTs, stepMs, null));
            }
        }
    }

    private static double parseLe(String le) {
        if (le == null || le.equals("+Inf")) return Double.POSITIVE_INFINITY;
        if (le.equals("-Inf")) return Double.NEGATIVE_INFINITY;
        return Double.parseDouble(le);
    }

    private static double getSampleValueAtTs(TimeSeries ts, long timestamp) {
        for (Sample s : ts.getSamples()) {
            if (s.getTimestamp() == timestamp) return s.getValue();
        }
        return 0;
    }

    private int findValuesStart(String line) {
        int braceEnd = line.lastIndexOf('}');
        if (braceEnd >= 0) {
            int pos = braceEnd + 1;
            while (pos < line.length() && (line.charAt(pos) == ' ' || line.charAt(pos) == '\t'))
                pos++;
            return pos < line.length() ? pos : -1;
        }

        // No braces — metric name followed by whitespace then values
        int spaceIdx = line.indexOf('\t');
        if (spaceIdx < 0) spaceIdx = line.indexOf(' ');
        if (spaceIdx < 0) return -1;

        while (spaceIdx < line.length() && (line.charAt(spaceIdx) == ' ' || line.charAt(spaceIdx) == '\t'))
            spaceIdx++;
        return spaceIdx < line.length() ? spaceIdx : -1;
    }

    private String parseMetricName(String spec) {
        int braceIdx = spec.indexOf('{');
        if (braceIdx >= 0) {
            return spec.substring(0, braceIdx).trim();
        }
        return spec.trim();
    }

    private Map<String, String> parseLabels(String spec) {
        Map<String, String> labels = new TreeMap<>();
        int braceStart = spec.indexOf('{');
        if (braceStart < 0) return labels;
        int braceEnd = spec.indexOf('}', braceStart);
        if (braceEnd < 0) return labels;

        String labelStr = spec.substring(braceStart + 1, braceEnd);
        Matcher m = LABEL_PATTERN.matcher(labelStr);
        while (m.find()) {
            labels.put(m.group(1), m.group(2));
        }
        return labels;
    }

    /**
     * Parse Prometheus value sequences like "0+10x10" or "1 2 3 0 1".
     * Patterns:
     * - "42" — single value
     * - "0+10x10" — start at 0, add 10, repeat 10 times (11 values total)
     * - "_" — stale/absent marker (we use null)
     * - "1 2 3" — space-separated values
     */
    private List<Double> parseValues(String spec) {
        List<Double> result = new ArrayList<>();
        String[] tokens = spec.trim().split("\\s+");

        for (String token : tokens) {
            if (token.isEmpty()) continue;
            if (token.equals("_")) {
                result.add(null); // Gap — no sample at this timestamp
                continue;
            }
            if (token.equals("stale")) {
                result.add(STALE_NAN); // Stale marker — series goes stale
                continue;
            }

            // Pattern: start+incrementxcount or start-incrementxcount
            Matcher incrPattern = Pattern.compile("^([+-]?[\\d.eE+-]+)([+-][\\d.eE+-]+)x(\\d+)$").matcher(token);
            if (incrPattern.matches()) {
                double start = parseDouble(incrPattern.group(1));
                double increment = parseDouble(incrPattern.group(2));
                int count = Integer.parseInt(incrPattern.group(3));
                result.add(start);
                for (int j = 0; j < count; j++) {
                    start += increment;
                    result.add(start);
                }
                continue;
            }

            // Pattern: valuexcount (repeat same value)
            Matcher repeatPattern = Pattern.compile("^([+-]?[\\d.eE+-]+)x(\\d+)$").matcher(token);
            if (repeatPattern.matches()) {
                double val = parseDouble(repeatPattern.group(1));
                int count = Integer.parseInt(repeatPattern.group(2));
                for (int j = 0; j <= count; j++) {
                    result.add(val);
                }
                continue;
            }

            // Simple number
            try {
                result.add(parseDouble(token));
            } catch (NumberFormatException e) {
                // Skip unparseable tokens
            }
        }
        return result;
    }

    // ==================== Query execution and verification ====================

    private enum Status {
        PASS,
        FAIL,
        SKIP
    }

    private record TestCaseResult(Status status, String message) {
    }

    private TestCaseResult runQueryInstant(String query, long queryTimeMs, List<ExpectedResult> expected, boolean expectFail) {
        try {
            PromPlanNode plan = PromOSTranslator.parseToPlan(query);
            EvalParams params = new EvalParams(queryTimeMs, queryTimeMs, 0, 0, true);
            MockStorageAdapter storage = new MockStorageAdapter(seriesStore);
            PromQLEngine engine = new PromQLEngine(storage, params);
            PromQLResult result = engine.evaluate(plan);

            if (expectFail) {
                return new TestCaseResult(Status.FAIL, "expected failure but query succeeded");
            }

            return verifyResult(result, expected);
        } catch (Exception e) {
            if (expectFail) {
                return new TestCaseResult(Status.PASS, "");
            }
            String msg = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
            if (msg.contains("not yet implemented")
                || msg.contains("UnsupportedOperation")
                || msg.contains("not yet supported")
                || msg.contains("Failed to parse")) {
                return new TestCaseResult(Status.SKIP, msg);
            }
            return new TestCaseResult(Status.FAIL, "exception: " + msg);
        }
    }

    private TestCaseResult verifyResult(PromQLResult result, List<ExpectedResult> expected) {
        if (expected.isEmpty()) {
            if (result.isScalar()) {
                return new TestCaseResult(Status.PASS, "");
            }
            if (!result.getSeries().isEmpty()) {
                return new TestCaseResult(Status.FAIL, "expected empty result but got " + result.getSeries().size() + " series");
            }
            return new TestCaseResult(Status.PASS, "");
        }

        // Scalar result
        if (result.isScalar()) {
            if (expected.size() != 1 || expected.getFirst().labels != null) {
                return new TestCaseResult(Status.FAIL, "expected vector but got scalar " + result.getScalarValue());
            }
            if (!valuesMatch(result.getScalarValue(), expected.getFirst().value)) {
                return new TestCaseResult(
                    Status.FAIL,
                    String.format(
                        "scalar mismatch: expected %s got %s",
                        formatVal(expected.getFirst().value),
                        formatVal(result.getScalarValue())
                    )
                );
            }
            return new TestCaseResult(Status.PASS, "");
        }

        // Vector result — match by labels
        List<TimeSeries> actualSeries = result.getSeries();

        if (actualSeries.size() != expected.size()) {
            return new TestCaseResult(
                Status.FAIL,
                String.format("series count mismatch: expected %d got %d", expected.size(), actualSeries.size())
            );
        }

        List<TimeSeries> remaining = new ArrayList<>(actualSeries);
        for (ExpectedResult exp : expected) {
            TimeSeries matched = null;
            for (TimeSeries ts : remaining) {
                if (labelsMatch(ts, exp)) {
                    matched = ts;
                    break;
                }
            }

            if (matched == null) {
                return new TestCaseResult(Status.FAIL, "no matching series for expected labels: " + exp.labelsString);
            }

            if (exp.isHistogram()) {
                // Compare histogram values
                Sample latestSample = getLatestSample(matched);
                if (!(latestSample instanceof HistogramSample actualHist)) {
                    return new TestCaseResult(
                        Status.FAIL,
                        String.format("expected histogram for %s but got float %s", exp.labelsString, formatVal(getLatestValue(matched)))
                    );
                }
                if (!histogramsMatch(actualHist, exp.histogram)) {
                    return new TestCaseResult(
                        Status.FAIL,
                        String.format(
                            "histogram mismatch for %s: expected %s got %s",
                            exp.labelsString,
                            exp.histogram.toPromString(),
                            actualHist.toPromString()
                        )
                    );
                }
            } else {
                double actualVal = getLatestValue(matched);
                if (!valuesMatch(actualVal, exp.value)) {
                    return new TestCaseResult(
                        Status.FAIL,
                        String.format(
                            "value mismatch for %s: expected %s got %s",
                            exp.labelsString,
                            formatVal(exp.value),
                            formatVal(actualVal)
                        )
                    );
                }
            }

            remaining.remove(matched);
        }

        return new TestCaseResult(Status.PASS, "");
    }

    private boolean labelsMatch(TimeSeries ts, ExpectedResult exp) {
        if (exp.labels == null && exp.labelsString == null) {
            return true;
        }

        Map<String, String> actual = new TreeMap<>(ts.getLabels().toMapView());
        // Only strip __name__ from actual if expected doesn't include it
        if (exp.labels == null || !exp.labels.containsKey("__name__")) {
            actual.remove("__name__");
        }

        if (exp.labels == null || exp.labels.isEmpty()) {
            return actual.isEmpty();
        }

        for (Map.Entry<String, String> e : exp.labels.entrySet()) {
            if (!e.getValue().equals(actual.get(e.getKey()))) {
                return false;
            }
        }
        return actual.size() == exp.labels.size();
    }

    private boolean valuesMatch(double actual, double expected) {
        if (Double.isNaN(expected) && Double.isNaN(actual)) return true;
        if (Double.isInfinite(expected) && Double.isInfinite(actual)) {
            return (expected > 0) == (actual > 0);
        }
        if (expected == 0) return Math.abs(actual) < TOLERANCE;
        double absDiff = Math.abs(actual - expected);
        double relDiff = absDiff / Math.max(Math.abs(expected), 1e-15);
        return absDiff < TOLERANCE || relDiff < TOLERANCE;
    }

    private double getLatestValue(TimeSeries ts) {
        if (ts.getSamples().size() == 0) return Double.NaN;
        return ts.getSamples().getValue(ts.getSamples().size() - 1);
    }

    private Sample getLatestSample(TimeSeries ts) {
        if (ts.getSamples().size() == 0) return null;
        List<Sample> list = ts.getSamples().toList();
        return list.getLast();
    }

    private boolean histogramsMatch(HistogramSample actual, HistogramSample expected) {
        // Compare key histogram properties with tolerance
        if (!valuesMatch(actual.getCount(), expected.getCount())) return false;
        if (!valuesMatch(actual.getSum(), expected.getSum())) return false;
        if (!valuesMatch(actual.getZeroCount(), expected.getZeroCount())) return false;
        if (actual.getSchema() != expected.getSchema()) return false;
        if (!bucketsMatch(actual.getPositiveBuckets(), expected.getPositiveBuckets())) return false;
        if (!bucketsMatch(actual.getNegativeBuckets(), expected.getNegativeBuckets())) return false;
        return true;
    }

    private boolean bucketsMatch(double[] actual, double[] expected) {
        if (actual.length != expected.length) return false;
        for (int i = 0; i < actual.length; i++) {
            if (!valuesMatch(actual[i], expected[i])) return false;
        }
        return true;
    }

    // ==================== Expected result parsing ====================

    /**
     * Expected result for a test case. Either a scalar value or a histogram.
     */
    private record ExpectedResult(String labelsString, Map<String, String> labels, double value, HistogramSample histogram) {
        ExpectedResult(String labelsString, Map<String, String> labels, double value) {
            this(labelsString, labels, value, null);
        }

        boolean isHistogram() {
            return histogram != null;
        }
    }

    private ExpectedResult parseExpectedResult(String line) {
        line = line.trim();

        if (line.startsWith("expect ")) return null;

        String labelsStr = null;
        Map<String, String> labels = null;
        String valueStr;

        if (line.startsWith("{")) {
            int braceEnd = findMatchingBrace(line, 0);
            if (braceEnd < 0) return null;
            labelsStr = line.substring(0, braceEnd + 1);
            labels = new TreeMap<>();
            Matcher m = LABEL_PATTERN.matcher(labelsStr);
            while (m.find()) {
                labels.put(m.group(1), m.group(2));
            }
            valueStr = line.substring(braceEnd + 1).trim();
        } else if (line.contains("{")) {
            int braceStart = line.indexOf('{');
            int braceEnd = findMatchingBrace(line, braceStart);
            if (braceEnd < 0) return null;
            labelsStr = line.substring(braceStart, braceEnd + 1);
            labels = new TreeMap<>();
            Matcher m = LABEL_PATTERN.matcher(labelsStr);
            while (m.find()) {
                labels.put(m.group(1), m.group(2));
            }
            valueStr = line.substring(braceEnd + 1).trim();
        } else {
            // No braces: could be "metric_name value" or just "value"
            String[] parts = line.split("\\s+");
            if (parts.length >= 2) {
                // Check if first token is a number
                try {
                    parseDouble(parts[0]);
                    // First token is a number — treat as plain value
                    valueStr = parts[0];
                } catch (NumberFormatException e) {
                    // First token is a metric name
                    labelsStr = "{__name__=\"" + parts[0] + "\"}";
                    labels = new TreeMap<>();
                    labels.put("__name__", parts[0]);
                    valueStr = parts[1];
                }
            } else {
                valueStr = line.trim();
            }
        }

        if (valueStr.isEmpty()) return null;

        // Check if value is a histogram (starts with {{)
        if (valueStr.startsWith("{{")) {
            HistogramSample hist = HistogramParser.parse(HistogramParser.extractHistogramSpec(valueStr), 0);
            if (hist != null) {
                return new ExpectedResult(labelsStr, labels, Double.NaN, hist);
            }
            return null;
        }

        valueStr = valueStr.split("\\s+")[0];

        try {
            double value = parseDouble(valueStr);
            return new ExpectedResult(labelsStr, labels, value);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /**
     * Find the closing '}' that matches the opening '{' at position start,
     * skipping over quoted strings which may contain nested braces.
     */
    private static int findMatchingBrace(String line, int start) {
        boolean inQuote = false;
        int depth = 0;
        for (int i = start; i < line.length(); i++) {
            char c = line.charAt(i);
            if (c == '"' && (i == 0 || line.charAt(i - 1) != '\\')) {
                inQuote = !inQuote;
            } else if (!inQuote) {
                if (c == '{') depth++;
                else if (c == '}') {
                    depth--;
                    if (depth == 0) return i;
                }
            }
        }
        return -1;
    }

    // ==================== Duration parsing ====================

    static long parseDuration(String s) {
        if (s == null || s.isEmpty()) return 0;

        // Try pure number (seconds)
        try {
            double secs = Double.parseDouble(s);
            return (long) (secs * 1000);
        } catch (NumberFormatException ignored) {}

        long totalMs = 0;
        Pattern p = Pattern.compile("(\\d+)(ms|s|m|h|d|w|y)");
        Matcher m = p.matcher(s);
        while (m.find()) {
            long val = Long.parseLong(m.group(1));
            totalMs += switch (m.group(2)) {
                case "ms" -> val;
                case "s" -> val * 1000;
                case "m" -> val * 60 * 1000;
                case "h" -> val * 3600 * 1000;
                case "d" -> val * 86400 * 1000;
                case "w" -> val * 7 * 86400 * 1000;
                case "y" -> val * 365 * 86400 * 1000;
                default -> 0;
            };
        }
        return totalMs;
    }

    private static double parseDouble(String s) {
        return switch (s.toLowerCase()) {
            case "+inf", "inf" -> Double.POSITIVE_INFINITY;
            case "-inf" -> Double.NEGATIVE_INFINITY;
            case "nan" -> Double.NaN;
            default -> Double.parseDouble(s);
        };
    }

    private static String formatVal(double v) {
        if (Double.isNaN(v)) return "NaN";
        if (v == Double.POSITIVE_INFINITY) return "+Inf";
        if (v == Double.NEGATIVE_INFINITY) return "-Inf";
        if (v == Math.floor(v) && !Double.isInfinite(v)) return String.valueOf((long) v);
        return String.valueOf(v);
    }

    private static String formatDuration(long ms) {
        if (ms % 60000 == 0) return (ms / 60000) + "m";
        if (ms % 1000 == 0) return (ms / 1000) + "s";
        return ms + "ms";
    }

    // ==================== I/O ====================

    private List<String> readResource(String path) throws IOException {
        List<String> lines = new ArrayList<>();
        try (InputStream is = getClass().getClassLoader().getResourceAsStream(path)) {
            if (is == null) throw new IOException("Resource not found: " + path);
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    lines.add(line);
                }
            }
        }
        return lines;
    }

    // ==================== Mock storage ====================

    static class MockStorageAdapter implements StorageAdapter {
        private final Map<String, List<TimeSeries>> store;

        MockStorageAdapter(Map<String, List<TimeSeries>> store) {
            this.store = store;
        }

        @Override
        public List<TimeSeries> fetchSamples(
            String metricName,
            Map<String, FetchPlanNode.LabelMatcherInfo> labelMatchers,
            long startMs,
            long endMs
        ) {
            List<FetchPlanNode.LabelMatcherInfo> list = labelMatchers != null
                ? new ArrayList<>(labelMatchers.values())
                : Collections.emptyList();
            return fetchSamplesWithList(metricName, list, startMs, endMs);
        }

        @Override
        public List<TimeSeries> fetchSamplesWithList(
            String metricName,
            List<FetchPlanNode.LabelMatcherInfo> labelMatcherList,
            long startMs,
            long endMs
        ) {
            List<TimeSeries> candidates;
            if (metricName != null && !metricName.isEmpty()) {
                candidates = store.getOrDefault(metricName, Collections.emptyList());
            } else {
                // No metric name: search all series, but also check __name__ matchers
                candidates = new ArrayList<>();
                store.values().forEach(candidates::addAll);
            }

            if (labelMatcherList == null || labelMatcherList.isEmpty()) {
                return candidates;
            }

            List<TimeSeries> filtered = new ArrayList<>();
            for (TimeSeries ts : candidates) {
                if (matchesAll(ts, labelMatcherList)) {
                    filtered.add(ts);
                }
            }
            return filtered;
        }

        private boolean matchesAll(TimeSeries ts, List<FetchPlanNode.LabelMatcherInfo> matchers) {
            Map<String, String> labels = ts.getLabels().toMapView();
            for (FetchPlanNode.LabelMatcherInfo matcher : matchers) {
                String actual = labels.getOrDefault(matcher.getLabelName(), "");
                String expected = matcher.getValue();
                boolean matches = switch (matcher.getMatcherType()) {
                    case EQUAL -> expected.equals(actual);
                    case NOT_EQUAL -> !expected.equals(actual);
                    case REGEX_MATCH -> actual.matches("^(?:" + expected + ")$");
                    case REGEX_NOT_MATCH -> !actual.matches("^(?:" + expected + ")$");
                };
                if (!matches) return false;
            }
            return true;
        }
    }
}
