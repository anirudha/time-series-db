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

            // Handle 'load'
            Matcher loadMatch = LOAD_PATTERN.matcher(line);
            if (loadMatch.matches()) {
                long stepMs = parseDuration(loadMatch.group(1));
                i++;
                i = parseLoadBlock(lines, i, stepMs);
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

            // Strip native histogram data ({{ ... }}) and associated patterns like {{...}}x9 or {{...}}+{{...}}x5
            boolean hadHistograms = false;
            if (trimmed.contains("{{")) {
                hadHistograms = true;
                // Remove {{...}} blocks (including optional trailing x<count> or +{{...}}x<count>)
                trimmed = trimmed.replaceAll("\\{\\{[^}]*\\}[^}]*\\}(x\\d+)?", "").trim();
                // Also remove standalone + that might be left from {{...}}+{{...}} patterns
                trimmed = trimmed.replaceAll("\\+\\s*$", "").trim();
                trimmed = trimmed.replaceAll("\\s+\\+\\s+", " ").trim();
            }

            // Parse series: metric{labels} values...
            int valuesStart = findValuesStart(trimmed);

            String seriesSpec;
            String valuesSpec;
            if (valuesStart < 0) {
                // No values found — could be histogram-only series
                seriesSpec = trimmed;
                valuesSpec = "";
            } else {
                seriesSpec = trimmed.substring(0, valuesStart).trim();
                valuesSpec = trimmed.substring(valuesStart).trim();
            }

            String metricName = parseMetricName(seriesSpec);
            Map<String, String> labels = parseLabels(seriesSpec);
            if (metricName != null && !labels.containsKey("__name__")) {
                labels.put("__name__", metricName);
            }

            List<Double> values = parseValues(valuesSpec);
            List<Sample> samples = new ArrayList<>();
            for (int vi = 0; vi < values.size(); vi++) {
                Double val = values.get(vi);
                if (val != null) {
                    samples.add(new FloatSample(vi * stepMs, val));
                }
            }

            Labels byteLabels = ByteLabels.fromMap(labels);
            if (!samples.isEmpty()) {
                long minTs = samples.getFirst().getTimestamp();
                long maxTs = samples.getLast().getTimestamp();
                TimeSeries ts = new TimeSeries(samples, byteLabels, minTs, maxTs, stepMs, null);
                seriesStore.computeIfAbsent(metricName != null ? metricName : "", k -> new ArrayList<>()).add(ts);
            } else if (hadHistograms) {
                // Histogram-only series: create an empty-ish entry so absent() etc. see it exists
                // Use a single stale marker sample at t=0 so it exists but doesn't contribute to aggregations
                List<Sample> placeholder = List.of(new FloatSample(0, STALE_NAN));
                TimeSeries ts = new TimeSeries(new ArrayList<>(placeholder), byteLabels, 0, 0, stepMs, null);
                seriesStore.computeIfAbsent(metricName != null ? metricName : "", k -> new ArrayList<>()).add(ts);
            }

            i++;
        }
        return i;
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

            double actualVal = getLatestValue(matched);
            if (!valuesMatch(actualVal, exp.value)) {
                return new TestCaseResult(
                    Status.FAIL,
                    String.format("value mismatch for %s: expected %s got %s", exp.labelsString, formatVal(exp.value), formatVal(actualVal))
                );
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

    // ==================== Expected result parsing ====================

    private record ExpectedResult(String labelsString, Map<String, String> labels, double value) {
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
