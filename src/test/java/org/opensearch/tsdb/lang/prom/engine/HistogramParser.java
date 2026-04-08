/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.lang.prom.engine;

import org.opensearch.tsdb.core.model.HistogramSample;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Parses Prometheus native histogram string format: {{schema:0 sum:5 count:4 buckets:[1 2 1]}}
 * Used by the test runner to load histogram data and parse expected results.
 */
public class HistogramParser {

    private HistogramParser() {}

    /**
     * Parse a histogram string like "{{schema:0 sum:5 count:4 buckets:[1 2 1]}}" into a HistogramSample.
     * Returns null if the string is not a valid histogram.
     */
    public static HistogramSample parse(String histStr, long timestamp) {
        if (histStr == null || !histStr.startsWith("{{") || !histStr.endsWith("}}")) {
            return null;
        }

        String inner = histStr.substring(2, histStr.length() - 2).trim();

        // Empty histogram
        if (inner.isEmpty()) {
            return HistogramSample.builder(timestamp).build();
        }

        HistogramSample.Builder builder = HistogramSample.builder(timestamp);

        // Parse key:value pairs
        int pos = 0;
        while (pos < inner.length()) {
            // Skip whitespace
            while (pos < inner.length() && Character.isWhitespace(inner.charAt(pos)))
                pos++;
            if (pos >= inner.length()) break;

            // Find key
            int colonPos = inner.indexOf(':', pos);
            if (colonPos < 0) break;
            String key = inner.substring(pos, colonPos).trim();
            pos = colonPos + 1;

            // Parse value
            if (pos < inner.length() && inner.charAt(pos) == '[') {
                // Array value
                int bracketEnd = inner.indexOf(']', pos);
                if (bracketEnd < 0) break;
                String arrayStr = inner.substring(pos + 1, bracketEnd).trim();
                double[] values = parseDoubleArray(arrayStr);
                pos = bracketEnd + 1;

                switch (key) {
                    case "buckets" -> builder.positiveBucketsWithOffset(values, getOffset(builder));
                    case "n_buckets" -> builder.negativeBucketsWithOffset(values, getNegOffset(builder));
                    case "custom_values" -> builder.customValues(values);
                }
            } else {
                // Scalar value — find end (next whitespace or end of string)
                int end = pos;
                while (end < inner.length() && !Character.isWhitespace(inner.charAt(end)))
                    end++;
                String valStr = inner.substring(pos, end).trim();
                pos = end;

                switch (key) {
                    case "schema" -> builder.schema(Integer.parseInt(valStr));
                    case "sum" -> builder.sum(parseDouble(valStr));
                    case "count" -> builder.count(parseDouble(valStr));
                    case "z_bucket" -> builder.zeroCount(parseDouble(valStr));
                    case "z_bucket_w" -> builder.zeroThreshold(parseDouble(valStr));
                    case "offset" -> setOffset(builder, Integer.parseInt(valStr));
                    case "n_offset" -> pendingNegOffset = Integer.parseInt(valStr);
                    case "counter_reset_hint" -> builder.counterResetHint(parseCounterResetHint(valStr));
                    // Ignore unknown keys
                }
            }
        }

        return builder.build();
    }

    // Track offset for the builder (hacky but works since we parse linearly)
    private static int pendingPosOffset = 0;
    private static int pendingNegOffset = 0;

    private static void setOffset(HistogramSample.Builder builder, int offset) {
        pendingPosOffset = offset;
        pendingNegOffset = offset;
    }

    private static int getOffset(HistogramSample.Builder builder) {
        int o = pendingPosOffset;
        pendingPosOffset = 0;
        return o;
    }

    private static int getNegOffset(HistogramSample.Builder builder) {
        int o = pendingNegOffset;
        pendingNegOffset = 0;
        return o;
    }

    /**
     * Parse a series of histogram values from a load line.
     * Handles patterns like:
     *   {{...}}           — single histogram
     *   {{...}}x10        — repeat 10 times
     *   {{...}}+{{...}}x5 — initial + incremental repeated 5 times
     *
     * Returns a list of HistogramSample objects at timestamps [0, stepMs, 2*stepMs, ...]
     */
    public static List<HistogramSample> parseLoadValues(String valueSpec, long stepMs) {
        List<HistogramSample> results = new ArrayList<>();
        if (valueSpec == null || valueSpec.isEmpty()) return results;

        valueSpec = valueSpec.trim();

        // Tokenize into individual histogram elements: each is {{...}} optionally followed by xN
        // Elements are separated by spaces or connected by + for increment patterns.
        // Examples:
        // "{{...}}" → one sample
        // "{{...}}x10" → 10 repeated samples
        // "{{...}}+{{...}}x5" → initial + 5 accumulated increments
        // "{{...}} {{...}}" → two independent samples
        // "{{...}} {{...}}+{{...}}x5" → one sample, then initial + 5 increments

        List<String> tokens = tokenizeHistogramSpec(valueSpec);

        long ts = 0;
        for (String token : tokens) {
            // Each token is either "{{...}}" or "{{...}}xN" or "{{...}}+{{...}}xN"
            List<String> incrementBlocks = splitHistogramBlocks(token);

            if (incrementBlocks.isEmpty()) continue;

            // First block is the initial value
            String initialBlock = incrementBlocks.get(0);
            int repeatCount = 0; // 0 means no xN suffix (just 1 sample)
            boolean hasXSuffix = false;
            String initialHist = initialBlock;

            Matcher xm = XN_PATTERN.matcher(initialBlock);
            if (xm.matches()) {
                initialHist = xm.group(1);
                repeatCount = Integer.parseInt(xm.group(2));
                hasXSuffix = true;
            }

            pendingPosOffset = 0;
            pendingNegOffset = 0;
            HistogramSample initial = parse(initialHist, 0);
            if (initial == null) continue;

            // xN means N+1 samples (like float "0x9" = 10 values), no suffix means 1 sample
            int initialCount = hasXSuffix ? repeatCount + 1 : 1;
            for (int i = 0; i < initialCount; i++) {
                results.add(withTimestamp(initial, ts));
                ts += stepMs;
            }

            // Process incremental blocks (if any): +{{B}}xN means N+1 additional accumulated samples
            for (int b = 1; b < incrementBlocks.size(); b++) {
                String block = incrementBlocks.get(b);
                int incrRepeat = 0;
                boolean incrHasX = false;
                String incrHist = block;

                Matcher im = XN_PATTERN.matcher(block);
                if (im.matches()) {
                    incrHist = im.group(1);
                    incrRepeat = Integer.parseInt(im.group(2));
                    incrHasX = true;
                }

                pendingPosOffset = 0;
                pendingNegOffset = 0;
                HistogramSample increment = parse(incrHist, 0);
                if (increment == null) continue;

                int incrCount = incrHasX ? incrRepeat + 1 : 1;
                HistogramSample current = results.getLast();
                for (int i = 0; i < incrCount; i++) {
                    current = current.add(increment);
                    results.add(withTimestamp(current, ts));
                    ts += stepMs;
                }
            }
        }

        return results;
    }

    private static final Pattern XN_PATTERN = Pattern.compile("^(\\{\\{.*?\\}\\})x(\\d+)$");

    /**
     * Tokenize a histogram spec into independent elements separated by spaces.
     * "{{A}} {{B}}+{{C}}x5" → ["{{A}}", "{{B}}+{{C}}x5"]
     * Respects {{ }} nesting and keeps +{{ connected.
     */
    private static List<String> tokenizeHistogramSpec(String spec) {
        List<String> tokens = new ArrayList<>();
        int depth = 0;
        int start = 0;
        for (int i = 0; i < spec.length(); i++) {
            char c = spec.charAt(i);
            if (c == '{') depth++;
            else if (c == '}') depth--;
            else if (Character.isWhitespace(c) && depth == 0) {
                String tok = spec.substring(start, i).trim();
                if (!tok.isEmpty()) tokens.add(tok);
                start = i + 1;
            }
        }
        if (start < spec.length()) {
            String tok = spec.substring(start).trim();
            if (!tok.isEmpty()) tokens.add(tok);
        }
        // Merge tokens connected by + : if token starts with +{{ merge with previous
        // Actually, the + connects within a single token like "{{A}}+{{B}}x5" — no spaces around +
        // But we also need to handle space before +{{...}} — unlikely in practice, so just return as-is
        return tokens;
    }

    /**
     * Split a histogram value specification into blocks separated by top-level '+'.
     * e.g., "{{...}}+{{...}}x5" → ["{{...}}", "{{...}}x5"]
     */
    private static List<String> splitHistogramBlocks(String spec) {
        List<String> blocks = new ArrayList<>();
        int depth = 0;
        int start = 0;
        for (int i = 0; i < spec.length(); i++) {
            char c = spec.charAt(i);
            if (c == '{') depth++;
            else if (c == '}') depth--;
            else if (c == '+' && depth == 0 && i + 1 < spec.length() && spec.charAt(i + 1) == '{') {
                blocks.add(spec.substring(start, i).trim());
                start = i + 1;
            }
        }
        if (start < spec.length()) {
            blocks.add(spec.substring(start).trim());
        }
        return blocks;
    }

    private static HistogramSample withTimestamp(HistogramSample h, long ts) {
        return new HistogramSample(
            ts,
            h.getSchema(),
            h.getSum(),
            h.getCount(),
            h.getZeroCount(),
            h.getZeroThreshold(),
            h.getPositiveSpans(),
            h.getPositiveBuckets(),
            h.getNegativeSpans(),
            h.getNegativeBuckets(),
            h.getCustomValues(),
            h.getCounterResetHint()
        );
    }

    private static double[] parseDoubleArray(String arrayStr) {
        if (arrayStr == null || arrayStr.isEmpty()) return new double[0];
        String[] parts = arrayStr.trim().split("\\s+");
        double[] result = new double[parts.length];
        for (int i = 0; i < parts.length; i++) {
            result[i] = parseDouble(parts[i]);
        }
        return result;
    }

    private static HistogramSample.CounterResetHint parseCounterResetHint(String s) {
        return switch (s.toLowerCase()) {
            case "gauge" -> HistogramSample.CounterResetHint.NOT_COUNTER;
            case "reset" -> HistogramSample.CounterResetHint.COUNTER_RESET;
            case "not_reset" -> HistogramSample.CounterResetHint.NO_COUNTER_RESET;
            default -> HistogramSample.CounterResetHint.UNKNOWN;
        };
    }

    private static double parseDouble(String s) {
        if ("NaN".equals(s)) return Double.NaN;
        if ("+Inf".equals(s) || "Inf".equals(s)) return Double.POSITIVE_INFINITY;
        if ("-Inf".equals(s)) return Double.NEGATIVE_INFINITY;
        return Double.parseDouble(s);
    }

    /**
     * Extract the histogram portion from a line. Returns the {{...}} string or null.
     */
    public static String extractHistogramSpec(String line) {
        int start = line.indexOf("{{");
        if (start < 0) return null;
        // Find the matching end — account for nested {{ }}
        int depth = 0;
        for (int i = start; i < line.length() - 1; i++) {
            if (line.charAt(i) == '{' && line.charAt(i + 1) == '{') {
                depth++;
                i++; // skip second {
            } else if (line.charAt(i) == '}' && line.charAt(i + 1) == '}') {
                depth--;
                if (depth == 0) {
                    return line.substring(start, i + 2);
                }
                i++; // skip second }
            }
        }
        return null;
    }

    /**
     * Extract the full histogram value spec from a line (including xN and +{{...}}xN suffixes).
     */
    public static String extractFullHistogramSpec(String line) {
        int start = line.indexOf("{{");
        if (start < 0) return null;
        return line.substring(start).trim();
    }
}
