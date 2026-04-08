/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.lang.prom.engine.functions;

import org.opensearch.tsdb.core.model.ByteLabels;
import org.opensearch.tsdb.core.model.FloatSample;
import org.opensearch.tsdb.core.model.HistogramSample;
import org.opensearch.tsdb.core.model.Labels;
import org.opensearch.tsdb.core.model.Sample;
import org.opensearch.tsdb.core.model.SampleList;
import org.opensearch.tsdb.lang.prom.common.FunctionType;
import org.opensearch.tsdb.lang.prom.common.MatcherType;
import org.opensearch.tsdb.lang.prom.engine.EvalParams;
import org.opensearch.tsdb.lang.prom.engine.PromQLResult;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.FetchPlanNode;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.PromPlanNode;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.SubqueryPlanNode;
import org.opensearch.tsdb.query.aggregator.TimeSeries;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Miscellaneous functions: absent, changes, delta, deriv, resets, clamp, clamp_min, clamp_max.
 */
public class MiscFunctions {

    private MiscFunctions() {}

    public static void register(FunctionRegistry registry) {
        registry.register(FunctionType.ABSENT, MiscFunctions::absent);
        registry.register(FunctionType.CHANGES, MiscFunctions::changes);
        registry.register(FunctionType.DELTA, MiscFunctions::delta);
        registry.register(FunctionType.DERIV, MiscFunctions::deriv);
        registry.register(FunctionType.RESETS, MiscFunctions::resets);
        registry.register(FunctionType.CLAMP, MiscFunctions::clamp);
        registry.register(FunctionType.CLAMP_MIN, MiscFunctions::clampMin);
        registry.register(FunctionType.CLAMP_MAX, MiscFunctions::clampMax);
    }

    private static PromQLResult absent(List<PromQLResult> children, List<PromPlanNode> childNodes, EvalParams params) {
        if (children.isEmpty() || children.getFirst().getSeries().isEmpty()) {
            // Only extract labels if the direct child is a FetchPlanNode (raw selector)
            // For wrapped expressions like absent(sum(...)), return empty labels
            Labels absentLabels;
            if (!childNodes.isEmpty() && childNodes.getFirst() instanceof FetchPlanNode) {
                absentLabels = extractAbsentLabels(childNodes);
            } else {
                absentLabels = ByteLabels.emptyLabels();
            }
            long[] timestamps = params.evalTimestamps();
            List<Sample> samples = new ArrayList<>();
            for (long ts : timestamps) {
                samples.add(new FloatSample(ts, 1.0));
            }
            return PromQLResult.vector(
                List.of(new TimeSeries(samples, absentLabels, params.startMs(), params.endMs(), params.stepMs(), null))
            );
        }
        return PromQLResult.empty();
    }

    /**
     * Extract labels from FetchPlanNode matchers for absent() output.
     * Only equality matchers are included. If a label has multiple matchers
     * or non-equality matchers, it is excluded. The __name__ label is excluded.
     */
    private static Labels extractAbsentLabels(List<PromPlanNode> childNodes) {
        FetchPlanNode fetchNode = findFetchNode(childNodes);
        if (fetchNode == null) return ByteLabels.emptyLabels();

        List<FetchPlanNode.LabelMatcherInfo> matchers = fetchNode.getLabelMatcherList();
        Map<String, String> labels = new LinkedHashMap<>();
        Map<String, Integer> equalityCounts = new LinkedHashMap<>();

        for (FetchPlanNode.LabelMatcherInfo m : matchers) {
            if ("__name__".equals(m.getLabelName())) continue;
            if (m.getMatcherType() == MatcherType.EQUAL) {
                equalityCounts.merge(m.getLabelName(), 1, Integer::sum);
                labels.put(m.getLabelName(), m.getValue());
            } else {
                // Non-equality matcher: mark label as excluded
                equalityCounts.put(m.getLabelName(), -1);
            }
        }

        // Only keep labels with exactly one equality matcher and no non-equality matchers
        Map<String, String> result = new LinkedHashMap<>();
        for (Map.Entry<String, String> e : labels.entrySet()) {
            Integer count = equalityCounts.get(e.getKey());
            if (count != null && count == 1) {
                result.put(e.getKey(), e.getValue());
            }
        }

        return ByteLabels.fromMap(result);
    }

    private static FetchPlanNode findFetchNode(List<PromPlanNode> nodes) {
        if (nodes == null) return null;
        for (PromPlanNode node : nodes) {
            if (node instanceof FetchPlanNode fn) return fn;
            // Recurse into children
            if (node.getChildren() != null) {
                FetchPlanNode found = findFetchNode(node.getChildren());
                if (found != null) return found;
            }
        }
        return null;
    }

    private static PromQLResult changes(List<PromQLResult> children, List<PromPlanNode> childNodes, EvalParams params) {
        return rangeFunc(children, childNodes, params, windowSamples -> {
            int count = 0;
            for (int i = 1; i < windowSamples.size(); i++) {
                Sample prevSample = windowSamples.get(i - 1);
                Sample currSample = windowSamples.get(i);
                boolean prevIsHist = prevSample instanceof HistogramSample;
                boolean currIsHist = currSample instanceof HistogramSample;

                if (prevIsHist != currIsHist) {
                    // Transition between float and histogram counts as a change
                    count++;
                } else if (currIsHist) {
                    // Both are histograms: compare content (ignoring timestamp)
                    if (!((HistogramSample) currSample).contentEquals((HistogramSample) prevSample)) {
                        count++;
                    }
                } else {
                    // Both are floats
                    double prev = prevSample.getValue();
                    double curr = currSample.getValue();
                    // In Prometheus, NaN != NaN counts as a change
                    if (Double.isNaN(prev) != Double.isNaN(curr) || (!Double.isNaN(prev) && prev != curr)) {
                        count++;
                    }
                }
            }
            return (double) count;
        });
    }

    private static PromQLResult delta(List<PromQLResult> children, List<PromPlanNode> childNodes, EvalParams params) {
        if (children.isEmpty()) return PromQLResult.empty();

        long rangeMs = EvalParams.DEFAULT_LOOKBACK_DELTA_MS;
        Long deltaAtMs = null;
        long deltaOffsetMs = 0;
        if (!childNodes.isEmpty()) {
            PromPlanNode first = childNodes.getFirst();
            if (first instanceof FetchPlanNode fetchNode) {
                if (fetchNode.getRangeMs() != null) rangeMs = fetchNode.getRangeMs();
                if (fetchNode.getAtTimestamp() != null) deltaAtMs = (long) (fetchNode.getAtTimestamp() * 1000);
                deltaOffsetMs = fetchNode.getOffsetMs();
            } else if (first instanceof SubqueryPlanNode subNode) {
                rangeMs = subNode.getRangeMs();
                if (subNode.getAtTimestamp() != null) deltaAtMs = (long) (subNode.getAtTimestamp() * 1000);
                deltaOffsetMs = subNode.getOffsetMs();
            }
        }

        long[] evalTimestamps = params.evalTimestamps();
        List<TimeSeries> input = children.getFirst().getSeries();
        List<TimeSeries> result = new ArrayList<>();

        for (TimeSeries ts : input) {
            List<Sample> resultSamples = new ArrayList<>();

            for (long evalTime : evalTimestamps) {
                long effectiveEval = (deltaAtMs != null) ? (deltaAtMs - deltaOffsetMs) : evalTime;
                long rangeStart = effectiveEval - rangeMs;
                long rangeEnd = effectiveEval;
                List<Sample> windowSamples = RateFunctions.getSamplesInWindow(ts.getSamples(), rangeStart, rangeEnd);
                if (windowSamples.size() < 2) continue;

                Sample firstSample = windowSamples.getFirst();
                Sample lastSample = windowSamples.getLast();

                // Handle histogram delta
                if (lastSample instanceof HistogramSample lastH && firstSample instanceof HistogramSample firstH) {
                    HistogramSample diff = lastH.subtract(firstH);

                    // Apply Prometheus extrapolation to histogram
                    double durationToStart = (firstSample.getTimestamp() - rangeStart) / 1000.0;
                    double durationToEnd = (rangeEnd - lastSample.getTimestamp()) / 1000.0;
                    double sampledInterval = (lastSample.getTimestamp() - firstSample.getTimestamp()) / 1000.0;
                    if (sampledInterval == 0) continue;

                    // Count only histogram samples for interval calculation
                    int histCount = 0;
                    for (Sample s : windowSamples) {
                        if (s instanceof HistogramSample) histCount++;
                    }
                    if (histCount < 2) continue;

                    double averageDurationBetweenSamples = sampledInterval / (histCount - 1);
                    double extrapolationThreshold = averageDurationBetweenSamples * 1.1;
                    double extrapolateToInterval = sampledInterval;

                    if (durationToStart < extrapolationThreshold) {
                        extrapolateToInterval += durationToStart;
                    } else {
                        extrapolateToInterval += averageDurationBetweenSamples / 2;
                    }

                    if (durationToEnd < extrapolationThreshold) {
                        extrapolateToInterval += durationToEnd;
                    } else {
                        extrapolateToInterval += averageDurationBetweenSamples / 2;
                    }

                    double factor = extrapolateToInterval / sampledInterval;
                    HistogramSample extrapolated = diff.multiply(factor);

                    resultSamples.add(
                        new HistogramSample(
                            evalTime,
                            extrapolated.getSchema(),
                            extrapolated.getSum(),
                            extrapolated.getCount(),
                            extrapolated.getZeroCount(),
                            extrapolated.getZeroThreshold(),
                            extrapolated.getPositiveSpans(),
                            extrapolated.getPositiveBuckets(),
                            extrapolated.getNegativeSpans(),
                            extrapolated.getNegativeBuckets(),
                            extrapolated.getCustomValues(),
                            extrapolated.getCounterResetHint()
                        )
                    );
                    continue;
                }

                // Mixed float/histogram: skip (Prometheus produces empty for mixed input)
                if (lastSample instanceof HistogramSample || firstSample instanceof HistogramSample) {
                    continue;
                }

                double resultValue = lastSample.getValue() - firstSample.getValue();

                // Apply Prometheus extrapolation (same as rate but without counter reset handling and not per-second)
                double durationToStart = (firstSample.getTimestamp() - rangeStart) / 1000.0;
                double durationToEnd = (rangeEnd - lastSample.getTimestamp()) / 1000.0;
                double sampledInterval = (lastSample.getTimestamp() - firstSample.getTimestamp()) / 1000.0;

                if (sampledInterval == 0) continue;

                double averageDurationBetweenSamples = sampledInterval / (windowSamples.size() - 1);
                double extrapolationThreshold = averageDurationBetweenSamples * 1.1;
                double extrapolateToInterval = sampledInterval;

                if (durationToStart < extrapolationThreshold) {
                    extrapolateToInterval += durationToStart;
                } else {
                    extrapolateToInterval += averageDurationBetweenSamples / 2;
                }

                if (durationToEnd < extrapolationThreshold) {
                    extrapolateToInterval += durationToEnd;
                } else {
                    extrapolateToInterval += averageDurationBetweenSamples / 2;
                }

                double factor = extrapolateToInterval / sampledInterval;
                resultValue *= factor;

                resultSamples.add(new FloatSample(evalTime, resultValue));
            }

            if (!resultSamples.isEmpty()) {
                result.add(new TimeSeries(resultSamples, ts.getLabels(), params.startMs(), params.endMs(), params.stepMs(), ts.getAlias()));
            }
        }

        return PromQLResult.matrix(result);
    }

    private static PromQLResult deriv(List<PromQLResult> children, List<PromPlanNode> childNodes, EvalParams params) {
        return rangeFunc(children, childNodes, params, windowSamples -> {
            // Filter out histogram samples for deriv
            List<Sample> floatSamples = new ArrayList<>();
            for (Sample s : windowSamples) {
                if (!(s instanceof HistogramSample)) {
                    floatSamples.add(s);
                }
            }
            if (floatSamples.size() < 2) return null;
            // Simple linear regression slope
            int n = floatSamples.size();
            double sumX = 0, sumY = 0, sumXY = 0, sumX2 = 0;
            double baseTime = floatSamples.getFirst().getTimestamp() / 1000.0;
            for (Sample s : floatSamples) {
                double x = s.getTimestamp() / 1000.0 - baseTime;
                double y = s.getValue();
                sumX += x;
                sumY += y;
                sumXY += x * y;
                sumX2 += x * x;
            }
            double denominator = n * sumX2 - sumX * sumX;
            if (denominator == 0) return 0.0;
            return (n * sumXY - sumX * sumY) / denominator;
        });
    }

    private static PromQLResult resets(List<PromQLResult> children, List<PromPlanNode> childNodes, EvalParams params) {
        return rangeFunc(children, childNodes, params, windowSamples -> {
            int count = 0;
            for (int i = 1; i < windowSamples.size(); i++) {
                Sample prevSample = windowSamples.get(i - 1);
                Sample currSample = windowSamples.get(i);
                boolean prevIsHist = prevSample instanceof HistogramSample;
                boolean currIsHist = currSample instanceof HistogramSample;

                if (prevIsHist != currIsHist) {
                    // Type change (float→histogram or histogram→float) counts as a reset
                    count++;
                } else if (currIsHist) {
                    // Both histograms: check counter reset hint or any bucket/count decrease
                    HistogramSample currH = (HistogramSample) currSample;
                    HistogramSample prevH = (HistogramSample) prevSample;
                    if (currH.getCounterResetHint() == HistogramSample.CounterResetHint.COUNTER_RESET || currH.detectReset(prevH)) {
                        count++;
                    }
                } else {
                    // Both floats: standard reset detection
                    if (currSample.getValue() < prevSample.getValue()) {
                        count++;
                    }
                }
            }
            return (double) count;
        });
    }

    private static PromQLResult clamp(List<PromQLResult> children, List<PromPlanNode> childNodes, EvalParams params) {
        if (children.size() < 3) throw new IllegalArgumentException("clamp requires 3 arguments");
        double minVal = children.get(1).isScalar() ? children.get(1).getScalarValue() : Double.NEGATIVE_INFINITY;
        double maxVal = children.get(2).isScalar() ? children.get(2).getScalarValue() : Double.POSITIVE_INFINITY;
        return applyClamp(children.getFirst(), minVal, maxVal);
    }

    private static PromQLResult clampMin(List<PromQLResult> children, List<PromPlanNode> childNodes, EvalParams params) {
        if (children.size() < 2) throw new IllegalArgumentException("clamp_min requires 2 arguments");
        double minVal = children.get(1).isScalar() ? children.get(1).getScalarValue() : 0;
        return applyClamp(children.getFirst(), minVal, Double.POSITIVE_INFINITY);
    }

    private static PromQLResult clampMax(List<PromQLResult> children, List<PromPlanNode> childNodes, EvalParams params) {
        if (children.size() < 2) throw new IllegalArgumentException("clamp_max requires 2 arguments");
        double maxVal = children.get(1).isScalar() ? children.get(1).getScalarValue() : 0;
        return applyClamp(children.getFirst(), Double.NEGATIVE_INFINITY, maxVal);
    }

    private static PromQLResult applyClamp(PromQLResult input, double minVal, double maxVal) {
        if (minVal > maxVal) return PromQLResult.empty();
        List<TimeSeries> result = new ArrayList<>();
        for (TimeSeries ts : input.getSeries()) {
            List<Sample> newSamples = new ArrayList<>();
            SampleList samples = ts.getSamples();
            for (Sample sample : samples) {
                if (sample instanceof HistogramSample) {
                    continue;  // Skip histogram samples
                }
                double clamped = Math.max(minVal, Math.min(maxVal, sample.getValue()));
                newSamples.add(new FloatSample(sample.getTimestamp(), clamped));
            }
            if (newSamples.isEmpty()) {
                continue;  // Skip series with only histogram samples
            }
            result.add(new TimeSeries(newSamples, ts.getLabels(), ts.getMinTimestamp(), ts.getMaxTimestamp(), ts.getStep(), ts.getAlias()));
        }
        return PromQLResult.vector(result);
    }

    @FunctionalInterface
    private interface WindowReducer {
        /**
         * Reduces a window of samples to a single value.
         * Return null to skip this timestamp (e.g., no valid samples for computation).
         */
        Double reduce(List<Sample> windowSamples);
    }

    private static PromQLResult rangeFunc(
        List<PromQLResult> children,
        List<PromPlanNode> childNodes,
        EvalParams params,
        WindowReducer reducer
    ) {
        if (children.isEmpty()) return PromQLResult.empty();

        long rangeMs = EvalParams.DEFAULT_LOOKBACK_DELTA_MS;
        Long atMs = null;
        long offsetMs = 0;
        if (!childNodes.isEmpty()) {
            PromPlanNode first = childNodes.getFirst();
            if (first instanceof FetchPlanNode fetchNode) {
                if (fetchNode.getRangeMs() != null) rangeMs = fetchNode.getRangeMs();
                if (fetchNode.getAtTimestamp() != null) atMs = (long) (fetchNode.getAtTimestamp() * 1000);
                offsetMs = fetchNode.getOffsetMs();
            } else if (first instanceof SubqueryPlanNode subNode) {
                rangeMs = subNode.getRangeMs();
                if (subNode.getAtTimestamp() != null) atMs = (long) (subNode.getAtTimestamp() * 1000);
                offsetMs = subNode.getOffsetMs();
            }
        }

        long[] evalTimestamps = params.evalTimestamps();
        List<TimeSeries> input = children.getFirst().getSeries();
        List<TimeSeries> result = new ArrayList<>();

        for (TimeSeries ts : input) {
            List<Sample> resultSamples = new ArrayList<>();

            for (long evalTime : evalTimestamps) {
                long effectiveEval = (atMs != null) ? (atMs - offsetMs) : (evalTime - offsetMs);
                List<Sample> windowSamples = RateFunctions.getSamplesInWindow(ts.getSamples(), effectiveEval - rangeMs, effectiveEval);
                if (windowSamples.isEmpty()) continue;

                Double val = reducer.reduce(windowSamples);
                if (val == null) continue;
                resultSamples.add(new FloatSample(evalTime, val));
            }

            if (!resultSamples.isEmpty()) {
                result.add(new TimeSeries(resultSamples, ts.getLabels(), params.startMs(), params.endMs(), params.stepMs(), ts.getAlias()));
            }
        }

        return PromQLResult.matrix(result);
    }
}
