/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.lang.prom.engine.functions;

import org.opensearch.tsdb.core.model.FloatSample;
import org.opensearch.tsdb.core.model.HistogramSample;
import org.opensearch.tsdb.core.model.Sample;
import org.opensearch.tsdb.lang.prom.common.FunctionType;
import org.opensearch.tsdb.lang.prom.engine.EvalParams;
import org.opensearch.tsdb.lang.prom.engine.PromQLResult;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.FetchPlanNode;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.PromPlanNode;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.SubqueryPlanNode;
import org.opensearch.tsdb.query.aggregator.TimeSeries;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.ToDoubleFunction;

/**
 * Aggregation-over-time functions: avg_over_time, sum_over_time, min_over_time, etc.
 * Each takes a range vector and reduces samples in each window to a single value.
 */
public class AggOverTimeFunctions {

    private AggOverTimeFunctions() {}

    public static void register(FunctionRegistry registry) {
        registry.register(FunctionType.AVG_OVER_TIME, histogramAwareOverTime(true));
        registry.register(FunctionType.SUM_OVER_TIME, histogramAwareOverTime(false));
        // min/max ignore NaN
        registry.register(FunctionType.MIN_OVER_TIME, aggOverTimeRaw(true, vals -> {
            double min = Double.POSITIVE_INFINITY;
            boolean hasNonNaN = false;
            for (Double v : vals) {
                if (Double.isNaN(v)) continue;
                hasNonNaN = true;
                if (v < min) min = v;
            }
            return hasNonNaN ? min : Double.NaN;
        }));
        registry.register(FunctionType.MAX_OVER_TIME, aggOverTimeRaw(true, vals -> {
            double max = Double.NEGATIVE_INFINITY;
            boolean hasNonNaN = false;
            for (Double v : vals) {
                if (Double.isNaN(v)) continue;
                hasNonNaN = true;
                if (v > max) max = v;
            }
            return hasNonNaN ? max : Double.NaN;
        }));
        // count_over_time counts ALL samples including NaN and histograms
        registry.register(FunctionType.COUNT_OVER_TIME, aggOverTimeRaw(false, vals -> (double) vals.size()));
        // last_over_time returns last sample (float or histogram)
        registry.register(FunctionType.LAST_OVER_TIME, lastOverTime());
        registry.register(FunctionType.PRESENT_OVER_TIME, aggOverTimeRaw(false, vals -> 1.0));
        registry.register(FunctionType.STDDEV_OVER_TIME, aggOverTimeRaw(true, vals -> {
            if (vals.stream().anyMatch(v -> Double.isNaN(v))) return Double.NaN;
            double m = 0, s = 0;
            for (int i = 0; i < vals.size(); i++) {
                double delta = vals.get(i) - m;
                m += delta / (i + 1);
                s += delta * (vals.get(i) - m);
            }
            return Math.sqrt(s / vals.size());
        }));
        registry.register(FunctionType.STDVAR_OVER_TIME, aggOverTimeRaw(true, vals -> {
            if (vals.stream().anyMatch(v -> Double.isNaN(v))) return Double.NaN;
            double m = 0, s = 0;
            for (int i = 0; i < vals.size(); i++) {
                double delta = vals.get(i) - m;
                m += delta / (i + 1);
                s += delta * (vals.get(i) - m);
            }
            return s / vals.size();
        }));
        registry.register(FunctionType.QUANTILE_OVER_TIME, AggOverTimeFunctions::quantileOverTime);
    }

    /**
     * Histogram-aware sum/avg_over_time.
     * - All floats: standard float sum/avg
     * - All histograms: histogram sum (and divide by count for avg)
     * - Mixed: produce no result (Prometheus emits a warning)
     */
    private static PromQLFunction histogramAwareOverTime(boolean isAvg) {
        return (children, childNodes, params) -> {
            if (children.isEmpty()) return PromQLResult.empty();
            long rangeMs = getRangeMs(childNodes);
            long[] evalTimestamps = params.evalTimestamps();
            Long atMs = getAtTimestampMs(childNodes);
            long offsetMs = getOffsetMs(childNodes);

            List<TimeSeries> input = children.getFirst().getSeries();
            List<TimeSeries> result = new ArrayList<>();

            for (TimeSeries ts : input) {
                List<Sample> resultSamples = new ArrayList<>();

                for (long evalTime : evalTimestamps) {
                    long effectiveEval = (atMs != null) ? (atMs - offsetMs) : (evalTime - offsetMs);
                    List<Sample> windowSamples = RateFunctions.getSamplesInWindow(ts.getSamples(), effectiveEval - rangeMs, effectiveEval);
                    if (windowSamples.isEmpty()) continue;

                    // Classify samples
                    List<Double> floatValues = new ArrayList<>();
                    List<HistogramSample> histSamples = new ArrayList<>();
                    for (Sample s : windowSamples) {
                        if (s instanceof HistogramSample hs) {
                            histSamples.add(hs);
                        } else {
                            floatValues.add(s.getValue());
                        }
                    }

                    if (!floatValues.isEmpty() && !histSamples.isEmpty()) {
                        // Mixed: skip (Prometheus produces empty for mixed input)
                        continue;
                    }

                    if (!histSamples.isEmpty()) {
                        // All histograms: sum them
                        HistogramSample sum = histSamples.getFirst();
                        for (int i = 1; i < histSamples.size(); i++) {
                            sum = sum.add(histSamples.get(i));
                        }
                        if (isAvg) {
                            sum = sum.divide(histSamples.size());
                        }
                        resultSamples.add(
                            new HistogramSample(
                                evalTime,
                                sum.getSchema(),
                                sum.getSum(),
                                sum.getCount(),
                                sum.getZeroCount(),
                                sum.getZeroThreshold(),
                                sum.getPositiveSpans(),
                                sum.getPositiveBuckets(),
                                sum.getNegativeSpans(),
                                sum.getNegativeBuckets(),
                                sum.getCustomValues(),
                                sum.getCounterResetHint()
                            )
                        );
                    } else {
                        // All floats
                        double val;
                        if (isAvg) {
                            double sum = kahanSum(floatValues);
                            if (Double.isInfinite(sum) && floatValues.stream().noneMatch(v -> Double.isInfinite(v))) {
                                val = incrementalMean(floatValues);
                            } else {
                                val = sum / floatValues.size();
                            }
                        } else {
                            val = kahanSum(floatValues);
                        }
                        resultSamples.add(new FloatSample(evalTime, val));
                    }
                }

                if (!resultSamples.isEmpty()) {
                    result.add(
                        new TimeSeries(resultSamples, ts.getLabels(), params.startMs(), params.endMs(), params.stepMs(), ts.getAlias())
                    );
                }
            }

            return PromQLResult.matrix(result);
        };
    }

    /**
     * last_over_time: returns the last sample (preserves histogram if it's the last).
     */
    private static PromQLFunction lastOverTime() {
        return (children, childNodes, params) -> {
            if (children.isEmpty()) return PromQLResult.empty();
            long rangeMs = getRangeMs(childNodes);
            long[] evalTimestamps = params.evalTimestamps();
            Long atMs = getAtTimestampMs(childNodes);
            long offsetMs = getOffsetMs(childNodes);

            List<TimeSeries> input = children.getFirst().getSeries();
            List<TimeSeries> result = new ArrayList<>();

            for (TimeSeries ts : input) {
                List<Sample> resultSamples = new ArrayList<>();

                for (long evalTime : evalTimestamps) {
                    long effectiveEval = (atMs != null) ? (atMs - offsetMs) : (evalTime - offsetMs);
                    List<Sample> windowSamples = RateFunctions.getSamplesInWindow(ts.getSamples(), effectiveEval - rangeMs, effectiveEval);
                    if (windowSamples.isEmpty()) continue;

                    Sample lastSample = windowSamples.getLast();
                    if (lastSample instanceof HistogramSample hs) {
                        resultSamples.add(
                            new HistogramSample(
                                evalTime,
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
                    } else {
                        resultSamples.add(new FloatSample(evalTime, lastSample.getValue()));
                    }
                }

                if (!resultSamples.isEmpty()) {
                    result.add(
                        new TimeSeries(resultSamples, ts.getLabels(), params.startMs(), params.endMs(), params.stepMs(), ts.getAlias())
                    );
                }
            }

            return PromQLResult.matrix(result);
        };
    }

    /**
     * Agg-over-time variant that passes ALL values including NaN to the reducer.
     * The reducer is responsible for NaN handling.
     *
     * @param skipHistograms if true, histogram samples are filtered out before value extraction.
     *                       If all samples in a window are histograms, that window produces no result.
     */
    private static PromQLFunction aggOverTimeRaw(boolean skipHistograms, ToDoubleFunction<List<Double>> reducer) {
        return (children, childNodes, params) -> {
            if (children.isEmpty()) return PromQLResult.empty();
            long rangeMs = getRangeMs(childNodes);
            long[] evalTimestamps = params.evalTimestamps();
            Long atMs = getAtTimestampMs(childNodes);
            long offsetMs = getOffsetMs(childNodes);

            List<TimeSeries> input = children.getFirst().getSeries();
            List<TimeSeries> result = new ArrayList<>();

            for (TimeSeries ts : input) {
                List<Sample> resultSamples = new ArrayList<>();

                for (long evalTime : evalTimestamps) {
                    // @ modifier overrides eval time for windowing; offset applied on top
                    long effectiveEval = (atMs != null) ? (atMs - offsetMs) : (evalTime - offsetMs);

                    List<Sample> windowSamples = RateFunctions.getSamplesInWindow(ts.getSamples(), effectiveEval - rangeMs, effectiveEval);

                    if (windowSamples.isEmpty()) continue;

                    List<Double> values = new ArrayList<>();
                    for (Sample s : windowSamples) {
                        if (skipHistograms && s instanceof HistogramSample) {
                            continue;  // Skip histogram samples for float-only aggregations
                        }
                        values.add(s.getValue());
                    }

                    if (values.isEmpty()) continue;  // All samples were histograms

                    double val = reducer.applyAsDouble(values);
                    resultSamples.add(new FloatSample(evalTime, val));
                }

                if (!resultSamples.isEmpty()) {
                    result.add(
                        new TimeSeries(resultSamples, ts.getLabels(), params.startMs(), params.endMs(), params.stepMs(), ts.getAlias())
                    );
                }
            }

            return PromQLResult.matrix(result);
        };
    }

    /**
     * Agg-over-time variant that includes NaN values (NaN propagates through the result).
     */
    @SuppressWarnings("unused")
    private static PromQLFunction aggOverTimeWithNaN(ToDoubleFunction<List<Double>> reducer) {
        return (children, childNodes, params) -> {
            if (children.isEmpty()) return PromQLResult.empty();
            long rangeMs = getRangeMs(childNodes);
            long[] evalTimestamps = params.evalTimestamps();

            List<TimeSeries> input = children.getFirst().getSeries();
            List<TimeSeries> result = new ArrayList<>();

            for (TimeSeries ts : input) {
                List<Sample> resultSamples = new ArrayList<>();

                for (long evalTime : evalTimestamps) {
                    List<Sample> windowSamples = RateFunctions.getSamplesInWindow(ts.getSamples(), evalTime - rangeMs, evalTime);

                    if (windowSamples.isEmpty()) continue;

                    // Include all values including NaN
                    List<Double> values = new ArrayList<>();
                    for (Sample s : windowSamples) {
                        values.add(s.getValue());
                    }

                    if (values.isEmpty()) continue;

                    // If any value is NaN, result is NaN
                    boolean hasNaN = values.stream().anyMatch(v -> Double.isNaN(v));
                    double val;
                    if (hasNaN) {
                        val = Double.NaN;
                    } else {
                        val = reducer.applyAsDouble(values);
                    }
                    resultSamples.add(new FloatSample(evalTime, val));
                }

                if (!resultSamples.isEmpty()) {
                    result.add(
                        new TimeSeries(resultSamples, ts.getLabels(), params.startMs(), params.endMs(), params.stepMs(), ts.getAlias())
                    );
                }
            }

            return PromQLResult.matrix(result);
        };
    }

    private static PromQLFunction aggOverTime(ToDoubleFunction<List<Double>> reducer) {
        return (children, childNodes, params) -> {
            if (children.isEmpty()) return PromQLResult.empty();
            long rangeMs = getRangeMs(childNodes);
            long[] evalTimestamps = params.evalTimestamps();

            List<TimeSeries> input = children.getFirst().getSeries();
            List<TimeSeries> result = new ArrayList<>();

            for (TimeSeries ts : input) {
                List<Sample> resultSamples = new ArrayList<>();

                for (long evalTime : evalTimestamps) {
                    List<Sample> windowSamples = RateFunctions.getSamplesInWindow(ts.getSamples(), evalTime - rangeMs, evalTime);

                    if (windowSamples.isEmpty()) continue;

                    List<Double> values = new ArrayList<>();
                    for (Sample s : windowSamples) {
                        if (!Double.isNaN(s.getValue())) {
                            values.add(s.getValue());
                        }
                    }

                    if (values.isEmpty()) continue;

                    double val = reducer.applyAsDouble(values);
                    resultSamples.add(new FloatSample(evalTime, val));
                }

                if (!resultSamples.isEmpty()) {
                    result.add(
                        new TimeSeries(resultSamples, ts.getLabels(), params.startMs(), params.endMs(), params.stepMs(), ts.getAlias())
                    );
                }
            }

            return PromQLResult.matrix(result);
        };
    }

    private static PromQLResult quantileOverTime(List<PromQLResult> children, List<PromPlanNode> childNodes, EvalParams params) {
        if (children.size() < 2) {
            throw new IllegalArgumentException("quantile_over_time requires 2 arguments");
        }

        double phi = children.getFirst().isScalar() ? children.getFirst().getScalarValue() : 0.5;
        List<TimeSeries> input = children.get(1).getSeries();
        List<PromPlanNode> rangeNodes = childNodes.size() > 1 ? childNodes.subList(1, childNodes.size()) : childNodes;
        long rangeMs = getRangeMs(rangeNodes);
        Long atMs = getAtTimestampMs(rangeNodes);
        long offsetMs = getOffsetMs(rangeNodes);
        long[] evalTimestamps = params.evalTimestamps();

        List<TimeSeries> result = new ArrayList<>();
        for (TimeSeries ts : input) {
            List<Sample> resultSamples = new ArrayList<>();

            for (long evalTime : evalTimestamps) {
                long effectiveEval = (atMs != null) ? (atMs - offsetMs) : (evalTime - offsetMs);
                List<Sample> windowSamples = RateFunctions.getSamplesInWindow(ts.getSamples(), effectiveEval - rangeMs, effectiveEval);

                if (windowSamples.isEmpty()) continue;

                List<Double> values = new ArrayList<>();
                for (Sample s : windowSamples) {
                    if (!Double.isNaN(s.getValue())) {
                        values.add(s.getValue());
                    }
                }
                if (values.isEmpty()) continue;

                Collections.sort(values);
                double val = percentile(values, phi);
                resultSamples.add(new FloatSample(evalTime, val));
            }

            if (!resultSamples.isEmpty()) {
                result.add(new TimeSeries(resultSamples, ts.getLabels(), params.startMs(), params.endMs(), params.stepMs(), ts.getAlias()));
            }
        }

        return PromQLResult.matrix(result);
    }

    private static double incrementalMean(List<Double> values) {
        double mean = 0;
        double compensate = 0;
        int count = 0;
        for (Double v : values) {
            count++;
            if (Double.isInfinite(mean)) {
                if (Double.isInfinite(v) && (mean > 0) == (v > 0)) continue;
                if (!Double.isInfinite(v) && !Double.isNaN(v)) continue;
            }
            double delta = v - (mean + compensate);
            double newMean = mean + delta / count;
            compensate = (newMean - mean) - delta / count;
            mean = newMean;
        }
        return mean;
    }

    /**
     * Kahan summation with interleaved positive/negative values to minimize overflow.
     */
    private static double kahanSum(List<Double> values) {
        if (values.isEmpty()) return 0;
        List<Double> neg = new java.util.ArrayList<>();
        List<Double> pos = new java.util.ArrayList<>();
        for (double v : values) {
            if (!Double.isNaN(v) && v < 0) neg.add(v);
            else pos.add(v);
        }
        double s = 0, c = 0;
        int ni = 0, pi = 0;
        while (ni < neg.size() || pi < pos.size()) {
            if (ni < neg.size()) {
                double[] r = kahanSumInc(neg.get(ni++), s, c);
                s = r[0];
                c = r[1];
            }
            if (pi < pos.size()) {
                double[] r = kahanSumInc(pos.get(pi++), s, c);
                s = r[0];
                c = r[1];
            }
        }
        return s + c;
    }

    private static double[] kahanSumInc(double v, double s, double c) {
        double t = s + v;
        if (Double.isInfinite(t)) {
            c = 0;
            if (!Double.isInfinite(s) && !Double.isNaN(s)) c = s;
            else if (!Double.isInfinite(v) && !Double.isNaN(v)) c = v;
        } else if (Math.abs(s) >= Math.abs(v)) {
            c += (s - t) + v;
        } else {
            c += (v - t) + s;
        }
        return new double[] { t, c };
    }

    private static long getRangeMs(List<PromPlanNode> childNodes) {
        if (!childNodes.isEmpty()) {
            PromPlanNode first = childNodes.getFirst();
            if (first instanceof FetchPlanNode fetchNode) {
                Long rangeMs = fetchNode.getRangeMs();
                if (rangeMs != null) return rangeMs;
            } else if (first instanceof SubqueryPlanNode subNode) {
                return subNode.getRangeMs();
            }
        }
        return EvalParams.DEFAULT_LOOKBACK_DELTA_MS;
    }

    /**
     * Extract @ modifier timestamp from child FetchPlanNode or SubqueryPlanNode.
     * Returns null if no @ modifier is set.
     */
    static Long getAtTimestampMs(List<PromPlanNode> childNodes) {
        if (!childNodes.isEmpty()) {
            PromPlanNode first = childNodes.getFirst();
            if (first instanceof FetchPlanNode fetchNode) {
                Double at = fetchNode.getAtTimestamp();
                if (at != null) return (long) (at * 1000);
            } else if (first instanceof SubqueryPlanNode subNode) {
                Double at = subNode.getAtTimestamp();
                if (at != null) return (long) (at * 1000);
            }
        }
        return null;
    }

    /**
     * Extract offset from child FetchPlanNode or SubqueryPlanNode.
     */
    static long getOffsetMs(List<PromPlanNode> childNodes) {
        if (!childNodes.isEmpty()) {
            PromPlanNode first = childNodes.getFirst();
            if (first instanceof FetchPlanNode fetchNode) {
                return fetchNode.getOffsetMs();
            } else if (first instanceof SubqueryPlanNode subNode) {
                return subNode.getOffsetMs();
            }
        }
        return 0;
    }

    private static double percentile(List<Double> sortedValues, double phi) {
        if (sortedValues.isEmpty()) return Double.NaN;
        if (phi < 0) return Double.NEGATIVE_INFINITY;
        if (phi > 1) return Double.POSITIVE_INFINITY;
        if (phi == 0) return sortedValues.getFirst();
        if (phi == 1) return sortedValues.getLast();
        double rank = phi * (sortedValues.size() - 1);
        int lower = (int) Math.floor(rank);
        int upper = (int) Math.ceil(rank);
        if (lower == upper) return sortedValues.get(lower);
        double weight = rank - lower;
        return sortedValues.get(lower) * (1 - weight) + sortedValues.get(upper) * weight;
    }
}
