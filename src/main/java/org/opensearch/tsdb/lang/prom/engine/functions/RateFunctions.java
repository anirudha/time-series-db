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
import org.opensearch.tsdb.core.model.SampleList;
import org.opensearch.tsdb.lang.prom.engine.EvalParams;
import org.opensearch.tsdb.lang.prom.engine.PromQLResult;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.FetchPlanNode;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.PromPlanNode;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.SubqueryPlanNode;
import org.opensearch.tsdb.query.aggregator.TimeSeries;

import java.util.ArrayList;
import java.util.List;

/**
 * Implements rate(), irate(), and increase() functions.
 * Ports the Prometheus extrapolatedRate() algorithm.
 */
public class RateFunctions {

    private RateFunctions() {}

    public static void register(FunctionRegistry registry) {
        registry.register(org.opensearch.tsdb.lang.prom.common.FunctionType.RATE, RateFunctions::rate);
        registry.register(org.opensearch.tsdb.lang.prom.common.FunctionType.IRATE, RateFunctions::irate);
        registry.register(org.opensearch.tsdb.lang.prom.common.FunctionType.INCREASE, RateFunctions::increase);
    }

    /**
     * rate() calculates the per-second average rate of increase of a counter.
     */
    private static PromQLResult rate(List<PromQLResult> children, List<PromPlanNode> childNodes, EvalParams params) {
        return extrapolatedRate(children, childNodes, params, true, true);
    }

    /**
     * increase() calculates the increase in value over the range.
     */
    private static PromQLResult increase(List<PromQLResult> children, List<PromPlanNode> childNodes, EvalParams params) {
        return extrapolatedRate(children, childNodes, params, true, false);
    }

    /**
     * irate() calculates the instant rate using only the last two samples.
     */
    private static PromQLResult irate(List<PromQLResult> children, List<PromPlanNode> childNodes, EvalParams params) {
        if (children.isEmpty()) {
            return PromQLResult.empty();
        }
        PromQLResult childResult = children.getFirst();
        List<TimeSeries> inputSeries = childResult.getSeries();
        List<TimeSeries> resultSeries = new ArrayList<>();

        long[] evalTimestamps = params.evalTimestamps();
        long rangeMs = getRangeMs(childNodes);

        Long irateAtMs = getAtTimestampMs(childNodes);
        long irateOffsetMs = getOffsetMs(childNodes);

        for (TimeSeries ts : inputSeries) {
            List<Sample> resultSamples = new ArrayList<>();

            for (long evalTime : evalTimestamps) {
                long irateEffective = (irateAtMs != null) ? (irateAtMs - irateOffsetMs) : (evalTime - irateOffsetMs);
                // Get samples in the window [evalTime - rangeMs, evalTime]
                List<Sample> windowSamples = getSamplesInWindow(ts.getSamples(), irateEffective - rangeMs, irateEffective);

                if (windowSamples.size() < 2) {
                    continue;
                }

                Sample last = windowSamples.getLast();
                Sample prev = windowSamples.get(windowSamples.size() - 2);

                // Handle histogram irate
                if (last instanceof HistogramSample lastH && prev instanceof HistogramSample prevH) {
                    double durationSeconds = (last.getTimestamp() - prev.getTimestamp()) / 1000.0;
                    if (durationSeconds > 0) {
                        HistogramSample diff;
                        // If schemas differ or counter reset detected, use just the last value
                        if (lastH.getSchema() != prevH.getSchema() || lastH.detectReset(prevH)) {
                            diff = lastH;
                        } else {
                            diff = lastH.subtract(prevH);
                        }
                        HistogramSample rate = diff.divide(durationSeconds);
                        resultSamples.add(
                            new HistogramSample(
                                evalTime,
                                rate.getSchema(),
                                rate.getSum(),
                                rate.getCount(),
                                rate.getZeroCount(),
                                rate.getZeroThreshold(),
                                rate.getPositiveSpans(),
                                rate.getPositiveBuckets(),
                                rate.getNegativeSpans(),
                                rate.getNegativeBuckets(),
                                rate.getCustomValues(),
                                rate.getCounterResetHint()
                            )
                        );
                    }
                    continue;
                }

                // Mixed float/histogram — skip if types don't match
                if (last instanceof HistogramSample || prev instanceof HistogramSample) {
                    continue;
                }

                double resultValue = last.getValue() - prev.getValue();
                // Handle counter reset
                if (resultValue < 0) {
                    resultValue = last.getValue();
                }

                double durationSeconds = (last.getTimestamp() - prev.getTimestamp()) / 1000.0;
                if (durationSeconds > 0) {
                    resultValue /= durationSeconds;
                }

                resultSamples.add(new FloatSample(evalTime, resultValue));
            }

            if (!resultSamples.isEmpty()) {
                resultSeries.add(
                    new TimeSeries(resultSamples, ts.getLabels(), params.startMs(), params.endMs(), params.stepMs(), ts.getAlias())
                );
            }
        }

        return PromQLResult.matrix(resultSeries);
    }

    /**
     * Core extrapolated rate algorithm, ported from Prometheus promql/functions.go.
     *
     * @param isCounter true if the input is a counter (detect resets)
     * @param isRate true for rate() (per-second), false for increase() (total)
     */
    private static PromQLResult extrapolatedRate(
        List<PromQLResult> children,
        List<PromPlanNode> childNodes,
        EvalParams params,
        boolean isCounter,
        boolean isRate
    ) {
        if (children.isEmpty()) {
            return PromQLResult.empty();
        }

        PromQLResult childResult = children.getFirst();
        List<TimeSeries> inputSeries = childResult.getSeries();
        List<TimeSeries> resultSeries = new ArrayList<>();

        long[] evalTimestamps = params.evalTimestamps();
        long rangeMs = getRangeMs(childNodes);

        Long atMs = getAtTimestampMs(childNodes);
        long offsetMs = getOffsetMs(childNodes);

        for (TimeSeries ts : inputSeries) {
            List<Sample> resultSamples = new ArrayList<>();

            for (long evalTime : evalTimestamps) {
                long effectiveEval = (atMs != null) ? (atMs - offsetMs) : (evalTime - offsetMs);
                long rangeStart = effectiveEval - rangeMs;
                long rangeEnd = effectiveEval;

                // Get all samples in [rangeStart, rangeEnd]
                List<Sample> windowSamples = getSamplesInWindow(ts.getSamples(), rangeStart, rangeEnd);

                if (windowSamples.size() < 2) {
                    continue;
                }

                Sample firstSample = windowSamples.getFirst();
                Sample lastSample = windowSamples.getLast();

                // Calculate the result value with counter reset handling
                double resultValue = lastSample.getValue() - firstSample.getValue();
                if (isCounter) {
                    double counterResets = 0;
                    for (int i = 1; i < windowSamples.size(); i++) {
                        if (windowSamples.get(i).getValue() < windowSamples.get(i - 1).getValue()) {
                            counterResets += windowSamples.get(i - 1).getValue();
                        }
                    }
                    resultValue += counterResets;
                }

                // Prometheus extrapolation logic
                double durationToStart = (firstSample.getTimestamp() - rangeStart) / 1000.0;
                double durationToEnd = (rangeEnd - lastSample.getTimestamp()) / 1000.0;
                double sampledInterval = (lastSample.getTimestamp() - firstSample.getTimestamp()) / 1000.0;

                if (sampledInterval == 0) {
                    continue;
                }

                double averageDurationBetweenSamples = sampledInterval / (windowSamples.size() - 1);

                // Counter zero cutoff: if counter started near zero, limit left extrapolation.
                // Only apply when durationToZero < half a sampling interval — beyond that,
                // we fall back to the normal half-interval extrapolation.
                if (isCounter && resultValue > 0 && firstSample.getValue() >= 0) {
                    double durationToZero = sampledInterval * (firstSample.getValue() / resultValue);
                    if (durationToZero < durationToStart && durationToZero < averageDurationBetweenSamples / 2) {
                        durationToStart = durationToZero;
                    }
                }

                // Extrapolation: extend the rate to cover the full requested range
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

                if (isRate) {
                    resultValue /= (rangeMs / 1000.0);
                }

                // Prometheus v2.52+ rounds increase() results to nearest integer
                if (isCounter && !isRate && resultValue > 0) {
                    resultValue = Math.round(resultValue);
                }

                resultSamples.add(new FloatSample(evalTime, resultValue));
            }

            if (!resultSamples.isEmpty()) {
                resultSeries.add(
                    new TimeSeries(resultSamples, ts.getLabels(), params.startMs(), params.endMs(), params.stepMs(), ts.getAlias())
                );
            }
        }

        return PromQLResult.matrix(resultSeries);
    }

    /**
     * Gets the range duration from the first child FetchPlanNode.
     */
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

    private static Long getAtTimestampMs(List<PromPlanNode> childNodes) {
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

    private static long getOffsetMs(List<PromPlanNode> childNodes) {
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

    // Prometheus stale marker NaN bit pattern
    private static final long STALE_NAN_BITS = 0x7ff0000000000002L;

    static boolean isStaleNaN(double v) {
        return Double.doubleToRawLongBits(v) == STALE_NAN_BITS;
    }

    /**
     * Extracts samples within (startMs, endMs] from the sample list, excluding stale markers.
     * Preserves HistogramSample instances.
     */
    static List<Sample> getSamplesInWindow(SampleList samples, long startMs, long endMs) {
        List<Sample> window = new ArrayList<>();
        List<Sample> allSamples = samples.toList();
        for (Sample s : allSamples) {
            long t = s.getTimestamp();
            if (t > startMs && t <= endMs && !isStaleNaN(s.getValue())) {
                window.add(s);
            }
        }
        return window;
    }

    /**
     * Checks if the latest sample in the window (startMs, endMs] is a stale marker.
     * If so, the series is considered stale at this eval time and should produce no result.
     */
    static boolean isWindowStale(SampleList samples, long startMs, long endMs) {
        // Find the latest sample in the window
        double latestValue = Double.NaN;
        long latestTs = Long.MIN_VALUE;
        for (int i = 0; i < samples.size(); i++) {
            long t = samples.getTimestamp(i);
            if (t > startMs && t <= endMs && t > latestTs) {
                latestTs = t;
                latestValue = samples.getValue(i);
            }
        }
        return latestTs != Long.MIN_VALUE && isStaleNaN(latestValue);
    }
}
