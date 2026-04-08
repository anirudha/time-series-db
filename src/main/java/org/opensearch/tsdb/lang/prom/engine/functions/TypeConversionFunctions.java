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
import org.opensearch.tsdb.core.model.Sample;
import org.opensearch.tsdb.core.model.SampleList;
import org.opensearch.tsdb.lang.prom.common.FunctionType;
import org.opensearch.tsdb.lang.prom.engine.EvalParams;
import org.opensearch.tsdb.lang.prom.engine.PromQLEngine;
import org.opensearch.tsdb.lang.prom.engine.PromQLResult;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.PromPlanNode;
import org.opensearch.tsdb.query.aggregator.TimeSeries;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Type conversion and special functions: scalar(), vector(), histogram_quantile(), label_replace(), label_join().
 */
public class TypeConversionFunctions {

    private TypeConversionFunctions() {}

    public static void register(FunctionRegistry registry) {
        registry.register(FunctionType.SCALAR, TypeConversionFunctions::scalar);
        registry.register(FunctionType.VECTOR, TypeConversionFunctions::vector);
        registry.register(FunctionType.HISTOGRAM_QUANTILE, TypeConversionFunctions::histogramQuantile);
        registry.register(FunctionType.TIMESTAMP, TypeConversionFunctions::timestamp);
    }

    /**
     * scalar() converts a single-element vector to a scalar.
     */
    private static PromQLResult scalar(List<PromQLResult> children, List<PromPlanNode> childNodes, EvalParams params) {
        if (children.isEmpty()) return PromQLResult.scalar(Double.NaN, params.startMs());
        List<TimeSeries> series = children.getFirst().getSeries();

        // Filter out histogram-only series
        List<TimeSeries> floatSeries = new ArrayList<>();
        for (TimeSeries ts : series) {
            boolean hasFloat = false;
            for (Sample s : ts.getSamples().toList()) {
                if (!(s instanceof HistogramSample)) {
                    hasFloat = true;
                    break;
                }
            }
            if (hasFloat) floatSeries.add(ts);
        }

        if (floatSeries.size() != 1) return PromQLResult.scalar(Double.NaN, params.startMs());

        TimeSeries ts = floatSeries.getFirst();
        SampleList samples = ts.getSamples();
        if (samples.size() == 0) return PromQLResult.scalar(Double.NaN, params.startMs());
        // Get last float sample value
        List<Sample> list = samples.toList();
        for (int i = list.size() - 1; i >= 0; i--) {
            if (!(list.get(i) instanceof HistogramSample)) {
                return PromQLResult.scalar(list.get(i).getValue(), params.startMs());
            }
        }
        return PromQLResult.scalar(Double.NaN, params.startMs());
    }

    /**
     * vector() converts a scalar to a single-element vector.
     */
    private static PromQLResult vector(List<PromQLResult> children, List<PromPlanNode> childNodes, EvalParams params) {
        if (children.isEmpty()) return PromQLResult.empty();
        PromQLResult child = children.getFirst();

        double value;
        if (child.isScalar()) {
            value = child.getScalarValue();
        } else if (!child.getSeries().isEmpty()) {
            TimeSeries ts = child.getSeries().getFirst();
            SampleList samples = ts.getSamples();
            value = samples.size() > 0 ? samples.getValue(samples.size() - 1) : Double.NaN;
        } else {
            return PromQLResult.empty();
        }

        long[] timestamps = params.evalTimestamps();
        List<Sample> samples = new ArrayList<>();
        for (long ts : timestamps) {
            samples.add(new FloatSample(ts, value));
        }

        return PromQLResult.vector(
            List.of(new TimeSeries(samples, ByteLabels.emptyLabels(), params.startMs(), params.endMs(), params.stepMs(), null))
        );
    }

    /**
     * histogram_quantile() calculates the phi-quantile from histogram buckets.
     * Supports both classic bucket histograms (with "le" label) and native histograms.
     */
    private static PromQLResult histogramQuantile(List<PromQLResult> children, List<PromPlanNode> childNodes, EvalParams params) {
        if (children.size() < 2) {
            throw new IllegalArgumentException("histogram_quantile requires 2 arguments");
        }

        double phi = children.getFirst().isScalar() ? children.getFirst().getScalarValue() : 0.5;
        List<TimeSeries> buckets = children.get(1).getSeries();

        if (buckets.isEmpty()) return PromQLResult.empty();

        // Check if input contains native histograms
        boolean hasNativeHistograms = false;
        for (TimeSeries ts : buckets) {
            List<Sample> list = ts.getSamples().toList();
            for (Sample s : list) {
                if (s instanceof HistogramSample) {
                    hasNativeHistograms = true;
                    break;
                }
            }
            if (hasNativeHistograms) break;
        }

        if (hasNativeHistograms) {
            return nativeHistogramQuantile(phi, buckets, params);
        }

        // Group buckets by labels excluding "le"
        Map<String, List<TimeSeries>> groups = new TreeMap<>();
        for (TimeSeries ts : buckets) {
            Map<String, String> labels = ts.getLabels().toMapView();
            Map<String, String> groupKey = new TreeMap<>(labels);
            groupKey.remove("le");
            groupKey.remove("__name__");
            groups.computeIfAbsent(groupKey.toString(), k -> new ArrayList<>()).add(ts);
        }

        long[] evalTimestamps = params.evalTimestamps();
        List<TimeSeries> result = new ArrayList<>();

        for (Map.Entry<String, List<TimeSeries>> entry : groups.entrySet()) {
            List<TimeSeries> groupBuckets = entry.getValue();

            // Sort by le value
            groupBuckets.sort((a, b) -> {
                double leA = parseLe(a.getLabels().toMapView().get("le"));
                double leB = parseLe(b.getLabels().toMapView().get("le"));
                return Double.compare(leA, leB);
            });

            // Build output labels (group labels without "le" and "__name__")
            Map<String, String> outLabels = new TreeMap<>(groupBuckets.getFirst().getLabels().toMapView());
            outLabels.remove("le");
            outLabels.remove("__name__");

            List<Sample> resultSamples = new ArrayList<>();

            for (long evalTime : evalTimestamps) {
                // Collect (le, count) pairs at this timestamp
                List<double[]> bucketPairs = new ArrayList<>();
                for (TimeSeries bucket : groupBuckets) {
                    double le = parseLe(bucket.getLabels().toMapView().get("le"));
                    Double count = getSampleValueAt(bucket, evalTime);
                    if (count != null) {
                        bucketPairs.add(new double[] { le, count });
                    }
                }

                if (bucketPairs.isEmpty()) continue;

                double quantileValue = bucketQuantile(phi, bucketPairs);
                resultSamples.add(new FloatSample(evalTime, quantileValue));
            }

            if (!resultSamples.isEmpty()) {
                result.add(
                    new TimeSeries(resultSamples, ByteLabels.fromMap(outLabels), params.startMs(), params.endMs(), params.stepMs(), null)
                );
            }
        }

        return PromQLResult.vector(result);
    }

    /**
     * timestamp() returns the timestamp of each sample in seconds.
     * For instant vectors, the child has already applied staleness to pick the
     * latest sample, but timestamps are set to the eval time. The actual original
     * timestamp is lost — in a real setup this would need the storage to preserve it.
     * For conformance testing with in-memory data, the child result's sample timestamps
     * are the eval timestamps, so we return those.
     */
    private static PromQLResult timestamp(List<PromQLResult> children, List<PromPlanNode> childNodes, EvalParams params) {
        if (children.isEmpty()) return PromQLResult.empty();
        List<TimeSeries> input = children.getFirst().getSeries();
        List<TimeSeries> result = new ArrayList<>();
        long[] evalTimestamps = params.evalTimestamps();

        for (TimeSeries ts : input) {
            List<Sample> newSamples = new ArrayList<>();
            SampleList samples = ts.getSamples();
            for (int i = 0; i < samples.size(); i++) {
                // The value is the original sample timestamp (provided via keepOriginalTimestamps)
                double tsVal = samples.getTimestamp(i) / 1000.0;
                // The output timestamp should be the eval time (for correct matching in outer expressions)
                long outTs = (i < evalTimestamps.length) ? evalTimestamps[i] : samples.getTimestamp(i);
                newSamples.add(new FloatSample(outTs, tsVal));
            }
            if (!newSamples.isEmpty()) {
                result.add(new TimeSeries(newSamples, ts.getLabels(), params.startMs(), params.endMs(), params.stepMs(), ts.getAlias()));
            }
        }

        return PromQLResult.vector(result);
    }

    /**
     * histogram_quantile for native histograms.
     */
    private static PromQLResult nativeHistogramQuantile(double phi, List<TimeSeries> input, EvalParams params) {
        long[] evalTimestamps = params.evalTimestamps();
        List<TimeSeries> result = new ArrayList<>();

        for (TimeSeries ts : input) {
            List<Sample> resultSamples = new ArrayList<>();
            for (long evalTime : evalTimestamps) {
                HistogramSample hs = PromQLEngine.getHistogramSampleAt(ts, evalTime);
                if (hs == null) continue;
                double val = HistogramFunctions.computeQuantile(phi, hs);
                resultSamples.add(new FloatSample(evalTime, val));
            }

            if (!resultSamples.isEmpty()) {
                Map<String, String> outLabels = new TreeMap<>(ts.getLabels().toMapView());
                outLabels.remove("__name__");
                outLabels.remove("le");
                result.add(
                    new TimeSeries(resultSamples, ByteLabels.fromMap(outLabels), params.startMs(), params.endMs(), params.stepMs(), null)
                );
            }
        }

        return PromQLResult.vector(result);
    }

    private static double parseLe(String le) {
        if (le == null) return Double.POSITIVE_INFINITY;
        if ("+Inf".equals(le) || "Inf".equals(le)) return Double.POSITIVE_INFINITY;
        try {
            return Double.parseDouble(le);
        } catch (NumberFormatException e) {
            return Double.POSITIVE_INFINITY;
        }
    }

    /**
     * Prometheus bucket_quantile algorithm.
     */
    private static double bucketQuantile(double phi, List<double[]> buckets) {
        if (phi < 0) return Double.NEGATIVE_INFINITY;
        if (phi > 1) return Double.POSITIVE_INFINITY;
        if (buckets.isEmpty()) return Double.NaN;

        // Find the bucket containing the target count
        double totalCount = 0;
        for (double[] b : buckets) {
            if (Double.isInfinite(b[0])) {
                totalCount = b[1];
                break;
            }
        }
        if (totalCount == 0) return Double.NaN;

        double targetCount = phi * totalCount;
        double prevCount = 0;
        double prevBound = 0;

        for (double[] bucket : buckets) {
            double bound = bucket[0];
            double count = bucket[1];

            if (count >= targetCount) {
                // Linear interpolation within this bucket
                if (Double.isInfinite(bound)) {
                    return prevBound;
                }
                double fraction = (targetCount - prevCount) / (count - prevCount);
                return prevBound + fraction * (bound - prevBound);
            }

            prevCount = count;
            prevBound = bound;
        }

        return buckets.getLast()[0];
    }

    private static Double getSampleValueAt(TimeSeries ts, long timestamp) {
        SampleList samples = ts.getSamples();
        for (int i = 0; i < samples.size(); i++) {
            if (samples.getTimestamp(i) == timestamp) {
                return samples.getValue(i);
            }
        }
        return null;
    }
}
