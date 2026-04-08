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
 * Native histogram functions: histogram_count, histogram_sum, histogram_avg,
 * histogram_fraction, histogram_quantile (native), histogram_quantiles,
 * histogram_stddev, histogram_stdvar.
 */
public class HistogramFunctions {

    private HistogramFunctions() {}

    public static void register(FunctionRegistry registry) {
        registry.register(FunctionType.HISTOGRAM_COUNT, HistogramFunctions::histogramCount);
        registry.register(FunctionType.HISTOGRAM_SUM, HistogramFunctions::histogramSum);
        registry.register(FunctionType.HISTOGRAM_AVG, HistogramFunctions::histogramAvg);
        registry.register(FunctionType.HISTOGRAM_STDDEV, HistogramFunctions::histogramStddev);
        registry.register(FunctionType.HISTOGRAM_STDVAR, HistogramFunctions::histogramStdvar);
        registry.register(FunctionType.HISTOGRAM_FRACTION, HistogramFunctions::histogramFraction);
        registry.register(FunctionType.HISTOGRAM_QUANTILES, HistogramFunctions::histogramQuantiles);
    }

    // ==================== histogram_count ====================

    private static PromQLResult histogramCount(List<PromQLResult> children, List<PromPlanNode> childNodes, EvalParams params) {
        return applyHistogramExtraction(children, params, HistogramSample::getCount);
    }

    // ==================== histogram_sum ====================

    private static PromQLResult histogramSum(List<PromQLResult> children, List<PromPlanNode> childNodes, EvalParams params) {
        return applyHistogramExtraction(children, params, HistogramSample::getSum);
    }

    // ==================== histogram_avg ====================

    private static PromQLResult histogramAvg(List<PromQLResult> children, List<PromPlanNode> childNodes, EvalParams params) {
        return applyHistogramExtraction(children, params, h -> {
            if (h.getCount() == 0) return Double.NaN;
            return h.getSum() / h.getCount();
        });
    }

    // ==================== histogram_stddev ====================

    private static PromQLResult histogramStddev(List<PromQLResult> children, List<PromPlanNode> childNodes, EvalParams params) {
        return applyHistogramExtraction(children, params, h -> Math.sqrt(histogramVariance(h)));
    }

    // ==================== histogram_stdvar ====================

    private static PromQLResult histogramStdvar(List<PromQLResult> children, List<PromPlanNode> childNodes, EvalParams params) {
        return applyHistogramExtraction(children, params, HistogramFunctions::histogramVariance);
    }

    // ==================== histogram_fraction ====================

    private static PromQLResult histogramFraction(List<PromQLResult> children, List<PromPlanNode> childNodes, EvalParams params) {
        if (children.size() < 3) {
            throw new IllegalArgumentException("histogram_fraction requires 3 arguments");
        }
        double lower = children.get(0).isScalar() ? children.get(0).getScalarValue() : 0;
        double upper = children.get(1).isScalar() ? children.get(1).getScalarValue() : 0;
        List<TimeSeries> input = children.get(2).getSeries();

        return applyHistogramExtractionOn(input, params, h -> computeFraction(h, lower, upper));
    }

    // ==================== histogram_quantiles ====================

    private static PromQLResult histogramQuantiles(List<PromQLResult> children, List<PromPlanNode> childNodes, EvalParams params) {
        // histogram_quantiles(histogram, label, q1, q2, ...)
        // First arg is the histogram vector, second is the label name string, rest are quantile values
        // In practice parsed as: histogram_quantiles(vector, "label", 0.5, 0.9, ...)
        // The engine receives children as evaluated results
        if (children.size() < 3) {
            throw new IllegalArgumentException("histogram_quantiles requires at least 3 arguments");
        }

        List<TimeSeries> input = children.get(0).getSeries();
        // Label name comes from the second child (should be a string literal, passed as scalar or string)
        String labelName = "quantile"; // default
        if (children.get(1).isScalar()) {
            labelName = String.valueOf(children.get(1).getScalarValue());
        }

        // Collect quantile values from remaining children
        List<Double> quantiles = new ArrayList<>();
        for (int i = 2; i < children.size(); i++) {
            if (children.get(i).isScalar()) {
                quantiles.add(children.get(i).getScalarValue());
            }
        }

        long[] evalTimestamps = params.evalTimestamps();
        List<TimeSeries> result = new ArrayList<>();

        for (TimeSeries ts : input) {
            for (double phi : quantiles) {
                List<Sample> resultSamples = new ArrayList<>();
                for (long evalTime : evalTimestamps) {
                    HistogramSample hs = PromQLEngine.getHistogramSampleAt(ts, evalTime);
                    if (hs == null) continue;
                    double val = computeQuantile(phi, hs);
                    resultSamples.add(new FloatSample(evalTime, val));
                }
                if (!resultSamples.isEmpty()) {
                    // Build output labels: original labels (minus __name__) + quantile label
                    Map<String, String> outLabels = new TreeMap<>(ts.getLabels().toMapView());
                    outLabels.remove("__name__");
                    outLabels.put(labelName, String.valueOf(phi));
                    result.add(
                        new TimeSeries(
                            resultSamples,
                            ByteLabels.fromMap(outLabels),
                            params.startMs(),
                            params.endMs(),
                            params.stepMs(),
                            null
                        )
                    );
                }
            }
        }

        return PromQLResult.vector(result);
    }

    // ==================== Helper: apply extraction to all histogram series ====================

    @FunctionalInterface
    private interface HistogramExtractor {
        double extract(HistogramSample h);
    }

    private static PromQLResult applyHistogramExtraction(List<PromQLResult> children, EvalParams params, HistogramExtractor extractor) {
        if (children.isEmpty()) return PromQLResult.empty();
        List<TimeSeries> input = children.getFirst().getSeries();
        return applyHistogramExtractionOn(input, params, extractor);
    }

    private static PromQLResult applyHistogramExtractionOn(List<TimeSeries> input, EvalParams params, HistogramExtractor extractor) {
        long[] evalTimestamps = params.evalTimestamps();
        List<TimeSeries> result = new ArrayList<>();

        for (TimeSeries ts : input) {
            List<Sample> resultSamples = new ArrayList<>();

            for (long evalTime : evalTimestamps) {
                HistogramSample hs = PromQLEngine.getHistogramSampleAt(ts, evalTime);
                if (hs == null) continue;
                double val = extractor.extract(hs);
                resultSamples.add(new FloatSample(evalTime, val));
            }

            if (!resultSamples.isEmpty()) {
                // Strip __name__ from output labels
                Map<String, String> outLabels = new TreeMap<>(ts.getLabels().toMapView());
                outLabels.remove("__name__");
                result.add(
                    new TimeSeries(
                        resultSamples,
                        ByteLabels.fromMap(outLabels),
                        params.startMs(),
                        params.endMs(),
                        params.stepMs(),
                        ts.getAlias()
                    )
                );
            }
        }

        PromQLResult r = PromQLResult.vector(result);
        r.withNameDropped(true);
        return r;
    }

    // ==================== Histogram quantile calculation ====================

    /**
     * Compute the phi-quantile from a native histogram using exponential interpolation.
     * This implements the Prometheus algorithm for native histogram quantile estimation.
     */
    static double computeQuantile(double phi, HistogramSample h) {
        if (phi < 0) return Double.NEGATIVE_INFINITY;
        if (phi > 1) return Double.POSITIVE_INFINITY;
        if (h.isEmpty()) return Double.NaN;

        double count = h.getCount();
        if (count == 0) return Double.NaN;

        // Build a list of all buckets (negative, zero, positive) ordered by value range
        List<double[]> buckets = new ArrayList<>(); // [lowerBound, upperBound, count]

        // Negative buckets (iterated in reverse order of magnitude)
        List<double[]> negBuckets = new ArrayList<>();
        h.forEachNegativeBucket((index, bCount) -> {
            double upper = -h.getBucketLowerBoundary(index);
            double lower = -h.getBucketBoundary(index);
            negBuckets.add(new double[] { lower, upper, bCount });
        });
        // Negative buckets go from most negative to least negative
        for (int i = negBuckets.size() - 1; i >= 0; i--) {
            buckets.add(negBuckets.get(i));
        }

        // Zero bucket
        if (h.getZeroCount() > 0 || h.getZeroThreshold() > 0) {
            double zw = h.getZeroThreshold();
            buckets.add(new double[] { -zw, zw, h.getZeroCount() });
        }

        // Positive buckets
        h.forEachPositiveBucket((index, bCount) -> {
            double lower = h.getBucketLowerBoundary(index);
            double upper = h.getBucketBoundary(index);
            buckets.add(new double[] { lower, upper, bCount });
        });

        if (buckets.isEmpty()) return Double.NaN;

        // Find the bucket containing the target rank
        double targetRank = phi * count;
        double cumCount = 0;

        for (double[] bucket : buckets) {
            double lower = bucket[0];
            double upper = bucket[1];
            double bCount = bucket[2];

            if (cumCount + bCount >= targetRank) {
                // Target is in this bucket — interpolate
                double fraction = (targetRank - cumCount) / bCount;
                return interpolateWithinBucket(lower, upper, fraction, h.getSchema());
            }
            cumCount += bCount;
        }

        // Should not reach here normally
        return buckets.getLast()[1];
    }

    /**
     * Interpolate within a bucket to estimate the quantile value.
     * For exponential buckets: use exponential interpolation.
     * For the zero bucket: use linear interpolation.
     */
    private static double interpolateWithinBucket(double lower, double upper, double fraction, int schema) {
        // Zero bucket or bucket crossing zero: linear interpolation
        if (lower < 0 && upper > 0) {
            return lower + fraction * (upper - lower);
        }

        // If both bounds are zero, return 0
        if (lower == 0 && upper == 0) return 0;

        // If lower == 0 (e.g., zero bucket boundary to first positive bucket)
        if (lower == 0) {
            return fraction * upper;
        }

        // If upper == 0 (last negative bucket to zero)
        if (upper == 0) {
            return lower * (1 - fraction);
        }

        // Both bounds same sign: exponential interpolation
        // The midpoint in exponential space is: lower * (upper/lower)^fraction
        if (lower > 0 && upper > 0) {
            return lower * Math.pow(upper / lower, fraction);
        }
        if (lower < 0 && upper < 0) {
            // Mirror: interpolate in positive space, then negate
            double posLower = -upper;
            double posUpper = -lower;
            return -(posLower * Math.pow(posUpper / posLower, 1 - fraction));
        }

        // Fallback: linear
        return lower + fraction * (upper - lower);
    }

    // ==================== Histogram fraction calculation ====================

    /**
     * Compute the fraction of observations between lower and upper bounds.
     */
    private static double computeFraction(HistogramSample h, double lower, double upper) {
        if (h.isEmpty() || h.getCount() == 0) return Double.NaN;

        double count = h.getCount();
        double observationsInRange = 0;

        // Check negative buckets
        h.forEachNegativeBucket((index, bCount) -> {});  // noop — we need to accumulate manually

        // Collect all buckets with bounds
        List<double[]> buckets = new ArrayList<>();

        h.forEachNegativeBucket((index, bCount) -> {
            double bUpper = -h.getBucketLowerBoundary(index);
            double bLower = -h.getBucketBoundary(index);
            buckets.add(new double[] { bLower, bUpper, bCount });
        });

        // Zero bucket
        if (h.getZeroCount() > 0 || h.getZeroThreshold() > 0) {
            double zw = h.getZeroThreshold();
            buckets.add(new double[] { -zw, zw, h.getZeroCount() });
        }

        h.forEachPositiveBucket((index, bCount) -> {
            double bLower = h.getBucketLowerBoundary(index);
            double bUpper = h.getBucketBoundary(index);
            buckets.add(new double[] { bLower, bUpper, bCount });
        });

        double total = 0;
        for (double[] bucket : buckets) {
            double bLower = bucket[0];
            double bUpper = bucket[1];
            double bCount = bucket[2];

            if (bCount == 0) continue;

            // Calculate the overlap between [lower, upper] and [bLower, bUpper]
            double overlapLower = Math.max(lower, bLower);
            double overlapUpper = Math.min(upper, bUpper);

            if (overlapLower >= overlapUpper) continue;

            // Full bucket overlap
            if (lower <= bLower && upper >= bUpper) {
                total += bCount;
            } else {
                // Partial overlap: assume uniform distribution within bucket
                double bucketWidth = bUpper - bLower;
                if (bucketWidth > 0) {
                    double overlapWidth = overlapUpper - overlapLower;
                    total += bCount * (overlapWidth / bucketWidth);
                }
            }
        }

        return total / count;
    }

    // ==================== Histogram variance calculation ====================

    /**
     * Compute the variance of observations in a native histogram.
     * Uses the bucket midpoints (exponential interpolation) as representative values.
     */
    private static double histogramVariance(HistogramSample h) {
        if (h.isEmpty() || h.getCount() == 0) return Double.NaN;
        if (Double.isNaN(h.getSum())) return Double.NaN;
        if (Double.isInfinite(h.getSum())) return Double.POSITIVE_INFINITY;

        double mean = h.getSum() / h.getCount();
        double sumSquaredDev = 0;

        // Negative buckets
        final double[] accum = { 0 }; // variance accumulator
        h.forEachNegativeBucket((index, bCount) -> {
            if (bCount == 0) return;
            double bUpper = -h.getBucketLowerBoundary(index);
            double bLower = -h.getBucketBoundary(index);
            double midpoint = bucketMidpoint(bLower, bUpper, h.getSchema());
            double dev = midpoint - mean;
            accum[0] += bCount * dev * dev;
        });

        // Zero bucket
        if (h.getZeroCount() > 0) {
            double midpoint = 0; // midpoint of zero bucket
            double dev = midpoint - mean;
            accum[0] += h.getZeroCount() * dev * dev;
        }

        // Positive buckets
        h.forEachPositiveBucket((index, bCount) -> {
            if (bCount == 0) return;
            double bLower = h.getBucketLowerBoundary(index);
            double bUpper = h.getBucketBoundary(index);
            double midpoint = bucketMidpoint(bLower, bUpper, h.getSchema());
            double dev = midpoint - mean;
            accum[0] += bCount * dev * dev;
        });

        return accum[0] / h.getCount();
    }

    /**
     * Compute the midpoint of a bucket using exponential interpolation.
     * For buckets where both bounds are the same sign: geometric mean.
     * For zero-crossing buckets or zero bucket: arithmetic midpoint.
     */
    private static double bucketMidpoint(double lower, double upper, int schema) {
        if (lower <= 0 && upper >= 0) {
            // Zero-crossing or zero bucket
            return (lower + upper) / 2;
        }
        if (lower > 0 && upper > 0) {
            // Exponential midpoint: sqrt(lower * upper) is the geometric mean
            // But Prometheus uses: the boundary at the midpoint of the exponential range
            // which is: lower * (upper/lower)^0.5 = sqrt(lower * upper)
            return Math.sqrt(lower * upper);
        }
        if (lower < 0 && upper < 0) {
            return -Math.sqrt((-lower) * (-upper));
        }
        return (lower + upper) / 2;
    }
}
