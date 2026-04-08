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
import org.opensearch.tsdb.core.model.SampleList;
import org.opensearch.tsdb.lang.prom.common.AggregationType;
import org.opensearch.tsdb.lang.prom.common.BinaryOp;
import org.opensearch.tsdb.lang.prom.common.GroupingModifier;
import org.opensearch.tsdb.lang.prom.common.VectorMatchingModifier;
import org.opensearch.tsdb.lang.prom.engine.functions.FunctionRegistry;
import org.opensearch.tsdb.lang.prom.engine.functions.PromQLFunction;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.AggregationPlanNode;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.BinaryExprPlanNode;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.FetchPlanNode;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.FuncPlanNode;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.PromPlanNode;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.PromPlanVisitor;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.ScalarPlanNode;
import org.opensearch.tsdb.query.aggregator.TimeSeries;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * PromQL execution engine that evaluates plan trees in Java.
 * Uses OpenSearch only for raw sample fetching via StorageAdapter.
 */
public class PromQLEngine extends PromPlanVisitor<PromQLResult> {
    private static final String NAME_LABEL = "__name__";
    // Prometheus stale marker NaN bit pattern
    private static final long STALE_NAN_BITS = 0x7ff0000000000002L;

    private static boolean isStaleNaN(double v) {
        return Double.doubleToRawLongBits(v) == STALE_NAN_BITS;
    }

    private final StorageAdapter storageAdapter;
    private final EvalParams evalParams;
    private final FunctionRegistry functionRegistry;
    private boolean keepOriginalTimestamps = false;

    public PromQLEngine(StorageAdapter storageAdapter, EvalParams evalParams) {
        this.storageAdapter = storageAdapter;
        this.evalParams = evalParams;
        this.functionRegistry = FunctionRegistry.defaultRegistry();
    }

    /**
     * Entry point: evaluate a plan tree and return the result.
     */
    public PromQLResult evaluate(PromPlanNode planRoot) {
        PromQLResult result = process(planRoot);
        // Delayed __name__ dropping: if any function/op marked the result for name dropping,
        // remove __name__ now and check for duplicate labelsets
        if (result.isNameDropped() && !result.getSeries().isEmpty()) {
            List<TimeSeries> stripped = new ArrayList<>();
            for (TimeSeries ts : result.getSeries()) {
                Map<String, String> labels = new LinkedHashMap<>(ts.getLabels().toMapView());
                if (labels.containsKey(NAME_LABEL)) {
                    labels.remove(NAME_LABEL);
                    stripped.add(
                        new TimeSeries(
                            ts.getSamples(),
                            ByteLabels.fromMap(labels),
                            ts.getMinTimestamp(),
                            ts.getMaxTimestamp(),
                            ts.getStep(),
                            ts.getAlias()
                        )
                    );
                } else {
                    stripped.add(ts);
                }
            }
            // Check for duplicate labelsets
            Set<String> sigs = new HashSet<>();
            for (TimeSeries ts : stripped) {
                String sig = ts.getLabels().toMapView().toString();
                if (!sigs.add(sig)) {
                    throw new IllegalArgumentException("duplicate labelset in result");
                }
            }
            return new PromQLResult(result.getResultType(), stripped, result.getScalarValue(), result.getScalarTimestamp());
        }
        return result;
    }

    // ==================== FetchPlanNode ====================

    @Override
    public PromQLResult visit(FetchPlanNode node) {
        long lookback = node.isRangeVector() ? node.getRangeMs() : evalParams.effectiveLookbackDelta();

        // Determine the effective eval timestamps, accounting for @ modifier and offset
        boolean hasAt = node.getAtTimestamp() != null;
        long atMs = hasAt ? (long) (node.getAtTimestamp() * 1000) : 0;

        // Calculate fetch bounds to cover all needed data
        long fetchStart, fetchEnd;
        if (hasAt) {
            fetchStart = atMs - node.getOffsetMs() - lookback;
            fetchEnd = atMs - node.getOffsetMs();
        } else {
            fetchStart = evalParams.startMs() - node.getOffsetMs() - lookback;
            fetchEnd = evalParams.endMs() - node.getOffsetMs();
        }

        List<TimeSeries> rawSeries = storageAdapter.fetchSamplesWithList(
            node.getMetricName(),
            node.getLabelMatcherList(),
            fetchStart,
            fetchEnd
        );

        // For range vectors, return all samples (functions like rate() will window them)
        if (node.isRangeVector()) {
            return PromQLResult.matrix(rawSeries);
        }

        // For instant vectors, apply staleness: pick latest sample within lookback for each eval timestamp
        List<TimeSeries> result = new ArrayList<>();
        long[] evalTimestamps = evalParams.evalTimestamps();

        for (TimeSeries ts : rawSeries) {
            List<Sample> resultSamples = new ArrayList<>();
            SampleList samples = ts.getSamples();

            for (long evalTime : evalTimestamps) {
                // @ modifier overrides the eval time; offset is applied on top
                long adjustedEvalTime = hasAt ? (atMs - node.getOffsetMs()) : (evalTime - node.getOffsetMs());
                long windowStart = adjustedEvalTime - lookback;

                // Find the latest sample in (windowStart, adjustedEvalTime]
                Sample latest = null;
                List<Sample> sampleList = samples.toList();
                for (Sample s : sampleList) {
                    long t = s.getTimestamp();
                    if (t > windowStart && t <= adjustedEvalTime) {
                        if (latest == null || t > latest.getTimestamp()) {
                            latest = s;
                        }
                    }
                }

                if (latest != null && !isStaleNaN(latest.getValue())) {
                    // Use eval time as the result timestamp (Prometheus convention for instant vectors)
                    // Unless keepOriginalTimestamps is set (for timestamp() function)
                    long resultTs = keepOriginalTimestamps ? latest.getTimestamp() : evalTime;
                    if (latest instanceof HistogramSample hs) {
                        resultSamples.add(
                            new HistogramSample(
                                resultTs,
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
                        resultSamples.add(new FloatSample(resultTs, latest.getValue()));
                    }
                }
            }

            if (!resultSamples.isEmpty()) {
                result.add(
                    new TimeSeries(
                        resultSamples,
                        ts.getLabels(),
                        evalParams.startMs(),
                        evalParams.endMs(),
                        evalParams.stepMs(),
                        ts.getAlias()
                    )
                );
            }
        }

        return PromQLResult.vector(result);
    }

    // ==================== ScalarPlanNode ====================

    @Override
    public PromQLResult visit(ScalarPlanNode node) {
        return PromQLResult.scalar(node.getValue(), evalParams.startMs());
    }

    // ==================== SubqueryPlanNode ====================

    @Override
    public PromQLResult visit(org.opensearch.tsdb.lang.prom.promql.plan.nodes.SubqueryPlanNode node) {
        // A subquery expr[range:step] evaluates the inner expression at multiple timestamps
        // within the range, producing a matrix of results.
        long subqueryRange = node.getRangeMs();
        long subqueryStep = node.getStepMs();
        long subqueryOffset = node.getOffsetMs();
        Double subqueryAt = node.getAtTimestamp();

        // Default step to the outer eval step if not specified
        if (subqueryStep <= 0) {
            subqueryStep = evalParams.stepMs() > 0 ? evalParams.stepMs() : EvalParams.DEFAULT_LOOKBACK_DELTA_MS;
        }

        // The outer eval timestamps
        long[] outerTimestamps = evalParams.evalTimestamps();

        // For each outer eval timestamp, evaluate the inner expression at subquery timestamps
        // and build a range vector from the results
        Map<String, List<Sample>> seriesMap = new LinkedHashMap<>();
        Map<String, Labels> seriesLabels = new LinkedHashMap<>();

        for (long outerTime : outerTimestamps) {
            // Determine the effective eval time for this subquery
            long effectiveTime = (subqueryAt != null) ? (long) (subqueryAt * 1000) - subqueryOffset : outerTime - subqueryOffset;

            // The subquery evaluates its inner expression from (effectiveTime - range) to effectiveTime at each step
            long subStart = effectiveTime - subqueryRange;
            long subEnd = effectiveTime;

            // Generate subquery eval timestamps
            List<Long> subTimestamps = new ArrayList<>();
            // Align to step boundaries starting from subEnd going backwards
            for (long t = subEnd; t > subStart; t -= subqueryStep) {
                subTimestamps.add(t);
            }
            Collections.reverse(subTimestamps);

            // Evaluate inner expression at each sub-timestamp
            for (long subTime : subTimestamps) {
                // Create a temporary engine with the sub-timestamp as an instant query
                EvalParams subParams = new EvalParams(subTime, subTime, 0, evalParams.lookbackDeltaMs(), true);
                PromQLEngine subEngine = new PromQLEngine(this.storageAdapter, subParams);
                PromQLResult subResult = subEngine.evaluate(node.getInnerPlan());

                for (TimeSeries ts : subResult.getSeries()) {
                    String sig = ts.getLabels().toMapView().toString();
                    seriesLabels.putIfAbsent(sig, ts.getLabels());
                    List<Sample> samples = seriesMap.computeIfAbsent(sig, k -> new ArrayList<>());
                    // Take the value from the result
                    SampleList resultSamples = ts.getSamples();
                    if (resultSamples.size() > 0) {
                        samples.add(new FloatSample(subTime, resultSamples.getValue(resultSamples.size() - 1)));
                    }
                }
            }
        }

        // Build TimeSeries from collected samples
        List<TimeSeries> result = new ArrayList<>();
        for (Map.Entry<String, List<Sample>> entry : seriesMap.entrySet()) {
            Labels labels = seriesLabels.get(entry.getKey());
            result.add(new TimeSeries(entry.getValue(), labels, evalParams.startMs(), evalParams.endMs(), evalParams.stepMs(), null));
        }

        return PromQLResult.matrix(result);
    }

    // ==================== FuncPlanNode ====================

    @Override
    public PromQLResult visit(FuncPlanNode node) {
        // For timestamp(), evaluate children keeping original sample timestamps
        boolean isTimestamp = node.getFunctionType() == org.opensearch.tsdb.lang.prom.common.FunctionType.TIMESTAMP;
        if (isTimestamp) keepOriginalTimestamps = true;

        // Evaluate all children
        List<PromQLResult> childResults = new ArrayList<>();
        for (PromPlanNode child : node.getChildren()) {
            childResults.add(process(child));
        }

        if (isTimestamp) keepOriginalTimestamps = false;

        // Look up and execute function
        PromQLFunction func = functionRegistry.get(node.getFunctionType());
        if (func == null) {
            throw new UnsupportedOperationException(
                "Function " + node.getFunctionType().getName() + "() is not yet implemented in the engine"
            );
        }

        PromQLResult result = func.apply(childResults, node.getChildren(), evalParams);

        // Functions that transform series mark __name__ for delayed dropping
        if (shouldDropMetricName(node.getFunctionType())) {
            result.withNameDropped(true);
        }

        return result;
    }

    private static boolean shouldDropMetricName(org.opensearch.tsdb.lang.prom.common.FunctionType ft) {
        // Functions that transform series values should drop __name__
        return switch (ft) {
            case RATE, IRATE, INCREASE, DELTA, DERIV, CHANGES, RESETS, ABS, CEIL, FLOOR, ROUND, SQRT, EXP, LN, LOG2, LOG10, SGN, DEG, RAD,
                ACOS, ACOSH, ASIN, ASINH, ATAN, ATANH, COS, COSH, SIN, SINH, TAN, TANH, CLAMP, CLAMP_MIN, CLAMP_MAX, AVG_OVER_TIME,
                SUM_OVER_TIME, MIN_OVER_TIME, MAX_OVER_TIME, COUNT_OVER_TIME, LAST_OVER_TIME, PRESENT_OVER_TIME, STDDEV_OVER_TIME,
                STDVAR_OVER_TIME, QUANTILE_OVER_TIME, TIMESTAMP, ABSENT, HISTOGRAM_QUANTILE -> true;
            default -> false;
        };
    }

    // ==================== AggregationPlanNode ====================

    @Override
    public PromQLResult visit(AggregationPlanNode node) {
        PromQLResult childResult = process(node.getChildren().getFirst());
        List<TimeSeries> inputSeries = childResult.getSeries();

        if (inputSeries.isEmpty()) {
            return PromQLResult.empty();
        }

        List<TimeSeries> result;

        // count_values needs special handling: it operates on ALL series at once
        // because its output labels differ from the grouping labels
        if (node.getAggregationType() == AggregationType.COUNT_VALUES) {
            result = countValues(inputSeries, node.getStringParameter(), node.getGroupingModifier(), node.getGroupingLabels());
        } else {
            // Group series by labels
            Map<String, List<TimeSeries>> groups = groupSeries(inputSeries, node.getGroupingModifier(), node.getGroupingLabels());

            // Aggregate each group
            result = new ArrayList<>();
            for (Map.Entry<String, List<TimeSeries>> entry : groups.entrySet()) {
                List<TimeSeries> aggregated = aggregateGroup(
                    entry.getValue(),
                    node.getAggregationType(),
                    node.getNumericParameter(),
                    node.getStringParameter(),
                    node.getGroupingModifier(),
                    node.getGroupingLabels()
                );
                result.addAll(aggregated);
            }
        }

        // Propagate nameDropped from child
        PromQLResult aggResult = PromQLResult.vector(result);
        if (childResult.isNameDropped()) {
            aggResult.withNameDropped(true);
        }
        return aggResult;
    }

    private Map<String, List<TimeSeries>> groupSeries(List<TimeSeries> series, GroupingModifier modifier, List<String> labels) {
        Map<String, List<TimeSeries>> groups = new LinkedHashMap<>();
        for (TimeSeries ts : series) {
            String key = computeGroupKey(ts.getLabels(), modifier, labels);
            groups.computeIfAbsent(key, k -> new ArrayList<>()).add(ts);
        }
        return groups;
    }

    private String computeGroupKey(Labels labels, GroupingModifier modifier, List<String> groupLabels) {
        Map<String, String> labelMap = labels.toMapView();
        TreeMap<String, String> keyLabels = new TreeMap<>();

        if (modifier == null) {
            // No grouping: all series in one group
            return "";
        } else if (modifier == GroupingModifier.BY) {
            for (String label : groupLabels) {
                String val = labelMap.get(label);
                if (val != null) {
                    keyLabels.put(label, val);
                }
            }
        } else {
            // WITHOUT: include all labels except specified ones and __name__
            for (Map.Entry<String, String> e : labelMap.entrySet()) {
                if (!groupLabels.contains(e.getKey()) && !NAME_LABEL.equals(e.getKey())) {
                    keyLabels.put(e.getKey(), e.getValue());
                }
            }
        }

        return keyLabels.toString();
    }

    private Labels computeGroupLabels(List<TimeSeries> group, GroupingModifier modifier, List<String> groupLabels) {
        if (group.isEmpty()) return ByteLabels.emptyLabels();
        Map<String, String> labelMap = group.getFirst().getLabels().toMapView();
        Map<String, String> result = new LinkedHashMap<>();

        if (modifier == GroupingModifier.BY) {
            for (String label : groupLabels) {
                String val = labelMap.get(label);
                if (val != null) {
                    result.put(label, val);
                }
            }
        } else if (modifier == GroupingModifier.WITHOUT) {
            for (Map.Entry<String, String> e : labelMap.entrySet()) {
                if (!groupLabels.contains(e.getKey()) && !NAME_LABEL.equals(e.getKey())) {
                    result.put(e.getKey(), e.getValue());
                }
            }
        }
        // No modifier: empty labels (fully aggregated)

        return ByteLabels.fromMap(result);
    }

    private List<TimeSeries> aggregateGroup(
        List<TimeSeries> group,
        AggregationType aggType,
        Double numericParam,
        String stringParam,
        GroupingModifier modifier,
        List<String> groupLabels
    ) {
        Labels outLabels = computeGroupLabels(group, modifier, groupLabels);

        return switch (aggType) {
            case SUM -> nullableList(sampleWiseAgg(group, outLabels, AggOp.SUM));
            case AVG -> nullableList(sampleWiseAgg(group, outLabels, AggOp.AVG));
            case MIN -> nullableList(sampleWiseAgg(group, outLabels, AggOp.MIN));
            case MAX -> nullableList(sampleWiseAgg(group, outLabels, AggOp.MAX));
            case COUNT -> nullableList(sampleWiseAgg(group, outLabels, AggOp.COUNT));
            case STDDEV -> nullableList(sampleWiseAgg(group, outLabels, AggOp.STDDEV));
            case STDVAR -> nullableList(sampleWiseAgg(group, outLabels, AggOp.STDVAR));
            case GROUP -> nullableList(sampleWiseAgg(group, outLabels, AggOp.GROUP));
            case TOPK -> topBottomK(group, numericParam, true);
            case BOTTOMK -> topBottomK(group, numericParam, false);
            case QUANTILE -> nullableList(quantileAgg(group, outLabels, numericParam));
            case COUNT_VALUES -> throw new IllegalStateException("COUNT_VALUES should be handled directly in visit(AggregationPlanNode)");
        };
    }

    private static List<TimeSeries> nullableList(TimeSeries ts) {
        return ts == null ? Collections.emptyList() : List.of(ts);
    }

    private enum AggOp {
        SUM,
        AVG,
        MIN,
        MAX,
        COUNT,
        STDDEV,
        STDVAR,
        GROUP
    }

    private TimeSeries sampleWiseAgg(List<TimeSeries> group, Labels outLabels, AggOp op) {
        long[] evalTimestamps = evalParams.evalTimestamps();
        List<Sample> resultSamples = new ArrayList<>();

        for (long ts : evalTimestamps) {
            // Collect all float values and histogram samples
            List<Double> allValues = new ArrayList<>();
            List<HistogramSample> histSamples = new ArrayList<>();
            boolean hasAnySample = false;
            for (TimeSeries series : group) {
                Double val = getSampleValueAt(series, ts);
                if (val != null) {
                    allValues.add(val);
                    hasAnySample = true;
                } else {
                    HistogramSample hs = getHistogramSampleAt(series, ts);
                    if (hs != null) {
                        histSamples.add(hs);
                        hasAnySample = true;
                    }
                }
            }

            // For GROUP, produce 1.0 if any sample (float or histogram) exists
            if (op == AggOp.GROUP && hasAnySample) {
                resultSamples.add(new FloatSample(ts, 1.0));
                continue;
            }

            // For SUM/AVG: histogram support
            if ((op == AggOp.SUM || op == AggOp.AVG) && !histSamples.isEmpty() && allValues.isEmpty()) {
                // All histograms: sum them
                HistogramSample sum = histSamples.getFirst();
                for (int i = 1; i < histSamples.size(); i++) {
                    sum = sum.add(histSamples.get(i));
                }
                if (op == AggOp.AVG) {
                    sum = sum.divide(histSamples.size());
                }
                resultSamples.add(
                    new HistogramSample(
                        ts,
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
                continue;
            }

            // For COUNT: count both float and histogram samples
            if (op == AggOp.COUNT && hasAnySample) {
                resultSamples.add(new FloatSample(ts, (double) (allValues.size() + histSamples.size())));
                continue;
            }

            if (allValues.isEmpty()) continue;

            boolean hasNaN = allValues.stream().anyMatch(v -> Double.isNaN(v));
            // For GROUP, we include all values; for others, separate NaN handling
            List<Double> values = new ArrayList<>();
            for (Double v : allValues) {
                if (!Double.isNaN(v)) values.add(v);
            }

            double result = switch (op) {
                case SUM -> kahanSum(allValues);
                case AVG -> kahanAvg(allValues);
                case MIN -> {
                    // NaN is ignored for min — take min of all values, NaN sorts high
                    double min = Double.POSITIVE_INFINITY;
                    for (Double v : allValues) {
                        if (Double.isNaN(v)) continue;
                        if (v < min) min = v;
                    }
                    yield values.isEmpty() ? Double.NaN : min;
                }
                case MAX -> {
                    // NaN is ignored for max — take max of all values, NaN sorts low
                    double max = Double.NEGATIVE_INFINITY;
                    for (Double v : allValues) {
                        if (Double.isNaN(v)) continue;
                        if (v > max) max = v;
                    }
                    yield values.isEmpty() ? Double.NaN : max;
                }
                case COUNT -> (double) allValues.size();
                case STDDEV -> {
                    if (hasNaN) yield Double.NaN;
                    boolean hasInfSD = allValues.stream().anyMatch(v -> Double.isInfinite(v));
                    if (hasInfSD) yield Double.NaN;
                    if (values.size() <= 1) yield 0.0;
                    double sdMean = kahanAvg(values);
                    double sdVariance = 0;
                    for (Double v : values) {
                        double delta = v - sdMean;
                        sdVariance += delta * delta;
                    }
                    yield Math.sqrt(sdVariance / values.size());
                }
                case STDVAR -> {
                    if (hasNaN) yield Double.NaN;
                    boolean hasInfSV = allValues.stream().anyMatch(v -> Double.isInfinite(v));
                    if (hasInfSV) yield Double.NaN;
                    if (values.size() <= 1) yield 0.0;
                    double svMean = kahanAvg(values);
                    double svVariance = 0;
                    for (Double v : values) {
                        double delta = v - svMean;
                        svVariance += delta * delta;
                    }
                    yield svVariance / values.size();
                }
                case GROUP -> 1.0;
            };

            resultSamples.add(new FloatSample(ts, result));
        }

        if (resultSamples.isEmpty()) return null;
        return new TimeSeries(resultSamples, outLabels, evalParams.startMs(), evalParams.endMs(), evalParams.stepMs(), null);
    }

    private List<TimeSeries> topBottomK(List<TimeSeries> group, Double k, boolean isTop) {
        if (k == null || k <= 0) return Collections.emptyList();
        int kInt = k.intValue();

        // Filter out series that only contain histogram samples (no float values)
        List<TimeSeries> floatSeries = new ArrayList<>();
        for (TimeSeries ts : group) {
            if (!Double.isNaN(getLatestValue(ts)) || hasAnyFloatSample(ts)) {
                floatSeries.add(ts);
            }
        }

        // Sort by latest sample value, NaN always sorts to the end
        List<TimeSeries> sorted = new ArrayList<>(floatSeries);
        sorted.sort((a, b) -> {
            double va = getLatestValue(a);
            double vb = getLatestValue(b);
            if (Double.isNaN(va) && Double.isNaN(vb)) return 0;
            if (Double.isNaN(va)) return 1;  // NaN goes last always
            if (Double.isNaN(vb)) return -1;
            return isTop ? Double.compare(vb, va) : Double.compare(va, vb);
        });

        // topk/bottomk preserves original labels including __name__
        return sorted.subList(0, Math.min(kInt, sorted.size()));
    }

    private TimeSeries quantileAgg(List<TimeSeries> group, Labels outLabels, Double phi) {
        if (phi == null) phi = 0.5;
        double phiVal = phi;

        long[] evalTimestamps = evalParams.evalTimestamps();
        List<Sample> resultSamples = new ArrayList<>();

        for (long ts : evalTimestamps) {
            List<Double> allValues = new ArrayList<>();
            for (TimeSeries series : group) {
                Double val = getSampleValueAt(series, ts);
                if (val != null) {
                    allValues.add(val);
                }
            }

            if (allValues.isEmpty()) continue;

            // In Prometheus, NaN sorts as less than any other value for quantile
            // Sort all values with NaN < everything else
            allValues.sort((a, b) -> {
                if (Double.isNaN(a) && Double.isNaN(b)) return 0;
                if (Double.isNaN(a)) return -1;
                if (Double.isNaN(b)) return 1;
                return Double.compare(a, b);
            });
            double result = percentile(allValues, phiVal);
            resultSamples.add(new FloatSample(ts, result));
        }

        if (resultSamples.isEmpty()) return null;
        return new TimeSeries(resultSamples, outLabels, evalParams.startMs(), evalParams.endMs(), evalParams.stepMs(), null);
    }

    private static boolean isValidLabelName(String name) {
        if (name == null || name.isEmpty()) return false;
        char c = name.charAt(0);
        if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_')) return false;
        for (int i = 1; i < name.length(); i++) {
            c = name.charAt(i);
            if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_')) return false;
        }
        return true;
    }

    private List<TimeSeries> countValues(
        List<TimeSeries> allSeries,
        String labelName,
        GroupingModifier modifier,
        List<String> groupLabels
    ) {
        if (labelName == null) labelName = "value";
        if (!isValidLabelName(labelName)) {
            throw new IllegalArgumentException("invalid label name \"" + labelName + "\"");
        }

        long[] evalTimestamps = evalParams.evalTimestamps();

        // For each series, compute its output label set (group labels + value label)
        // Then count occurrences per output label set per timestamp
        // Key: output label signature, Value: (labels, Map<timestamp, count>)
        Map<String, Labels> sigToLabels = new LinkedHashMap<>();
        Map<String, Map<Long, Integer>> sigToCounts = new LinkedHashMap<>();

        for (long ts : evalTimestamps) {
            for (TimeSeries series : allSeries) {
                // Try float value first, then histogram
                String valStr;
                Double val = getSampleValueAt(series, ts);
                if (val != null && !isStaleNaN(val)) {
                    valStr = formatValue(val);
                } else {
                    HistogramSample hs = getHistogramSampleAt(series, ts);
                    if (hs == null) continue;
                    valStr = hs.toCompactString();
                }

                // Compute output labels for this series: apply grouping, remove __name__, set value label
                Map<String, String> outMap = new LinkedHashMap<>();
                Map<String, String> seriesLabels = series.getLabels().toMapView();

                if (modifier == GroupingModifier.BY) {
                    for (String label : groupLabels) {
                        String v = seriesLabels.get(label);
                        if (v != null) outMap.put(label, v);
                    }
                } else if (modifier == GroupingModifier.WITHOUT) {
                    for (Map.Entry<String, String> e : seriesLabels.entrySet()) {
                        if (!groupLabels.contains(e.getKey()) && !NAME_LABEL.equals(e.getKey())) {
                            outMap.put(e.getKey(), e.getValue());
                        }
                    }
                }
                // No modifier: empty base labels (fully aggregated)

                // Remove and overwrite the target label
                outMap.remove(NAME_LABEL);
                outMap.put(labelName, valStr);

                Labels outLabels = ByteLabels.fromMap(outMap);
                String sig = new TreeMap<>(outMap).toString();

                sigToLabels.putIfAbsent(sig, outLabels);
                sigToCounts.computeIfAbsent(sig, k -> new LinkedHashMap<>()).merge(ts, 1, Integer::sum);
            }
        }

        List<TimeSeries> result = new ArrayList<>();
        for (Map.Entry<String, Labels> e : sigToLabels.entrySet()) {
            String sig = e.getKey();
            Labels labels = e.getValue();
            Map<Long, Integer> counts = sigToCounts.get(sig);

            List<Sample> samples = new ArrayList<>();
            for (Map.Entry<Long, Integer> ce : counts.entrySet()) {
                samples.add(new FloatSample(ce.getKey(), ce.getValue()));
            }
            result.add(new TimeSeries(samples, labels, evalParams.startMs(), evalParams.endMs(), evalParams.stepMs(), null));
        }
        return result;
    }

    // ==================== BinaryExprPlanNode ====================

    @Override
    public PromQLResult visit(BinaryExprPlanNode node) {
        PromQLResult leftResult = process(node.getLeft());
        PromQLResult rightResult = process(node.getRight());

        BinaryOp op = node.getOperator();

        // Scalar-scalar
        if (leftResult.isScalar() && rightResult.isScalar()) {
            double val = applyBinaryOp(op, leftResult.getScalarValue(), rightResult.getScalarValue(), node.isBoolModifier());
            return PromQLResult.scalar(val, evalParams.startMs());
        }

        // Vector-scalar or scalar-vector
        if (leftResult.isScalar() || rightResult.isScalar()) {
            PromQLResult result = applyVectorScalarOp(leftResult, rightResult, node);
            // Vector-scalar ops (like unary negation) always drop __name__
            result.withNameDropped(true);
            return result;
        }

        // Vector-vector
        PromQLResult result = applyVectorVectorOp(leftResult, rightResult, node);
        // Propagate nameDropped: for set ops (and/or/unless), only from left side
        // since set ops return left-side series with original labels
        if (op.isSetOperator()) {
            if (leftResult.isNameDropped() && !leftResult.getSeries().isEmpty()) {
                result.withNameDropped(true);
            }
        } else if ((leftResult.isNameDropped() && !leftResult.getSeries().isEmpty())
            || (rightResult.isNameDropped() && !rightResult.getSeries().isEmpty())) {
                result.withNameDropped(true);
            }
        return result;
    }

    private PromQLResult applyVectorScalarOp(PromQLResult left, PromQLResult right, BinaryExprPlanNode node) {
        boolean scalarOnLeft = left.isScalar();
        double scalarVal = scalarOnLeft ? left.getScalarValue() : right.getScalarValue();
        List<TimeSeries> vectorSeries = scalarOnLeft ? right.getSeries() : left.getSeries();
        BinaryOp op = node.getOperator();

        List<TimeSeries> result = new ArrayList<>();
        for (TimeSeries ts : vectorSeries) {
            List<Sample> newSamples = new ArrayList<>();
            List<Sample> sampleList = ts.getSamples().toList();

            for (Sample sample : sampleList) {
                long sTimestamp = sample.getTimestamp();

                // Handle histogram * scalar or histogram / scalar
                if (sample instanceof HistogramSample hs) {
                    if (op == BinaryOp.MUL || op == BinaryOp.DIV) {
                        HistogramSample resultHist;
                        if (op == BinaryOp.MUL) {
                            resultHist = hs.multiply(scalarVal);
                        } else {
                            // histogram / scalar
                            resultHist = scalarOnLeft ? null : hs.divide(scalarVal);
                        }
                        if (resultHist != null) {
                            newSamples.add(
                                new HistogramSample(
                                    sTimestamp,
                                    resultHist.getSchema(),
                                    resultHist.getSum(),
                                    resultHist.getCount(),
                                    resultHist.getZeroCount(),
                                    resultHist.getZeroThreshold(),
                                    resultHist.getPositiveSpans(),
                                    resultHist.getPositiveBuckets(),
                                    resultHist.getNegativeSpans(),
                                    resultHist.getNegativeBuckets(),
                                    resultHist.getCustomValues(),
                                    resultHist.getCounterResetHint()
                                )
                            );
                        }
                    }
                    // Other ops on histograms with scalars: skip
                    continue;
                }

                double sValue = sample.getValue();
                double lv = scalarOnLeft ? scalarVal : sValue;
                double rv = scalarOnLeft ? sValue : scalarVal;
                double val = applyBinaryOp(op, lv, rv, node.isBoolModifier());

                if (!node.isBoolModifier() && op.isComparison()) {
                    // Comparison without bool: filter
                    if (!Double.isNaN(val)) {
                        newSamples.add(new FloatSample(sTimestamp, sValue));
                    }
                } else {
                    newSamples.add(new FloatSample(sTimestamp, val));
                }
            }

            if (!newSamples.isEmpty()) {
                // Drop __name__ for binary ops
                Labels outLabels = dropLabel(ts.getLabels(), NAME_LABEL);
                result.add(new TimeSeries(newSamples, outLabels, ts.getMinTimestamp(), ts.getMaxTimestamp(), ts.getStep(), ts.getAlias()));
            }
        }

        // Check for duplicate output labelsets (e.g., unary negation of series differing only in __name__)
        Set<String> outputSignatures = new HashSet<>();
        for (TimeSeries ts : result) {
            String sig = ts.getLabels().toMapView().toString();
            if (!outputSignatures.add(sig)) {
                throw new IllegalArgumentException("duplicate labelset in output of binary operation " + op.getSymbol());
            }
        }

        return PromQLResult.vector(result);
    }

    private PromQLResult applyVectorVectorOp(PromQLResult left, PromQLResult right, BinaryExprPlanNode node) {
        BinaryOp op = node.getOperator();
        VectorMatchingModifier matching = node.getVectorMatching();

        // For set ops (and/or/unless)
        if (op.isSetOperator()) {
            return applySetOp(left.getSeries(), right.getSeries(), op, matching);
        }

        boolean manyToOne = matching != null && matching.getGroupType() == VectorMatchingModifier.GroupType.GROUP_LEFT;
        boolean oneToMany = matching != null && matching.getGroupType() == VectorMatchingModifier.GroupType.GROUP_RIGHT;

        // Build signature map for the right side
        Map<String, List<TimeSeries>> rightBySignature = new LinkedHashMap<>();
        for (TimeSeries ts : right.getSeries()) {
            String sig = computeMatchSignature(ts.getLabels(), matching);
            rightBySignature.computeIfAbsent(sig, k -> new ArrayList<>()).add(ts);
        }

        // For one-to-one matching, check for many-to-one cardinality violations
        // Prometheus detects this BEFORE applying comparison filters
        if (!manyToOne && !oneToMany) {
            Map<String, Integer> rightMatchCounts = new LinkedHashMap<>();
            for (TimeSeries leftTs : left.getSeries()) {
                String sig = computeMatchSignature(leftTs.getLabels(), matching);
                List<TimeSeries> rightMatches = rightBySignature.getOrDefault(sig, Collections.emptyList());
                if (!rightMatches.isEmpty()) {
                    if (rightMatches.size() > 1) {
                        throw new IllegalArgumentException(
                            "many-to-many matching not allowed: many series on right side match to one on left for " + op.getSymbol()
                        );
                    }
                    rightMatchCounts.merge(sig, 1, Integer::sum);
                    if (rightMatchCounts.get(sig) > 1) {
                        throw new IllegalArgumentException("many-to-one matching not allowed without group_left for " + op.getSymbol());
                    }
                }
            }
        }

        List<TimeSeries> result = new ArrayList<>();
        for (TimeSeries leftTs : left.getSeries()) {
            String sig = computeMatchSignature(leftTs.getLabels(), matching);
            List<TimeSeries> rightMatches = rightBySignature.getOrDefault(sig, Collections.emptyList());

            if (rightMatches.isEmpty()) continue;

            for (TimeSeries rightTs : rightMatches) {
                List<Sample> newSamples = new ArrayList<>();
                List<Sample> leftSampleList = leftTs.getSamples().toList();

                for (Sample leftSample : leftSampleList) {
                    long lsTimestamp = leftSample.getTimestamp();

                    // Handle histogram on left side
                    if (leftSample instanceof HistogramSample leftH) {
                        // Check for histogram * float or histogram / float
                        if (op == BinaryOp.MUL || op == BinaryOp.DIV) {
                            Double rv = getSampleValueAt(rightTs, lsTimestamp);
                            if (rv == null) continue;
                            HistogramSample resultHist = (op == BinaryOp.MUL) ? leftH.multiply(rv) : leftH.divide(rv);
                            newSamples.add(
                                new HistogramSample(
                                    lsTimestamp,
                                    resultHist.getSchema(),
                                    resultHist.getSum(),
                                    resultHist.getCount(),
                                    resultHist.getZeroCount(),
                                    resultHist.getZeroThreshold(),
                                    resultHist.getPositiveSpans(),
                                    resultHist.getPositiveBuckets(),
                                    resultHist.getNegativeSpans(),
                                    resultHist.getNegativeBuckets(),
                                    resultHist.getCustomValues(),
                                    resultHist.getCounterResetHint()
                                )
                            );
                            continue;
                        }

                        HistogramSample rightH = getHistogramSampleAt(rightTs, lsTimestamp);
                        if (rightH == null) continue;

                        if (op == BinaryOp.EQ || op == BinaryOp.NEQ) {
                            boolean equal = leftH.contentEquals(rightH);
                            if (op == BinaryOp.EQ) {
                                if (node.isBoolModifier()) {
                                    newSamples.add(new FloatSample(lsTimestamp, equal ? 1.0 : 0.0));
                                } else if (equal) {
                                    // Return the histogram itself
                                    newSamples.add(
                                        new HistogramSample(
                                            lsTimestamp,
                                            leftH.getSchema(),
                                            leftH.getSum(),
                                            leftH.getCount(),
                                            leftH.getZeroCount(),
                                            leftH.getZeroThreshold(),
                                            leftH.getPositiveSpans(),
                                            leftH.getPositiveBuckets(),
                                            leftH.getNegativeSpans(),
                                            leftH.getNegativeBuckets(),
                                            leftH.getCustomValues(),
                                            leftH.getCounterResetHint()
                                        )
                                    );
                                }
                            } else { // NEQ
                                if (node.isBoolModifier()) {
                                    newSamples.add(new FloatSample(lsTimestamp, equal ? 0.0 : 1.0));
                                } else if (!equal) {
                                    newSamples.add(
                                        new HistogramSample(
                                            lsTimestamp,
                                            leftH.getSchema(),
                                            leftH.getSum(),
                                            leftH.getCount(),
                                            leftH.getZeroCount(),
                                            leftH.getZeroThreshold(),
                                            leftH.getPositiveSpans(),
                                            leftH.getPositiveBuckets(),
                                            leftH.getNegativeSpans(),
                                            leftH.getNegativeBuckets(),
                                            leftH.getCustomValues(),
                                            leftH.getCounterResetHint()
                                        )
                                    );
                                }
                            }
                        }
                        // Other ops on histogram-histogram: skip
                        continue;
                    }

                    double lsValue = leftSample.getValue();
                    Double rv = getSampleValueAt(rightTs, lsTimestamp);
                    if (rv == null) continue;

                    double val = applyBinaryOp(op, lsValue, rv, node.isBoolModifier());

                    if (!node.isBoolModifier() && op.isComparison()) {
                        if (!Double.isNaN(val)) {
                            newSamples.add(new FloatSample(lsTimestamp, lsValue));
                        }
                    } else {
                        newSamples.add(new FloatSample(lsTimestamp, val));
                    }
                }

                if (!newSamples.isEmpty()) {
                    Labels outLabels = computeBinaryResultLabels(leftTs.getLabels(), rightTs.getLabels(), matching);
                    result.add(new TimeSeries(newSamples, outLabels, evalParams.startMs(), evalParams.endMs(), evalParams.stepMs(), null));
                }

                if (!manyToOne && !oneToMany) break; // One-to-one: stop after first match
            }
        }

        // Check for duplicate output labelsets
        Set<String> outputSignatures = new HashSet<>();
        for (TimeSeries ts : result) {
            String sig = ts.getLabels().toMapView().toString();
            if (!outputSignatures.add(sig)) {
                throw new IllegalArgumentException("duplicate labelset in output of binary operation " + op.getSymbol());
            }
        }

        return PromQLResult.vector(result);
    }

    private PromQLResult applySetOp(List<TimeSeries> left, List<TimeSeries> right, BinaryOp op, VectorMatchingModifier matching) {
        Set<String> rightSignatures = new HashSet<>();
        for (TimeSeries ts : right) {
            rightSignatures.add(computeMatchSignature(ts.getLabels(), matching));
        }

        List<TimeSeries> result = new ArrayList<>();
        switch (op) {
            case AND -> {
                for (TimeSeries ts : left) {
                    if (rightSignatures.contains(computeMatchSignature(ts.getLabels(), matching))) {
                        result.add(ts);
                    }
                }
            }
            case OR -> {
                Set<String> leftSignatures = new HashSet<>();
                for (TimeSeries ts : left) {
                    leftSignatures.add(computeMatchSignature(ts.getLabels(), matching));
                    result.add(ts);
                }
                for (TimeSeries ts : right) {
                    if (!leftSignatures.contains(computeMatchSignature(ts.getLabels(), matching))) {
                        result.add(ts);
                    }
                }
            }
            case UNLESS -> {
                for (TimeSeries ts : left) {
                    if (!rightSignatures.contains(computeMatchSignature(ts.getLabels(), matching))) {
                        result.add(ts);
                    }
                }
            }
            default -> throw new IllegalArgumentException("Not a set operator: " + op);
        }

        return PromQLResult.vector(result);
    }

    // ==================== Helper methods ====================

    private String computeMatchSignature(Labels labels, VectorMatchingModifier matching) {
        Map<String, String> labelMap = labels.toMapView();
        TreeMap<String, String> sigLabels = new TreeMap<>();

        if (matching == null) {
            // Default: match on all labels except __name__
            for (Map.Entry<String, String> e : labelMap.entrySet()) {
                if (!NAME_LABEL.equals(e.getKey())) {
                    sigLabels.put(e.getKey(), e.getValue());
                }
            }
        } else if (matching.getMatchType() == VectorMatchingModifier.MatchType.ON) {
            for (String label : matching.getMatchLabels()) {
                String val = labelMap.get(label);
                if (val != null) {
                    sigLabels.put(label, val);
                }
            }
        } else {
            // IGNORING
            for (Map.Entry<String, String> e : labelMap.entrySet()) {
                if (!NAME_LABEL.equals(e.getKey()) && !matching.getMatchLabels().contains(e.getKey())) {
                    sigLabels.put(e.getKey(), e.getValue());
                }
            }
        }

        return sigLabels.toString();
    }

    private Labels computeBinaryResultLabels(Labels leftLabels, Labels rightLabels, VectorMatchingModifier matching) {
        Map<String, String> result = new LinkedHashMap<>();

        boolean isGroupLeft = matching != null && matching.getGroupType() == VectorMatchingModifier.GroupType.GROUP_LEFT;
        boolean isGroupRight = matching != null && matching.getGroupType() == VectorMatchingModifier.GroupType.GROUP_RIGHT;

        if (matching != null && matching.getMatchType() == VectorMatchingModifier.MatchType.ON) {
            if (isGroupLeft) {
                // group_left: keep ALL left labels, add promoted labels from right
                result.putAll(leftLabels.toMapView());
                result.remove(NAME_LABEL);
                Map<String, String> rightMap = rightLabels.toMapView();
                for (String label : matching.getGroupLabels()) {
                    String val = rightMap.get(label);
                    if (val != null) {
                        result.put(label, val);
                    }
                }
            } else if (isGroupRight) {
                // group_right: keep ALL right labels, add promoted labels from left
                result.putAll(rightLabels.toMapView());
                result.remove(NAME_LABEL);
                Map<String, String> leftMap = leftLabels.toMapView();
                for (String label : matching.getGroupLabels()) {
                    String val = leftMap.get(label);
                    if (val != null) {
                        result.put(label, val);
                    }
                }
            } else {
                // One-to-one ON: keep only the on() labels
                Map<String, String> leftMap = leftLabels.toMapView();
                for (String label : matching.getMatchLabels()) {
                    String val = leftMap.get(label);
                    if (val != null) {
                        result.put(label, val);
                    }
                }
            }
            return ByteLabels.fromMap(result);
        }

        if (matching != null && matching.getMatchType() == VectorMatchingModifier.MatchType.IGNORING) {
            if (isGroupLeft) {
                // group_left ignoring: keep ALL left labels, add promoted from right
                result.putAll(leftLabels.toMapView());
                result.remove(NAME_LABEL);
                Map<String, String> rightMap = rightLabels.toMapView();
                for (String label : matching.getGroupLabels()) {
                    String val = rightMap.get(label);
                    if (val != null) {
                        result.put(label, val);
                    }
                }
            } else if (isGroupRight) {
                // group_right ignoring: keep ALL right labels, add promoted from left
                result.putAll(rightLabels.toMapView());
                result.remove(NAME_LABEL);
                Map<String, String> leftMap = leftLabels.toMapView();
                for (String label : matching.getGroupLabels()) {
                    String val = leftMap.get(label);
                    if (val != null) {
                        result.put(label, val);
                    }
                }
            } else {
                // One-to-one IGNORING: keep all left labels except ignored and __name__
                result.putAll(leftLabels.toMapView());
                result.remove(NAME_LABEL);
                for (String label : matching.getMatchLabels()) {
                    result.remove(label);
                }
            }
            return ByteLabels.fromMap(result);
        }

        // Default: all left labels except __name__
        result.putAll(leftLabels.toMapView());
        result.remove(NAME_LABEL);
        return ByteLabels.fromMap(result);
    }

    /**
     * Prometheus-style Kahan summation increment that handles Inf correctly.
     * Ported from Prometheus Go source kahanSumInc().
     */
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

    /**
     * Compute average using kahanSum/count when possible, falling back to incremental mean
     * when the sum overflows for finite inputs.
     */
    static double kahanAvg(List<Double> values) {
        if (values.isEmpty()) return Double.NaN;
        double sum = kahanSum(values);
        if (Double.isInfinite(sum) && values.stream().noneMatch(v -> Double.isInfinite(v))) {
            // Sum overflowed but no Inf in input: fall back to incremental mean
            return incrementalMean(values);
        }
        return sum / values.size();
    }

    /**
     * Kahan-compensated incremental mean — handles same-sign extreme values without overflow.
     */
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
     * Interleaving ensures that opposite-sign values near MAX_VALUE cancel before accumulating.
     */
    static double kahanSum(List<Double> values) {
        if (values.isEmpty()) return 0;

        // Separate into negative and non-negative (including NaN)
        List<Double> neg = new ArrayList<>();
        List<Double> pos = new ArrayList<>();
        for (double v : values) {
            if (!Double.isNaN(v) && v < 0) neg.add(v);
            else pos.add(v);
        }

        // Interleave: alternate negative and positive to minimize overflow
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

    private static double applyBinaryOp(BinaryOp op, double left, double right, boolean boolModifier) {
        return switch (op) {
            case ADD -> left + right;
            case SUB -> left - right;
            case MUL -> left * right;
            case DIV -> left / right;
            case MOD -> right == 0 ? Double.NaN : left % right;
            case POW -> Math.pow(left, right);
            case EQ -> boolModifier ? (left == right ? 1.0 : 0.0) : (left == right ? left : Double.NaN);
            case NEQ -> boolModifier ? (left != right ? 1.0 : 0.0) : (left != right ? left : Double.NaN);
            case LT -> boolModifier ? (left < right ? 1.0 : 0.0) : (left < right ? left : Double.NaN);
            case GT -> boolModifier ? (left > right ? 1.0 : 0.0) : (left > right ? left : Double.NaN);
            case LTE -> boolModifier ? (left <= right ? 1.0 : 0.0) : (left <= right ? left : Double.NaN);
            case GTE -> boolModifier ? (left >= right ? 1.0 : 0.0) : (left >= right ? left : Double.NaN);
            case AND, OR, UNLESS -> throw new IllegalStateException("Set ops handled separately");
        };
    }

    private static Labels dropLabel(Labels labels, String labelName) {
        Map<String, String> map = new LinkedHashMap<>(labels.toMapView());
        map.remove(labelName);
        return ByteLabels.fromMap(map);
    }

    private static Double getSampleValueAt(TimeSeries ts, long timestamp) {
        SampleList samples = ts.getSamples();
        List<Sample> list = samples.toList();
        // First try exact timestamp match
        for (Sample s : list) {
            if (s.getTimestamp() == timestamp) {
                // Skip histogram samples for float operations
                if (s instanceof HistogramSample) return null;
                return s.getValue();
            }
        }
        // For instant vectors (single sample with original timestamp), return the single sample
        if (list.size() == 1) {
            Sample s = list.getFirst();
            if (s instanceof HistogramSample) return null;
            return s.getValue();
        }
        return null;
    }

    /**
     * Get the histogram sample at a given timestamp, or null if not found or not a histogram.
     */
    public static HistogramSample getHistogramSampleAt(TimeSeries ts, long timestamp) {
        List<Sample> list = ts.getSamples().toList();
        for (Sample s : list) {
            if (s.getTimestamp() == timestamp && s instanceof HistogramSample hs) {
                return hs;
            }
        }
        if (list.size() == 1 && list.getFirst() instanceof HistogramSample hs) {
            return hs;
        }
        return null;
    }

    /**
     * Get the latest sample (of any type) from a TimeSeries.
     */
    public static Sample getLatestSample(TimeSeries ts) {
        List<Sample> list = ts.getSamples().toList();
        if (list.isEmpty()) return null;
        return list.getLast();
    }

    private static double getLatestValue(TimeSeries ts) {
        SampleList samples = ts.getSamples();
        if (samples.size() == 0) return Double.NaN;
        // Skip histogram samples — find latest float sample
        List<Sample> list = samples.toList();
        for (int i = list.size() - 1; i >= 0; i--) {
            if (!(list.get(i) instanceof HistogramSample)) {
                return list.get(i).getValue();
            }
        }
        return Double.NaN;
    }

    private static boolean hasAnyFloatSample(TimeSeries ts) {
        List<Sample> list = ts.getSamples().toList();
        for (Sample s : list) {
            if (!(s instanceof HistogramSample)) return true;
        }
        return false;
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

    private static String formatValue(double val) {
        if (val == Math.floor(val) && !Double.isInfinite(val)) {
            return String.valueOf((long) val);
        }
        return String.valueOf(val);
    }
}
