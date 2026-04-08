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
import org.opensearch.tsdb.lang.prom.common.FunctionType;
import org.opensearch.tsdb.lang.prom.engine.EvalParams;
import org.opensearch.tsdb.lang.prom.engine.PromQLResult;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.PromPlanNode;
import org.opensearch.tsdb.query.aggregator.TimeSeries;

import java.util.ArrayList;
import java.util.List;
import java.util.function.DoubleUnaryOperator;

/**
 * Math functions: abs, ceil, floor, round, sqrt, exp, ln, log2, log10, sgn, deg, rad.
 */
public class MathFunctions {

    private MathFunctions() {}

    public static void register(FunctionRegistry registry) {
        registry.register(FunctionType.ABS, unaryMath(Math::abs));
        registry.register(FunctionType.CEIL, unaryMath(Math::ceil));
        registry.register(FunctionType.FLOOR, unaryMath(Math::floor));
        registry.register(FunctionType.SQRT, unaryMath(Math::sqrt));
        registry.register(FunctionType.EXP, unaryMath(Math::exp));
        registry.register(FunctionType.LN, unaryMath(Math::log));
        registry.register(FunctionType.LOG2, unaryMath(v -> Math.log(v) / Math.log(2)));
        registry.register(FunctionType.LOG10, unaryMath(Math::log10));
        registry.register(FunctionType.SGN, unaryMath(Math::signum));
        registry.register(FunctionType.DEG, unaryMath(Math::toDegrees));
        registry.register(FunctionType.RAD, unaryMath(Math::toRadians));
        registry.register(FunctionType.ACOS, unaryMath(Math::acos));
        registry.register(FunctionType.ACOSH, unaryMath(v -> Math.log(v + Math.sqrt(v * v - 1))));
        registry.register(FunctionType.ASIN, unaryMath(Math::asin));
        registry.register(FunctionType.ASINH, unaryMath(v -> Math.log(v + Math.sqrt(v * v + 1))));
        registry.register(FunctionType.ATAN, unaryMath(Math::atan));
        registry.register(FunctionType.ATANH, unaryMath(v -> 0.5 * Math.log((1 + v) / (1 - v))));
        registry.register(FunctionType.COS, unaryMath(Math::cos));
        registry.register(FunctionType.COSH, unaryMath(Math::cosh));
        registry.register(FunctionType.SIN, unaryMath(Math::sin));
        registry.register(FunctionType.SINH, unaryMath(Math::sinh));
        registry.register(FunctionType.TAN, unaryMath(Math::tan));
        registry.register(FunctionType.TANH, unaryMath(Math::tanh));
        registry.register(FunctionType.ROUND, MathFunctions::round);
    }

    private static PromQLFunction unaryMath(DoubleUnaryOperator op) {
        return (children, childNodes, params) -> {
            if (children.isEmpty()) return PromQLResult.empty();
            List<TimeSeries> input = children.getFirst().getSeries();
            List<TimeSeries> result = new ArrayList<>();

            for (TimeSeries ts : input) {
                List<Sample> newSamples = new ArrayList<>();
                SampleList samples = ts.getSamples();
                for (Sample sample : samples) {
                    if (sample instanceof HistogramSample) {
                        continue;  // Skip histogram samples for math functions
                    }
                    newSamples.add(new FloatSample(sample.getTimestamp(), op.applyAsDouble(sample.getValue())));
                }
                if (newSamples.isEmpty()) {
                    continue;  // Skip series with only histogram samples
                }
                result.add(
                    new TimeSeries(newSamples, ts.getLabels(), ts.getMinTimestamp(), ts.getMaxTimestamp(), ts.getStep(), ts.getAlias())
                );
            }

            return PromQLResult.vector(result);
        };
    }

    private static PromQLResult round(List<PromQLResult> children, List<PromPlanNode> childNodes, EvalParams params) {
        if (children.isEmpty()) return PromQLResult.empty();

        // Second argument is the rounding precision (default 1)
        double toNearest = 1.0;
        if (children.size() > 1 && children.get(1).isScalar()) {
            toNearest = children.get(1).getScalarValue();
        }

        double precision = toNearest;
        List<TimeSeries> input = children.getFirst().getSeries();
        List<TimeSeries> result = new ArrayList<>();

        for (TimeSeries ts : input) {
            List<Sample> newSamples = new ArrayList<>();
            SampleList samples = ts.getSamples();
            for (Sample sample : samples) {
                if (sample instanceof HistogramSample) {
                    continue;  // Skip histogram samples
                }
                double val = sample.getValue();
                double rounded;
                if (precision == 0) {
                    rounded = val;
                } else {
                    // Use inverse multiplication to avoid float cancellation
                    double inverse = 1.0 / precision;
                    rounded = Math.floor(val * inverse + 0.5) / inverse;
                }
                newSamples.add(new FloatSample(sample.getTimestamp(), rounded));
            }
            if (newSamples.isEmpty()) {
                continue;  // Skip series with only histogram samples
            }
            result.add(new TimeSeries(newSamples, ts.getLabels(), ts.getMinTimestamp(), ts.getMaxTimestamp(), ts.getStep(), ts.getAlias()));
        }

        return PromQLResult.vector(result);
    }
}
