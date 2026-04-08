/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.lang.prom.engine.functions;

import org.opensearch.tsdb.lang.prom.common.FunctionType;
import org.opensearch.tsdb.lang.prom.engine.PromQLResult;
import org.opensearch.tsdb.query.aggregator.TimeSeries;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Sort functions: sort() and sort_desc().
 */
public class SortFunctions {

    private SortFunctions() {}

    public static void register(FunctionRegistry registry) {
        registry.register(FunctionType.SORT, (children, childNodes, params) -> {
            if (children.isEmpty()) return PromQLResult.empty();
            List<TimeSeries> sorted = new ArrayList<>(children.getFirst().getSeries());
            sorted.sort(Comparator.comparingDouble(SortFunctions::getLatestValue));
            return PromQLResult.vector(sorted);
        });

        registry.register(FunctionType.SORT_DESC, (children, childNodes, params) -> {
            if (children.isEmpty()) return PromQLResult.empty();
            List<TimeSeries> sorted = new ArrayList<>(children.getFirst().getSeries());
            sorted.sort(Comparator.comparingDouble(SortFunctions::getLatestValue).reversed());
            return PromQLResult.vector(sorted);
        });
    }

    private static double getLatestValue(TimeSeries ts) {
        if (ts.getSamples().size() == 0) return Double.NaN;
        return ts.getSamples().getValue(ts.getSamples().size() - 1);
    }
}
