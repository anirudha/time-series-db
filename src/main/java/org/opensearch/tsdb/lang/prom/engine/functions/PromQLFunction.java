/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.lang.prom.engine.functions;

import org.opensearch.tsdb.lang.prom.engine.EvalParams;
import org.opensearch.tsdb.lang.prom.engine.PromQLResult;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.PromPlanNode;

import java.util.List;

/**
 * Functional interface for PromQL function implementations.
 * Each function receives the evaluated children (vector/scalar results)
 * and any additional scalar arguments, plus the evaluation parameters.
 */
@FunctionalInterface
public interface PromQLFunction {

    /**
     * Applies this function to the given arguments.
     *
     * @param children evaluated child results (vector arguments)
     * @param childNodes the plan nodes corresponding to each child (for extracting metadata like rangeMs)
     * @param evalParams evaluation parameters (time range, step, etc.)
     * @return the function result
     */
    PromQLResult apply(List<PromQLResult> children, List<PromPlanNode> childNodes, EvalParams evalParams);
}
