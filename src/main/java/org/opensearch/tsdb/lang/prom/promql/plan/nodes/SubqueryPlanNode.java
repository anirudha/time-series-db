/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.lang.prom.promql.plan.nodes;

/**
 * Plan node for subqueries: expr[range:step].
 * Evaluates the inner expression at multiple timestamps within the range
 * and collects results as a range vector.
 */
public class SubqueryPlanNode extends PromPlanNode {
    private final long rangeMs;
    private final long stepMs;
    private final long offsetMs;
    private final Double atTimestamp;

    public SubqueryPlanNode(int id, PromPlanNode innerPlan, long rangeMs, long stepMs, long offsetMs, Double atTimestamp) {
        super(id);
        addChild(innerPlan);
        this.rangeMs = rangeMs;
        this.stepMs = stepMs;
        this.offsetMs = offsetMs;
        this.atTimestamp = atTimestamp;
    }

    public long getRangeMs() {
        return rangeMs;
    }

    public long getStepMs() {
        return stepMs;
    }

    public long getOffsetMs() {
        return offsetMs;
    }

    public Double getAtTimestamp() {
        return atTimestamp;
    }

    public PromPlanNode getInnerPlan() {
        return children.getFirst();
    }

    @Override
    public <T> T accept(PromPlanVisitor<T> visitor) {
        return visitor.visit(this);
    }

    @Override
    public String getExplainName() {
        return "Subquery[" + rangeMs + "ms:" + stepMs + "ms]";
    }
}
