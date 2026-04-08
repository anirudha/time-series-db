/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.lang.prom.promql.plan.nodes;

/**
 * Plan node representing a scalar (number literal) value.
 * This is a leaf node with no children.
 */
public class ScalarPlanNode extends PromPlanNode {
    private final double value;

    /**
     * Constructor for ScalarPlanNode.
     * @param id unique identifier
     * @param value the scalar value
     */
    public ScalarPlanNode(int id, double value) {
        super(id);
        this.value = value;
    }

    /**
     * Gets the scalar value.
     * @return the scalar value
     */
    public double getValue() {
        return value;
    }

    @Override
    public <T> T accept(PromPlanVisitor<T> visitor) {
        return visitor.visit(this);
    }

    @Override
    public String getExplainName() {
        return "Scalar[" + value + "]";
    }
}
