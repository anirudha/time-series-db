/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.lang.prom.promql.parser.nodes;

/**
 * Represents a number literal in PromQL.
 * Example: 100, 0.9, 3.14
 */
public class NumberLiteralNode extends PromASTNode {
    private final double value;

    /**
     * Constructor for NumberLiteralNode.
     * @param value the numeric value
     */
    public NumberLiteralNode(double value) {
        super();
        this.value = value;
    }

    /**
     * Gets the numeric value.
     * @return the numeric value
     */
    public double getValue() {
        return value;
    }

    @Override
    public <T> T accept(PromASTVisitor<T> visitor) {
        return visitor.visit(this);
    }
}
