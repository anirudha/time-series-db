/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.lang.prom.promql.parser.nodes;

import org.opensearch.tsdb.lang.prom.common.UnaryOp;

/**
 * Represents a unary expression in PromQL.
 * Example: -http_requests_total, +metric
 */
public class UnaryExprNode extends PromASTNode {
    private final UnaryOp operator;

    /**
     * Constructor for UnaryExprNode.
     * @param operator the unary operator
     * @param expr the inner expression
     */
    public UnaryExprNode(UnaryOp operator, PromASTNode expr) {
        super();
        this.operator = operator;
        addChild(expr);
    }

    /**
     * Gets the unary operator.
     * @return the unary operator
     */
    public UnaryOp getOperator() {
        return operator;
    }

    /**
     * Gets the inner expression.
     * @return the inner expression
     */
    public PromASTNode getExpression() {
        return children.get(0);
    }

    @Override
    public <T> T accept(PromASTVisitor<T> visitor) {
        return visitor.visit(this);
    }
}
