/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.lang.prom.promql.plan.nodes;

import org.opensearch.tsdb.lang.prom.common.BinaryOp;
import org.opensearch.tsdb.lang.prom.common.VectorMatchingModifier;

/**
 * Plan node representing a binary expression.
 * Contains two child plan subtrees (left and right operands) and the operator.
 */
public class BinaryExprPlanNode extends PromPlanNode {
    private final BinaryOp operator;
    private final boolean boolModifier;
    private final VectorMatchingModifier vectorMatching;

    /**
     * Constructor for BinaryExprPlanNode.
     * @param id unique identifier
     * @param operator the binary operator
     * @param boolModifier whether the bool modifier is present
     */
    public BinaryExprPlanNode(int id, BinaryOp operator, boolean boolModifier) {
        this(id, operator, boolModifier, null);
    }

    /**
     * Constructor for BinaryExprPlanNode with vector matching.
     * @param id unique identifier
     * @param operator the binary operator
     * @param boolModifier whether the bool modifier is present
     * @param vectorMatching the vector matching modifier, or null
     */
    public BinaryExprPlanNode(int id, BinaryOp operator, boolean boolModifier, VectorMatchingModifier vectorMatching) {
        super(id);
        this.operator = operator;
        this.boolModifier = boolModifier;
        this.vectorMatching = vectorMatching;
    }

    /**
     * Gets the binary operator.
     * @return the binary operator
     */
    public BinaryOp getOperator() {
        return operator;
    }

    /**
     * Whether the bool modifier is present.
     * @return true if the bool modifier is present
     */
    public boolean isBoolModifier() {
        return boolModifier;
    }

    /**
     * Gets the left operand plan subtree.
     * @return the left child plan node
     */
    public PromPlanNode getLeft() {
        return children.get(0);
    }

    /**
     * Gets the right operand plan subtree.
     * @return the right child plan node
     */
    public PromPlanNode getRight() {
        return children.get(1);
    }

    /**
     * Gets the vector matching modifier.
     * @return the vector matching modifier, or null if none
     */
    public VectorMatchingModifier getVectorMatching() {
        return vectorMatching;
    }

    @Override
    public <T> T accept(PromPlanVisitor<T> visitor) {
        return visitor.visit(this);
    }

    @Override
    public String getExplainName() {
        return "BinaryExpr[" + operator.getSymbol() + "]";
    }
}
