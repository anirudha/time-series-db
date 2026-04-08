/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.lang.prom.promql.parser.nodes;

import org.opensearch.tsdb.lang.prom.common.BinaryOp;
import org.opensearch.tsdb.lang.prom.common.VectorMatchingModifier;

/**
 * Represents a binary expression in PromQL.
 * Example: rate(a[5m]) + rate(b[5m]), metric > 100, a and b
 */
public class BinaryExprNode extends PromASTNode {
    private final BinaryOp operator;
    private final boolean boolModifier;
    private final VectorMatchingModifier vectorMatching;

    /**
     * Constructor for BinaryExprNode.
     * @param left the left operand
     * @param operator the binary operator
     * @param right the right operand
     */
    public BinaryExprNode(PromASTNode left, BinaryOp operator, PromASTNode right) {
        this(left, operator, right, false, null);
    }

    /**
     * Constructor for BinaryExprNode with bool modifier.
     * @param left the left operand
     * @param operator the binary operator
     * @param right the right operand
     * @param boolModifier whether the bool modifier is present
     */
    public BinaryExprNode(PromASTNode left, BinaryOp operator, PromASTNode right, boolean boolModifier) {
        this(left, operator, right, boolModifier, null);
    }

    /**
     * Constructor for BinaryExprNode with bool modifier and vector matching.
     * @param left the left operand
     * @param operator the binary operator
     * @param right the right operand
     * @param boolModifier whether the bool modifier is present
     * @param vectorMatching the vector matching modifier, or null
     */
    public BinaryExprNode(
        PromASTNode left,
        BinaryOp operator,
        PromASTNode right,
        boolean boolModifier,
        VectorMatchingModifier vectorMatching
    ) {
        super();
        this.operator = operator;
        this.boolModifier = boolModifier;
        this.vectorMatching = vectorMatching;
        addChild(left);
        addChild(right);
    }

    /**
     * Gets the binary operator.
     * @return the binary operator
     */
    public BinaryOp getOperator() {
        return operator;
    }

    /**
     * Whether the bool modifier is present (for comparison operators).
     * @return true if the bool modifier is present
     */
    public boolean isBoolModifier() {
        return boolModifier;
    }

    /**
     * Gets the left operand.
     * @return the left operand
     */
    public PromASTNode getLeft() {
        return children.get(0);
    }

    /**
     * Gets the right operand.
     * @return the right operand
     */
    public PromASTNode getRight() {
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
    public <T> T accept(PromASTVisitor<T> visitor) {
        return visitor.visit(this);
    }
}
