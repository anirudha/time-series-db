/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.lang.prom.common;

/**
 * Binary operators in PromQL with precedence and associativity metadata.
 *
 * <p>Precedence levels (lowest to highest):
 * <ol>
 *   <li>or</li>
 *   <li>and, unless</li>
 *   <li>==, !=, &lt;, &gt;, &lt;=, &gt;=</li>
 *   <li>+, -</li>
 *   <li>*, /, %</li>
 *   <li>^ (right-associative)</li>
 * </ol>
 */
public enum BinaryOp {
    // Arithmetic operators
    ADD("+", 4, true),
    SUB("-", 4, true),
    MUL("*", 5, true),
    DIV("/", 5, true),
    MOD("%", 5, true),
    POW("^", 6, false),

    // Comparison operators
    EQ("==", 3, true),
    NEQ("!=", 3, true),
    LT("<", 3, true),
    GT(">", 3, true),
    LTE("<=", 3, true),
    GTE(">=", 3, true),

    // Logical/set operators
    AND("and", 2, true),
    OR("or", 1, true),
    UNLESS("unless", 2, true);

    private final String symbol;
    private final int precedence;
    private final boolean leftAssociative;

    BinaryOp(String symbol, int precedence, boolean leftAssociative) {
        this.symbol = symbol;
        this.precedence = precedence;
        this.leftAssociative = leftAssociative;
    }

    /**
     * Gets the operator symbol.
     * @return the operator symbol string
     */
    public String getSymbol() {
        return symbol;
    }

    /**
     * Gets the precedence level.
     * @return the precedence level (higher binds tighter)
     */
    public int getPrecedence() {
        return precedence;
    }

    /**
     * Whether this operator is left-associative.
     * @return true if left-associative
     */
    public boolean isLeftAssociative() {
        return leftAssociative;
    }

    /**
     * Whether this is an arithmetic operator.
     * @return true for +, -, *, /, %, ^
     */
    public boolean isArithmetic() {
        return this == ADD || this == SUB || this == MUL || this == DIV || this == MOD || this == POW;
    }

    /**
     * Whether this is a comparison operator.
     * @return true for ==, !=, &lt;, &gt;, &lt;=, &gt;=
     */
    public boolean isComparison() {
        return this == EQ || this == NEQ || this == LT || this == GT || this == LTE || this == GTE;
    }

    /**
     * Whether this is a logical/set operator.
     * @return true for and, or, unless
     */
    public boolean isSetOperator() {
        return this == AND || this == OR || this == UNLESS;
    }

    /**
     * Parse binary operator from symbol string.
     * @param symbol the operator symbol
     * @return the corresponding binary operator
     */
    public static BinaryOp fromSymbol(String symbol) {
        for (BinaryOp op : values()) {
            if (op.symbol.equals(symbol)) {
                return op;
            }
        }
        throw new IllegalArgumentException("Unknown binary operator: " + symbol);
    }

    @Override
    public String toString() {
        return symbol;
    }
}
