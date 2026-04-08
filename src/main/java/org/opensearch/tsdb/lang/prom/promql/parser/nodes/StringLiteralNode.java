/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.lang.prom.promql.parser.nodes;

/**
 * Represents a string literal in PromQL.
 * Example: "value", used as function arguments in label_replace, etc.
 */
public class StringLiteralNode extends PromASTNode {
    private final String value;

    /**
     * Constructor for StringLiteralNode.
     * @param value the string value (unquoted)
     */
    public StringLiteralNode(String value) {
        super();
        this.value = value;
    }

    /**
     * Gets the string value.
     * @return the string value
     */
    public String getValue() {
        return value;
    }

    @Override
    public <T> T accept(PromASTVisitor<T> visitor) {
        return visitor.visit(this);
    }
}
