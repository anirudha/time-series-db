/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.lang.prom.promql.parser.nodes;

/**
 * Represents a subquery in PromQL.
 * Example: rate(http_requests_total[5m])[30m:1m]
 *
 * A subquery evaluates an inner expression over a range with a resolution step.
 */
public class SubqueryNode extends PromASTNode {
    /**
     * The range duration in milliseconds.
     */
    private final long rangeMs;

    /**
     * The step/resolution duration in milliseconds. 0 means default step.
     */
    private final long stepMs;

    /**
     * The offset duration in milliseconds. 0 means no offset.
     */
    private long offsetMs;

    /**
     * The @ timestamp in seconds. null means no @ modifier.
     */
    private Double atTimestamp;

    /**
     * Constructor for SubqueryNode.
     * @param innerExpr the inner expression to evaluate as a subquery
     * @param rangeMs the range duration in milliseconds
     * @param stepMs the step/resolution duration in milliseconds (0 for default)
     */
    public SubqueryNode(PromASTNode innerExpr, long rangeMs, long stepMs) {
        super();
        this.rangeMs = rangeMs;
        this.stepMs = stepMs;
        this.offsetMs = 0;
        this.atTimestamp = null;
        addChild(innerExpr);
    }

    /**
     * Gets the range duration in milliseconds.
     * @return the range duration
     */
    public long getRangeMs() {
        return rangeMs;
    }

    /**
     * Gets the step/resolution duration in milliseconds.
     * @return the step duration (0 for default)
     */
    public long getStepMs() {
        return stepMs;
    }

    /**
     * Gets the inner expression.
     * @return the inner expression node
     */
    public PromASTNode getInnerExpr() {
        return children.getFirst();
    }

    /**
     * Gets the offset duration in milliseconds.
     * @return the offset in ms (0 means no offset)
     */
    public long getOffsetMs() {
        return offsetMs;
    }

    /**
     * Sets the offset duration in milliseconds.
     * @param offsetMs the offset in ms
     */
    public void setOffsetMs(long offsetMs) {
        this.offsetMs = offsetMs;
    }

    /**
     * Gets the @ timestamp.
     * @return the @ timestamp in seconds, or null if not set
     */
    public Double getAtTimestamp() {
        return atTimestamp;
    }

    /**
     * Sets the @ timestamp.
     * @param atTimestamp the @ timestamp in seconds
     */
    public void setAtTimestamp(Double atTimestamp) {
        this.atTimestamp = atTimestamp;
    }

    @Override
    public <T> T accept(PromASTVisitor<T> visitor) {
        return visitor.visit(this);
    }
}
