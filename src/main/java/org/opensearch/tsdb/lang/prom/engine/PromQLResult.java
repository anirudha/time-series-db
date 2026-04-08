/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.lang.prom.engine;

import org.opensearch.tsdb.query.aggregator.TimeSeries;

import java.util.Collections;
import java.util.List;

/**
 * Result of evaluating a PromQL expression.
 * Can represent a scalar value, an instant vector, or a range matrix.
 */
public class PromQLResult {

    /**
     * The type of PromQL result.
     */
    public enum ResultType {
        SCALAR,
        VECTOR,
        MATRIX;

        /**
         * Returns the Prometheus API result type name.
         */
        public String toPromName() {
            return name().toLowerCase(java.util.Locale.ROOT);
        }
    }

    private final ResultType resultType;
    private final List<TimeSeries> series;
    private final double scalarValue;
    private final long scalarTimestamp;
    private boolean nameDropped;

    PromQLResult(ResultType resultType, List<TimeSeries> series, double scalarValue, long scalarTimestamp) {
        this.resultType = resultType;
        this.series = series;
        this.scalarValue = scalarValue;
        this.scalarTimestamp = scalarTimestamp;
    }

    /**
     * Whether __name__ should be dropped from the output (delayed dropping model).
     */
    public boolean isNameDropped() {
        return nameDropped;
    }

    public PromQLResult withNameDropped(boolean dropped) {
        this.nameDropped = dropped;
        return this;
    }

    /**
     * Creates a matrix result (range query output).
     */
    public static PromQLResult matrix(List<TimeSeries> series) {
        return new PromQLResult(ResultType.MATRIX, series, Double.NaN, 0);
    }

    /**
     * Creates a vector result (instant query output).
     */
    public static PromQLResult vector(List<TimeSeries> series) {
        return new PromQLResult(ResultType.VECTOR, series, Double.NaN, 0);
    }

    /**
     * Creates a scalar result.
     */
    public static PromQLResult scalar(double value, long timestamp) {
        return new PromQLResult(ResultType.SCALAR, Collections.emptyList(), value, timestamp);
    }

    /**
     * Creates an empty vector result.
     */
    public static PromQLResult empty() {
        return new PromQLResult(ResultType.VECTOR, Collections.emptyList(), Double.NaN, 0);
    }

    public ResultType getResultType() {
        return resultType;
    }

    public List<TimeSeries> getSeries() {
        return series;
    }

    public double getScalarValue() {
        return scalarValue;
    }

    public long getScalarTimestamp() {
        return scalarTimestamp;
    }

    public boolean isScalar() {
        return resultType == ResultType.SCALAR;
    }
}
