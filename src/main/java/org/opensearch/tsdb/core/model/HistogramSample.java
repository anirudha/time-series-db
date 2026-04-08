/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.core.model;

import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;

import java.io.IOException;
import java.util.Arrays;

/**
 * A sample implementation that stores native Prometheus histogram data.
 * <p>
 * Native histograms use exponential bucket boundaries where bucket i covers
 * the range (base^i, base^(i+1)] with base = 2^(2^-schema).
 * <p>
 * Fields:
 * - schema: bucket resolution (-53 for custom buckets, otherwise -4..8 for exponential)
 * - sum: total sum of observed values
 * - count: total count of observations
 * - zeroCount: observations in the zero bucket
 * - zeroThreshold: width of the zero bucket (observations in range (-threshold, +threshold])
 * - positiveSpans/positiveBuckets: positive-side bucket data
 * - negativeSpans/negativeBuckets: negative-side bucket data
 * - customValues: custom bucket boundaries (when schema == -53)
 */
public class HistogramSample implements Sample {

    public static final int SCHEMA_CUSTOM_BUCKETS = -53;

    private final long timestamp;
    private final int schema;
    private final double sum;
    private final double count;
    private final double zeroCount;
    private final double zeroThreshold;
    private final Span[] positiveSpans;
    private final double[] positiveBuckets;  // delta-encoded in Prometheus, but we store absolute counts
    private final Span[] negativeSpans;
    private final double[] negativeBuckets;
    private final double[] customValues;  // custom bucket boundaries when schema == -53
    private final CounterResetHint counterResetHint;

    public enum CounterResetHint {
        NOT_COUNTER,  // Gauge histogram
        COUNTER_RESET,  // Counter was reset
        NO_COUNTER_RESET,  // No reset detected
        UNKNOWN  // Unknown (e.g., first sample)
    }

    /**
     * Represents a span of consecutive buckets.
     * offset: position of the first bucket relative to the previous span's end (or absolute for the first span)
     * length: number of consecutive populated buckets in this span
     */
    public record Span(int offset, int length) {
        public void writeTo(StreamOutput out) throws IOException {
            out.writeVInt(offset);
            out.writeVInt(length);
        }

        public static Span readFrom(StreamInput in) throws IOException {
            return new Span(in.readVInt(), in.readVInt());
        }
    }

    public HistogramSample(
        long timestamp,
        int schema,
        double sum,
        double count,
        double zeroCount,
        double zeroThreshold,
        Span[] positiveSpans,
        double[] positiveBuckets,
        Span[] negativeSpans,
        double[] negativeBuckets,
        double[] customValues,
        CounterResetHint counterResetHint
    ) {
        this.timestamp = timestamp;
        this.schema = schema;
        this.sum = sum;
        this.count = count;
        this.zeroCount = zeroCount;
        this.zeroThreshold = zeroThreshold;
        this.positiveSpans = positiveSpans != null ? positiveSpans : new Span[0];
        this.positiveBuckets = positiveBuckets != null ? positiveBuckets : new double[0];
        this.negativeSpans = negativeSpans != null ? negativeSpans : new Span[0];
        this.negativeBuckets = negativeBuckets != null ? negativeBuckets : new double[0];
        this.customValues = customValues;
        this.counterResetHint = counterResetHint != null ? counterResetHint : CounterResetHint.UNKNOWN;
    }

    @Override
    public long getTimestamp() {
        return timestamp;
    }

    @Override
    public ValueType valueType() {
        return ValueType.HISTOGRAM;
    }

    @Override
    public SampleType getSampleType() {
        return SampleType.HISTOGRAM_SAMPLE;
    }

    /**
     * For histogram samples, getValue() returns NaN since there's no single scalar value.
     * Use histogram-specific accessors instead.
     */
    @Override
    public double getValue() {
        return Double.NaN;
    }

    public int getSchema() {
        return schema;
    }

    public double getSum() {
        return sum;
    }

    public double getCount() {
        return count;
    }

    public double getZeroCount() {
        return zeroCount;
    }

    public double getZeroThreshold() {
        return zeroThreshold;
    }

    public Span[] getPositiveSpans() {
        return positiveSpans;
    }

    public double[] getPositiveBuckets() {
        return positiveBuckets;
    }

    public Span[] getNegativeSpans() {
        return negativeSpans;
    }

    public double[] getNegativeBuckets() {
        return negativeBuckets;
    }

    public double[] getCustomValues() {
        return customValues;
    }

    public CounterResetHint getCounterResetHint() {
        return counterResetHint;
    }

    /**
     * Returns the base for exponential bucket boundaries: base = 2^(2^-schema)
     */
    public double getBase() {
        return Math.pow(2, Math.pow(2, -schema));
    }

    /**
     * Returns the upper boundary of bucket at the given index for this schema.
     * For exponential histograms: boundary = base^index = 2^(index * 2^-schema)
     */
    public double getBucketBoundary(int index) {
        return Math.pow(2, index * Math.pow(2, -schema));
    }

    /**
     * Returns the lower boundary of bucket at the given index.
     */
    public double getBucketLowerBoundary(int index) {
        return getBucketBoundary(index - 1);
    }

    /**
     * Check if this is an empty histogram (no observations).
     */
    public boolean isEmpty() {
        return count == 0;
    }

    /**
     * Detect if this histogram represents a counter reset relative to the previous histogram.
     * Checks if count, zeroCount, sum, or any individual bucket count has decreased.
     * Matches Prometheus FloatHistogram.DetectReset() behavior.
     */
    public boolean detectReset(HistogramSample prev) {
        if (prev == null) return false;
        // Check overall counts
        if (this.count < prev.count) return true;
        if (this.zeroCount < prev.zeroCount) return true;
        // Check positive buckets
        if (bucketCountDecreased(
            prev.positiveSpans,
            prev.positiveBuckets,
            prev.schema,
            this.positiveSpans,
            this.positiveBuckets,
            this.schema
        )) return true;
        // Check negative buckets
        if (bucketCountDecreased(
            prev.negativeSpans,
            prev.negativeBuckets,
            prev.schema,
            this.negativeSpans,
            this.negativeBuckets,
            this.schema
        )) return true;
        return false;
    }

    /**
     * Check if any bucket count in 'curr' is less than the corresponding bucket in 'prev'.
     * Handles different schemas by expanding to the lower resolution.
     */
    private static boolean bucketCountDecreased(
        Span[] prevSpans,
        double[] prevBuckets,
        int prevSchema,
        Span[] currSpans,
        double[] currBuckets,
        int currSchema
    ) {
        int targetSchema = Math.min(prevSchema, currSchema);
        double[] prevExpanded = expandBuckets(prevSpans, prevBuckets, prevSchema, targetSchema);
        double[] currExpanded = expandBuckets(currSpans, currBuckets, currSchema, targetSchema);
        // Check each bucket position
        int len = Math.max(prevExpanded.length, currExpanded.length);
        for (int i = 0; i < len; i++) {
            double p = i < prevExpanded.length ? prevExpanded[i] : 0;
            double c = i < currExpanded.length ? currExpanded[i] : 0;
            if (c < p) return true;
        }
        return false;
    }

    /**
     * Iterate over all populated positive buckets, calling the visitor for each.
     * The visitor receives (bucketIndex, bucketCount).
     */
    public void forEachPositiveBucket(BucketVisitor visitor) {
        iterateBuckets(positiveSpans, positiveBuckets, visitor);
    }

    /**
     * Iterate over all populated negative buckets, calling the visitor for each.
     * The visitor receives (bucketIndex, bucketCount).
     */
    public void forEachNegativeBucket(BucketVisitor visitor) {
        iterateBuckets(negativeSpans, negativeBuckets, visitor);
    }

    private void iterateBuckets(Span[] spans, double[] buckets, BucketVisitor visitor) {
        if (spans == null || buckets == null) return;
        int bucketIdx = 0;
        int currentIndex = 0;
        for (Span span : spans) {
            currentIndex += span.offset();
            for (int j = 0; j < span.length(); j++) {
                if (bucketIdx < buckets.length) {
                    visitor.visit(currentIndex, buckets[bucketIdx]);
                    bucketIdx++;
                }
                currentIndex++;
            }
        }
    }

    @FunctionalInterface
    public interface BucketVisitor {
        void visit(int index, double count);
    }

    /**
     * Add this histogram to another, producing a new merged histogram.
     * Both histograms must have compatible schemas (same schema or one must be higher resolution).
     */
    public HistogramSample add(HistogramSample other) {
        if (other == null) return this;

        // Use the lower resolution schema (smaller value = lower resolution)
        int targetSchema = Math.min(this.schema, other.schema);

        double newSum = this.sum + other.sum;
        double newCount = this.count + other.count;
        double newZeroCount = this.zeroCount + other.zeroCount;
        double newZeroThreshold = Math.max(this.zeroThreshold, other.zeroThreshold);

        // Merge positive buckets
        double[] mergedPos = mergeBucketArrays(
            expandBuckets(this.positiveSpans, this.positiveBuckets, this.schema, targetSchema),
            expandBuckets(other.positiveSpans, other.positiveBuckets, other.schema, targetSchema)
        );

        // Merge negative buckets
        double[] mergedNeg = mergeBucketArrays(
            expandBuckets(this.negativeSpans, this.negativeBuckets, this.schema, targetSchema),
            expandBuckets(other.negativeSpans, other.negativeBuckets, other.schema, targetSchema)
        );

        // Build spans from merged arrays
        Span[] posSpans = buildSpans(mergedPos);
        double[] posBuckets = compactBuckets(mergedPos);
        Span[] negSpans = buildSpans(mergedNeg);
        double[] negBuckets = compactBuckets(mergedNeg);

        return new HistogramSample(
            this.timestamp,
            targetSchema,
            newSum,
            newCount,
            newZeroCount,
            newZeroThreshold,
            posSpans,
            posBuckets,
            negSpans,
            negBuckets,
            this.customValues,
            CounterResetHint.UNKNOWN
        );
    }

    /**
     * Subtract another histogram from this one.
     */
    public HistogramSample subtract(HistogramSample other) {
        if (other == null) return this;

        int targetSchema = Math.min(this.schema, other.schema);

        double newSum = this.sum - other.sum;
        double newCount = this.count - other.count;
        double newZeroCount = this.zeroCount - other.zeroCount;
        double newZeroThreshold = Math.max(this.zeroThreshold, other.zeroThreshold);

        double[] thisPos = expandBuckets(this.positiveSpans, this.positiveBuckets, this.schema, targetSchema);
        double[] otherPos = expandBuckets(other.positiveSpans, other.positiveBuckets, other.schema, targetSchema);
        double[] mergedPos = subtractBucketArrays(thisPos, otherPos);

        double[] thisNeg = expandBuckets(this.negativeSpans, this.negativeBuckets, this.schema, targetSchema);
        double[] otherNeg = expandBuckets(other.negativeSpans, other.negativeBuckets, other.schema, targetSchema);
        double[] mergedNeg = subtractBucketArrays(thisNeg, otherNeg);

        Span[] posSpans = buildSpans(mergedPos);
        double[] posBuckets = compactBuckets(mergedPos);
        Span[] negSpans = buildSpans(mergedNeg);
        double[] negBuckets = compactBuckets(mergedNeg);

        return new HistogramSample(
            this.timestamp,
            targetSchema,
            newSum,
            newCount,
            newZeroCount,
            newZeroThreshold,
            posSpans,
            posBuckets,
            negSpans,
            negBuckets,
            this.customValues,
            CounterResetHint.UNKNOWN
        );
    }

    /**
     * Multiply all values in this histogram by a scalar.
     */
    public HistogramSample multiply(double scalar) {
        double newSum = this.sum * scalar;
        double newCount = this.count * scalar;
        double newZeroCount = this.zeroCount * scalar;

        double[] newPos = new double[positiveBuckets.length];
        for (int i = 0; i < positiveBuckets.length; i++)
            newPos[i] = positiveBuckets[i] * scalar;

        double[] newNeg = new double[negativeBuckets.length];
        for (int i = 0; i < negativeBuckets.length; i++)
            newNeg[i] = negativeBuckets[i] * scalar;

        return new HistogramSample(
            timestamp,
            schema,
            newSum,
            newCount,
            newZeroCount,
            zeroThreshold,
            positiveSpans,
            newPos,
            negativeSpans,
            newNeg,
            customValues,
            counterResetHint
        );
    }

    /**
     * Divide all values in this histogram by a scalar.
     */
    public HistogramSample divide(double scalar) {
        return multiply(1.0 / scalar);
    }

    // ==================== Bucket expansion/merge helpers ====================

    /**
     * Expand bucket spans into a dense array indexed by bucket index, adjusting for schema changes.
     * Returns an array where index i represents the count for bucket i at the target schema.
     */
    private static double[] expandBuckets(Span[] spans, double[] buckets, int sourceSchema, int targetSchema) {
        if (spans == null || spans.length == 0 || buckets == null || buckets.length == 0) {
            return new double[0];
        }

        // Find the range of bucket indices
        int minIdx = Integer.MAX_VALUE;
        int maxIdx = Integer.MIN_VALUE;
        int currentIndex = 0;
        int bucketIdx = 0;
        for (Span span : spans) {
            currentIndex += span.offset();
            for (int j = 0; j < span.length(); j++) {
                int mapped = mapBucketIndex(currentIndex, sourceSchema, targetSchema);
                minIdx = Math.min(minIdx, mapped);
                maxIdx = Math.max(maxIdx, mapped);
                currentIndex++;
                bucketIdx++;
            }
        }

        if (minIdx > maxIdx) return new double[0];

        double[] expanded = new double[maxIdx - minIdx + 1];
        currentIndex = 0;
        bucketIdx = 0;
        for (Span span : spans) {
            currentIndex += span.offset();
            for (int j = 0; j < span.length(); j++) {
                if (bucketIdx < buckets.length) {
                    int mapped = mapBucketIndex(currentIndex, sourceSchema, targetSchema) - minIdx;
                    expanded[mapped] += buckets[bucketIdx];
                }
                currentIndex++;
                bucketIdx++;
            }
        }

        return expanded;
    }

    /**
     * Map a bucket index from source schema to target schema.
     * When decreasing resolution, multiple source buckets map to one target bucket.
     */
    private static int mapBucketIndex(int index, int sourceSchema, int targetSchema) {
        if (sourceSchema == targetSchema) return index;
        // Each step down in schema halves the number of buckets (combines pairs)
        int shift = sourceSchema - targetSchema;
        if (shift <= 0) return index;
        // For positive indices: map index to index >> shift (rounding toward 0)
        // For index > 0: (index - 1) >> shift + 1
        // For index <= 0: index >> shift
        if (index > 0) {
            return ((index - 1) >> shift) + 1;
        }
        return index >> shift;
    }

    private static double[] mergeBucketArrays(double[] a, double[] b) {
        if (a.length == 0) return b.clone();
        if (b.length == 0) return a.clone();
        int len = Math.max(a.length, b.length);
        double[] result = new double[len];
        for (int i = 0; i < len; i++) {
            result[i] = (i < a.length ? a[i] : 0) + (i < b.length ? b[i] : 0);
        }
        return result;
    }

    private static double[] subtractBucketArrays(double[] a, double[] b) {
        if (b.length == 0) return a.clone();
        int len = Math.max(a.length, b.length);
        double[] result = new double[len];
        for (int i = 0; i < len; i++) {
            result[i] = (i < a.length ? a[i] : 0) - (i < b.length ? b[i] : 0);
        }
        return result;
    }

    /**
     * Build spans from a dense bucket array. Groups consecutive non-zero entries into spans.
     */
    private static Span[] buildSpans(double[] dense) {
        if (dense.length == 0) return new Span[0];
        java.util.List<Span> spans = new java.util.ArrayList<>();
        int i = 0;
        int lastEnd = 0;
        boolean first = true;
        while (i < dense.length) {
            if (dense[i] != 0) {
                int start = i;
                while (i < dense.length && dense[i] != 0)
                    i++;
                int offset = first ? start : (start - lastEnd);
                first = false;
                spans.add(new Span(offset, i - start));
                lastEnd = i;
            } else {
                i++;
            }
        }
        return spans.toArray(new Span[0]);
    }

    /**
     * Extract non-zero bucket values from a dense array.
     */
    private static double[] compactBuckets(double[] dense) {
        int count = 0;
        for (double v : dense)
            if (v != 0) count++;
        double[] result = new double[count];
        int idx = 0;
        for (double v : dense) {
            if (v != 0) result[idx++] = v;
        }
        return result;
    }

    // ==================== Serialization ====================

    @Override
    public Sample merge(Sample other) {
        if (other instanceof HistogramSample otherHist) {
            return this.add(otherHist);
        }
        throw new IllegalArgumentException("Cannot merge HistogramSample with " + other.getClass().getSimpleName());
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeLong(timestamp);
        getSampleType().writeTo(out);
        out.writeVInt(schema);
        out.writeDouble(sum);
        out.writeDouble(count);
        out.writeDouble(zeroCount);
        out.writeDouble(zeroThreshold);

        out.writeVInt(positiveSpans.length);
        for (Span s : positiveSpans)
            s.writeTo(out);
        out.writeVInt(positiveBuckets.length);
        for (double b : positiveBuckets)
            out.writeDouble(b);

        out.writeVInt(negativeSpans.length);
        for (Span s : negativeSpans)
            s.writeTo(out);
        out.writeVInt(negativeBuckets.length);
        for (double b : negativeBuckets)
            out.writeDouble(b);

        if (customValues != null) {
            out.writeBoolean(true);
            out.writeVInt(customValues.length);
            for (double v : customValues)
                out.writeDouble(v);
        } else {
            out.writeBoolean(false);
        }

        out.writeVInt(counterResetHint.ordinal());
    }

    @Override
    public Sample deepCopy() {
        return new HistogramSample(
            timestamp,
            schema,
            sum,
            count,
            zeroCount,
            zeroThreshold,
            positiveSpans != null ? Arrays.copyOf(positiveSpans, positiveSpans.length) : null,
            positiveBuckets != null ? Arrays.copyOf(positiveBuckets, positiveBuckets.length) : null,
            negativeSpans != null ? Arrays.copyOf(negativeSpans, negativeSpans.length) : null,
            negativeBuckets != null ? Arrays.copyOf(negativeBuckets, negativeBuckets.length) : null,
            customValues != null ? Arrays.copyOf(customValues, customValues.length) : null,
            counterResetHint
        );
    }

    public static HistogramSample readFrom(StreamInput in, long timestamp) throws IOException {
        int schema = in.readVInt();
        double sum = in.readDouble();
        double count = in.readDouble();
        double zeroCount = in.readDouble();
        double zeroThreshold = in.readDouble();

        int posSpanCount = in.readVInt();
        Span[] posSpans = new Span[posSpanCount];
        for (int i = 0; i < posSpanCount; i++)
            posSpans[i] = Span.readFrom(in);
        int posBucketCount = in.readVInt();
        double[] posBuckets = new double[posBucketCount];
        for (int i = 0; i < posBucketCount; i++)
            posBuckets[i] = in.readDouble();

        int negSpanCount = in.readVInt();
        Span[] negSpans = new Span[negSpanCount];
        for (int i = 0; i < negSpanCount; i++)
            negSpans[i] = Span.readFrom(in);
        int negBucketCount = in.readVInt();
        double[] negBuckets = new double[negBucketCount];
        for (int i = 0; i < negBucketCount; i++)
            negBuckets[i] = in.readDouble();

        double[] customValues = null;
        if (in.readBoolean()) {
            int cvCount = in.readVInt();
            customValues = new double[cvCount];
            for (int i = 0; i < cvCount; i++)
                customValues[i] = in.readDouble();
        }

        int hintOrd = in.readVInt();
        CounterResetHint hint = CounterResetHint.values()[hintOrd];

        return new HistogramSample(
            timestamp,
            schema,
            sum,
            count,
            zeroCount,
            zeroThreshold,
            posSpans,
            posBuckets,
            negSpans,
            negBuckets,
            customValues,
            hint
        );
    }

    /**
     * Format this histogram as a Prometheus-compatible string for test comparison.
     * e.g., {{schema:0 count:4 sum:5 buckets:[1 2 1]}}
     */
    public String toPromString() {
        StringBuilder sb = new StringBuilder("{{");
        if (schema != 0) sb.append("schema:").append(schema).append(' ');
        sb.append("count:").append(formatVal(count));
        sb.append(" sum:").append(formatVal(sum));
        if (zeroCount > 0) {
            sb.append(" z_bucket:").append(formatVal(zeroCount));
            sb.append(" z_bucket_w:").append(formatVal(zeroThreshold));
        }
        if (positiveBuckets.length > 0) {
            sb.append(" buckets:[");
            for (int i = 0; i < positiveBuckets.length; i++) {
                if (i > 0) sb.append(' ');
                sb.append(formatVal(positiveBuckets[i]));
            }
            sb.append(']');
        }
        if (negativeBuckets.length > 0) {
            sb.append(" n_buckets:[");
            for (int i = 0; i < negativeBuckets.length; i++) {
                if (i > 0) sb.append(' ');
                sb.append(formatVal(negativeBuckets[i]));
            }
            sb.append(']');
        }
        if (customValues != null && customValues.length > 0) {
            sb.append(" custom_values:[");
            for (int i = 0; i < customValues.length; i++) {
                if (i > 0) sb.append(' ');
                sb.append(formatVal(customValues[i]));
            }
            sb.append(']');
        }
        sb.append("}}");
        return sb.toString();
    }

    private String formatVal(double v) {
        if (Double.isNaN(v)) return "NaN";
        if (Double.isInfinite(v)) return v > 0 ? "+Inf" : "-Inf";
        if (v == Math.floor(v) && !Double.isInfinite(v)) return String.valueOf((long) v);
        return String.valueOf(v);
    }

    @Override
    public String toString() {
        return "HistogramSample{ts=" + timestamp + ", " + toPromString() + "}";
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof HistogramSample h)) return false;
        return timestamp == h.timestamp
            && schema == h.schema
            && Double.compare(sum, h.sum) == 0
            && Double.compare(count, h.count) == 0
            && Double.compare(zeroCount, h.zeroCount) == 0
            && Double.compare(zeroThreshold, h.zeroThreshold) == 0
            && Arrays.equals(positiveBuckets, h.positiveBuckets)
            && Arrays.equals(negativeBuckets, h.negativeBuckets);
    }

    /**
     * Compares histogram content (ignoring timestamp). Used by changes() and resets().
     */
    public boolean contentEquals(HistogramSample h) {
        if (h == null) return false;
        return schema == h.schema
            && Double.compare(sum, h.sum) == 0
            && Double.compare(count, h.count) == 0
            && Double.compare(zeroCount, h.zeroCount) == 0
            && Double.compare(zeroThreshold, h.zeroThreshold) == 0
            && Arrays.equals(positiveBuckets, h.positiveBuckets)
            && Arrays.equals(negativeBuckets, h.negativeBuckets);
    }

    @Override
    public int hashCode() {
        return java.util.Objects.hash(timestamp, schema, sum, count);
    }

    /**
     * Returns the Prometheus compact string representation of this histogram.
     * Format: {count:N, sum:N, [bucket_ranges]:N, ...}
     * Matches Prometheus FloatHistogram.String() output used in count_values.
     */
    public String toCompactString() {
        StringBuilder sb = new StringBuilder();
        sb.append("{count:").append(formatNumber(count));
        sb.append(", sum:").append(formatNumber(sum));

        // Collect all bucket entries: negative (most negative first), zero, positive
        java.util.List<String> bucketEntries = new java.util.ArrayList<>();

        // Negative buckets (most negative first = highest index first)
        java.util.List<int[]> negBucketIndices = new java.util.ArrayList<>();
        if (negativeSpans != null && negativeBuckets != null) {
            int bucketIdx = 0;
            int currentIndex = 0;
            for (Span span : negativeSpans) {
                currentIndex += span.offset();
                for (int j = 0; j < span.length(); j++) {
                    if (bucketIdx < negativeBuckets.length) {
                        negBucketIndices.add(new int[] { currentIndex, bucketIdx });
                    }
                    currentIndex++;
                    bucketIdx++;
                }
            }
        }
        // Sort negative by index descending (most negative boundary first)
        negBucketIndices.sort((a, b) -> Integer.compare(b[0], a[0]));
        for (int[] entry : negBucketIndices) {
            int idx = entry[0];
            double cnt = negativeBuckets[entry[1]];
            // Negative bucket at index i covers [-upper, -lower) where upper=boundary(i), lower=boundary(i-1)
            double upper = getBucketBoundary(idx);
            double lower = getBucketBoundary(idx - 1);
            bucketEntries.add("[" + formatNumber(-upper) + "," + formatNumber(-lower) + "):" + formatNumber(cnt));
        }

        // Zero bucket
        if (zeroCount > 0 || zeroThreshold > 0) {
            bucketEntries.add("[" + formatNumber(-zeroThreshold) + "," + formatNumber(zeroThreshold) + "]:" + formatNumber(zeroCount));
        }

        // Positive buckets (lowest index first)
        if (positiveSpans != null && positiveBuckets != null) {
            int bucketIdx = 0;
            int currentIndex = 0;
            for (Span span : positiveSpans) {
                currentIndex += span.offset();
                for (int j = 0; j < span.length(); j++) {
                    if (bucketIdx < positiveBuckets.length) {
                        double lower = getBucketBoundary(currentIndex - 1);
                        double upper = getBucketBoundary(currentIndex);
                        bucketEntries.add(
                            "(" + formatNumber(lower) + "," + formatNumber(upper) + "]:" + formatNumber(positiveBuckets[bucketIdx])
                        );
                    }
                    currentIndex++;
                    bucketIdx++;
                }
            }
        }

        for (String entry : bucketEntries) {
            sb.append(", ").append(entry);
        }
        sb.append("}");
        return sb.toString();
    }

    private static String formatNumber(double v) {
        if (v == (long) v && !Double.isInfinite(v)) {
            return String.valueOf((long) v);
        }
        // Use %g-style formatting to minimize trailing zeros
        String s = String.valueOf(v);
        // Remove trailing zeros after decimal point but keep at least one digit
        if (s.contains(".")) {
            s = s.replaceAll("0+$", "");
            if (s.endsWith(".")) s = s.substring(0, s.length() - 1);
        }
        return s;
    }

    // ==================== Builder for convenient construction ====================

    public static Builder builder(long timestamp) {
        return new Builder(timestamp);
    }

    public static class Builder {
        private final long timestamp;
        private int schema = 0;
        private double sum = 0;
        private double count = 0;
        private double zeroCount = 0;
        private double zeroThreshold = 0;
        private Span[] positiveSpans;
        private double[] positiveBuckets;
        private Span[] negativeSpans;
        private double[] negativeBuckets;
        private double[] customValues;
        private CounterResetHint counterResetHint = CounterResetHint.UNKNOWN;

        Builder(long timestamp) {
            this.timestamp = timestamp;
        }

        public Builder schema(int schema) {
            this.schema = schema;
            return this;
        }

        public Builder sum(double sum) {
            this.sum = sum;
            return this;
        }

        public Builder count(double count) {
            this.count = count;
            return this;
        }

        public Builder zeroCount(double zeroCount) {
            this.zeroCount = zeroCount;
            return this;
        }

        public Builder zeroThreshold(double zeroThreshold) {
            this.zeroThreshold = zeroThreshold;
            return this;
        }

        public Builder positiveSpans(Span[] spans) {
            this.positiveSpans = spans;
            return this;
        }

        public Builder positiveBuckets(double[] buckets) {
            this.positiveBuckets = buckets;
            return this;
        }

        public Builder negativeSpans(Span[] spans) {
            this.negativeSpans = spans;
            return this;
        }

        public Builder negativeBuckets(double[] buckets) {
            this.negativeBuckets = buckets;
            return this;
        }

        public Builder customValues(double[] values) {
            this.customValues = values;
            return this;
        }

        public Builder counterResetHint(CounterResetHint hint) {
            this.counterResetHint = hint;
            return this;
        }

        /**
         * Set positive buckets from a flat array with optional offset.
         * Creates a single span starting at the given offset.
         */
        public Builder positiveBucketsWithOffset(double[] buckets, int offset) {
            if (buckets != null && buckets.length > 0) {
                this.positiveSpans = new Span[] { new Span(offset, buckets.length) };
                this.positiveBuckets = buckets;
            }
            return this;
        }

        /**
         * Set negative buckets from a flat array with optional offset.
         */
        public Builder negativeBucketsWithOffset(double[] buckets, int offset) {
            if (buckets != null && buckets.length > 0) {
                this.negativeSpans = new Span[] { new Span(offset, buckets.length) };
                this.negativeBuckets = buckets;
            }
            return this;
        }

        public HistogramSample build() {
            return new HistogramSample(
                timestamp,
                schema,
                sum,
                count,
                zeroCount,
                zeroThreshold,
                positiveSpans,
                positiveBuckets,
                negativeSpans,
                negativeBuckets,
                customValues,
                counterResetHint
            );
        }
    }
}
