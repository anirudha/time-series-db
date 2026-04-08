/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.lang.prom.promql.plan.nodes;

import org.opensearch.tsdb.lang.prom.common.MatcherType;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Plan node representing a fetch operation (vector or matrix selector).
 */
public class FetchPlanNode extends PromPlanNode {
    private final String metricName;
    private final List<LabelMatcherInfo> labelMatcherList;
    private final Long rangeMs;  // null for instant vector, non-null for range vector
    private long offsetMs;       // offset in milliseconds (0 means no offset)
    private Double atTimestamp;   // @ timestamp in seconds (null means no @ modifier)

    public FetchPlanNode(int id, String metricName, Long rangeMs) {
        super(id);
        this.metricName = metricName;
        this.rangeMs = rangeMs;
        this.labelMatcherList = new ArrayList<>();
        this.offsetMs = 0;
        this.atTimestamp = null;
    }

    public String getMetricName() {
        return metricName;
    }

    public Long getRangeMs() {
        return rangeMs;
    }

    public boolean isRangeVector() {
        return rangeMs != null;
    }

    public void addLabelMatcher(String labelName, MatcherType matcherType, String value) {
        labelMatcherList.add(new LabelMatcherInfo(labelName, matcherType, value));
    }

    /**
     * Returns label matchers as a map (legacy, uses last matcher per label).
     */
    public Map<String, LabelMatcherInfo> getLabelMatchers() {
        Map<String, LabelMatcherInfo> map = new LinkedHashMap<>();
        for (LabelMatcherInfo m : labelMatcherList) {
            map.put(m.getLabelName(), m);
        }
        return map;
    }

    /**
     * Returns all label matchers as a list (supports multiple matchers per label).
     */
    public List<LabelMatcherInfo> getLabelMatcherList() {
        return labelMatcherList;
    }

    public long getOffsetMs() {
        return offsetMs;
    }

    public void setOffsetMs(long offsetMs) {
        this.offsetMs = offsetMs;
    }

    public Double getAtTimestamp() {
        return atTimestamp;
    }

    public void setAtTimestamp(Double atTimestamp) {
        this.atTimestamp = atTimestamp;
    }

    @Override
    public <T> T accept(PromPlanVisitor<T> visitor) {
        return visitor.visit(this);
    }

    @Override
    public String getExplainName() {
        return "Fetch";
    }

    /**
     * Information about a label matcher.
     */
    public static class LabelMatcherInfo {
        private final String labelName;
        private final MatcherType matcherType;
        private final String value;

        public LabelMatcherInfo(String labelName, MatcherType matcherType, String value) {
            this.labelName = labelName;
            this.matcherType = matcherType;
            this.value = value;
        }

        public String getLabelName() {
            return labelName;
        }

        public MatcherType getMatcherType() {
            return matcherType;
        }

        public String getValue() {
            return value;
        }
    }
}
