/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.lang.prom.common;

import java.util.ArrayList;
import java.util.List;

/**
 * Represents vector matching modifiers in PromQL binary expressions.
 * Supports on/ignoring for label matching and group_left/group_right for many-to-one/one-to-many.
 */
public class VectorMatchingModifier {

    /**
     * The type of label matching.
     */
    public enum MatchType {
        /** Match on specified labels only. */
        ON,
        /** Match ignoring specified labels. */
        IGNORING
    }

    /**
     * The type of group modifier for many-to-one or one-to-many matching.
     */
    public enum GroupType {
        /** Many-to-one: group on left side. */
        GROUP_LEFT,
        /** One-to-many: group on right side. */
        GROUP_RIGHT
    }

    private final MatchType matchType;
    private final List<String> matchLabels;
    private final GroupType groupType;       // null if no group modifier
    private final List<String> groupLabels;  // labels for group_left/group_right (can be empty)

    /**
     * Constructor for VectorMatchingModifier.
     * @param matchType the label matching type (ON or IGNORING)
     * @param matchLabels the labels for on/ignoring
     * @param groupType the group modifier type, or null
     * @param groupLabels the labels for group_left/group_right
     */
    public VectorMatchingModifier(MatchType matchType, List<String> matchLabels, GroupType groupType, List<String> groupLabels) {
        this.matchType = matchType;
        this.matchLabels = matchLabels != null ? matchLabels : new ArrayList<>();
        this.groupType = groupType;
        this.groupLabels = groupLabels != null ? groupLabels : new ArrayList<>();
    }

    /**
     * Gets the match type.
     * @return ON or IGNORING
     */
    public MatchType getMatchType() {
        return matchType;
    }

    /**
     * Gets the labels used for matching.
     * @return the list of match labels
     */
    public List<String> getMatchLabels() {
        return matchLabels;
    }

    /**
     * Gets the group type, if any.
     * @return GROUP_LEFT, GROUP_RIGHT, or null
     */
    public GroupType getGroupType() {
        return groupType;
    }

    /**
     * Gets the labels for group_left/group_right.
     * @return the list of group labels (may be empty)
     */
    public List<String> getGroupLabels() {
        return groupLabels;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(matchType == MatchType.ON ? "on" : "ignoring");
        sb.append("(");
        sb.append(String.join(", ", matchLabels));
        sb.append(")");
        if (groupType != null) {
            sb.append(" ");
            sb.append(groupType == GroupType.GROUP_LEFT ? "group_left" : "group_right");
            if (!groupLabels.isEmpty()) {
                sb.append("(");
                sb.append(String.join(", ", groupLabels));
                sb.append(")");
            }
        }
        return sb.toString();
    }
}
