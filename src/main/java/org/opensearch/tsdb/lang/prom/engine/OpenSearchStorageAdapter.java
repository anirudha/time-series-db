/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.lang.prom.engine;

import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.transport.client.Client;
import org.opensearch.tsdb.core.mapping.Constants;
import org.opensearch.tsdb.core.model.LabelConstants;
import org.opensearch.tsdb.lang.prom.common.MatcherType;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.FetchPlanNode;
import org.opensearch.tsdb.query.aggregator.InternalTimeSeries;
import org.opensearch.tsdb.query.aggregator.TimeSeries;
import org.opensearch.tsdb.query.aggregator.TimeSeriesUnfoldAggregationBuilder;
import org.opensearch.tsdb.query.search.CachedWildcardQueryBuilder;
import org.opensearch.tsdb.query.search.TimeRangePruningQueryBuilder;

import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * StorageAdapter implementation that fetches raw time series samples from OpenSearch.
 * Uses TimeSeriesUnfoldAggregationBuilder with no pipeline stages to extract raw samples.
 */
public class OpenSearchStorageAdapter implements StorageAdapter {
    private static final String NAME = "__name__";
    private static final String UNFOLD_AGG_NAME = "engine_unfold";

    private final Client client;
    private final String[] indices;
    private final long stepMs;

    public OpenSearchStorageAdapter(Client client, String[] indices, long stepMs) {
        this.client = client;
        this.indices = indices;
        this.stepMs = stepMs;
    }

    @Override
    public List<TimeSeries> fetchSamples(
        String metricName,
        Map<String, FetchPlanNode.LabelMatcherInfo> labelMatchers,
        long startMs,
        long endMs
    ) {
        QueryBuilder query = buildQuery(metricName, labelMatchers, startMs, endMs);

        // Raw sample extraction: no pipeline stages
        TimeSeriesUnfoldAggregationBuilder unfoldBuilder = new TimeSeriesUnfoldAggregationBuilder(
            UNFOLD_AGG_NAME,
            Collections.emptyList(),
            startMs,
            endMs,
            stepMs
        );

        SearchSourceBuilder searchSource = new SearchSourceBuilder().size(0).query(query).aggregation(unfoldBuilder).trackTotalHits(false);

        SearchRequest searchRequest = new SearchRequest();
        searchRequest.source(searchSource);
        searchRequest.requestCache(false);
        if (indices != null && indices.length > 0) {
            searchRequest.indices(indices);
        }

        // Execute synchronously
        PlainActionFuture<SearchResponse> future = new PlainActionFuture<>();
        client.search(searchRequest, future);
        SearchResponse response = future.actionGet();

        return extractTimeSeries(response);
    }

    private QueryBuilder buildQuery(
        String metricName,
        Map<String, FetchPlanNode.LabelMatcherInfo> labelMatchers,
        long startMs,
        long endMs
    ) {
        BoolQueryBuilder boolQuery = QueryBuilders.boolQuery();

        // Time range filter
        boolQuery.filter(QueryBuilders.rangeQuery(Constants.IndexSchema.TIMESTAMP_RANGE).gte(startMs).lt(endMs));

        // Metric name filter
        if (metricName != null) {
            boolQuery.filter(QueryBuilders.termsQuery(Constants.IndexSchema.LABELS, NAME + LabelConstants.LABEL_DELIMITER + metricName));
        }

        // Label matchers
        if (labelMatchers != null) {
            for (FetchPlanNode.LabelMatcherInfo matcher : labelMatchers.values()) {
                QueryBuilder matcherQuery = buildLabelMatcherQuery(matcher);
                if (matcher.getMatcherType() == MatcherType.NOT_EQUAL || matcher.getMatcherType() == MatcherType.REGEX_NOT_MATCH) {
                    boolQuery.mustNot(matcherQuery);
                } else {
                    boolQuery.filter(matcherQuery);
                }
            }
        }

        return new TimeRangePruningQueryBuilder(boolQuery, startMs, endMs);
    }

    private QueryBuilder buildLabelMatcherQuery(FetchPlanNode.LabelMatcherInfo matcher) {
        String labelFilter = matcher.getLabelName() + LabelConstants.LABEL_DELIMITER + matcher.getValue();

        return switch (matcher.getMatcherType()) {
            case EQUAL, NOT_EQUAL -> QueryBuilders.termsQuery(Constants.IndexSchema.LABELS, labelFilter);
            case REGEX_MATCH, REGEX_NOT_MATCH -> new CachedWildcardQueryBuilder(
                Constants.IndexSchema.LABELS,
                labelFilter.replace(".*", "*")
            );
        };
    }

    private List<TimeSeries> extractTimeSeries(SearchResponse response) {
        if (response.getAggregations() == null) {
            return Collections.emptyList();
        }

        for (var agg : response.getAggregations()) {
            if (agg instanceof InternalTimeSeries its) {
                if (UNFOLD_AGG_NAME.equals(its.getName())) {
                    return its.getTimeSeries();
                }
            }
        }

        return Collections.emptyList();
    }
}
