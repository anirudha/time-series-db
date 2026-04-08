/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.lang.prom.promql.plan;

import org.opensearch.tsdb.lang.prom.common.AggregationType;
import org.opensearch.tsdb.lang.prom.common.BinaryOp;
import org.opensearch.tsdb.lang.prom.common.FunctionType;
import org.opensearch.tsdb.lang.prom.common.UnaryOp;
import org.opensearch.tsdb.lang.prom.promql.parser.nodes.AggregationNode;
import org.opensearch.tsdb.lang.prom.promql.parser.nodes.BinaryExprNode;
import org.opensearch.tsdb.lang.prom.promql.parser.nodes.FunctionCallNode;
import org.opensearch.tsdb.lang.prom.promql.parser.nodes.InstantVectorSelectorNode;
import org.opensearch.tsdb.lang.prom.promql.parser.nodes.LabelMatcherNode;
import org.opensearch.tsdb.lang.prom.promql.parser.nodes.NumberLiteralNode;
import org.opensearch.tsdb.lang.prom.promql.parser.nodes.PromASTNode;
import org.opensearch.tsdb.lang.prom.promql.parser.nodes.RangeVectorSelectorNode;
import org.opensearch.tsdb.lang.prom.promql.parser.nodes.RootNode;
import org.opensearch.tsdb.lang.prom.promql.parser.nodes.StringLiteralNode;
import org.opensearch.tsdb.lang.prom.promql.parser.nodes.SubqueryNode;
import org.opensearch.tsdb.lang.prom.promql.parser.nodes.UnaryExprNode;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.AggregationPlanNode;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.BinaryExprPlanNode;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.FetchPlanNode;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.FuncPlanNode;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.PromPlanNode;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.ScalarPlanNode;

import java.util.Locale;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Converts PromQL AST to a logical plan.
 */
public class PromASTConverter {
    private static final AtomicInteger ID_GENERATOR = new AtomicInteger(0);

    /**
     * Build a plan from the AST root.
     * @param astRoot the root AST node
     * @return the root plan node
     */
    public PromPlanNode buildPlan(RootNode astRoot) {
        if (astRoot == null || astRoot.getChildren().isEmpty()) {
            throw new IllegalStateException("AST root cannot be null or empty");
        }

        PromASTNode expression = astRoot.getChildren().getFirst();
        return convertNode(expression);
    }

    private PromPlanNode convertNode(PromASTNode node) {
        return switch (node) {
            case BinaryExprNode binaryExprNode -> convertBinaryExpr(binaryExprNode);
            case UnaryExprNode unaryExprNode -> convertUnaryExpr(unaryExprNode);
            case NumberLiteralNode numberLiteralNode -> convertNumberLiteral(numberLiteralNode);
            case StringLiteralNode stringLiteralNode -> convertStringLiteral(stringLiteralNode);
            case AggregationNode aggregationNode -> convertAggregation(aggregationNode);
            case FunctionCallNode functionCallNode -> convertFunctionCall(functionCallNode);
            case RangeVectorSelectorNode rangeVectorSelectorNode -> convertRangeVectorSelector(rangeVectorSelectorNode);
            case InstantVectorSelectorNode instantVectorSelectorNode -> convertInstantVectorSelector(instantVectorSelectorNode);
            case SubqueryNode subqueryNode -> convertSubquery(subqueryNode);
            default -> throw new IllegalArgumentException("Unsupported AST node type: " + node.getClass().getSimpleName());
        };
    }

    private PromPlanNode convertBinaryExpr(BinaryExprNode binaryNode) {
        PromPlanNode leftPlan = convertNode(binaryNode.getLeft());
        PromPlanNode rightPlan = convertNode(binaryNode.getRight());

        BinaryExprPlanNode planNode = new BinaryExprPlanNode(
            generateId(),
            binaryNode.getOperator(),
            binaryNode.isBoolModifier(),
            binaryNode.getVectorMatching()
        );
        planNode.addChild(leftPlan);
        planNode.addChild(rightPlan);
        return planNode;
    }

    private PromPlanNode convertUnaryExpr(UnaryExprNode unaryNode) {
        PromPlanNode innerPlan = convertNode(unaryNode.getExpression());

        if (unaryNode.getOperator() == UnaryOp.POS) {
            // Unary + is a no-op
            return innerPlan;
        }

        // Unary negation: convert to (-1) * inner
        ScalarPlanNode negOne = new ScalarPlanNode(generateId(), -1.0);
        BinaryExprPlanNode mulNode = new BinaryExprPlanNode(generateId(), BinaryOp.MUL, false);
        mulNode.addChild(negOne);
        mulNode.addChild(innerPlan);
        return mulNode;
    }

    private PromPlanNode convertNumberLiteral(NumberLiteralNode numNode) {
        return new ScalarPlanNode(generateId(), numNode.getValue());
    }

    private PromPlanNode convertStringLiteral(StringLiteralNode strNode) {
        // String literals are only valid as function arguments; they are passed through
        // as scalar plan nodes. The function plan node handles string arguments via its
        // arguments list. For now, represent as a scalar with NaN to indicate non-numeric.
        throw new UnsupportedOperationException("String literals are not yet supported as standalone expressions");
    }

    private PromPlanNode convertAggregation(AggregationNode aggNode) {
        // Convert the expression first
        PromPlanNode childPlan = convertNode(aggNode.getExpression());

        // Parse aggregation type
        AggregationType aggType = AggregationType.fromString(aggNode.getAggregationType());

        // Create aggregation plan node
        AggregationPlanNode aggPlanNode = new AggregationPlanNode(
            generateId(),
            aggType,
            aggNode.getGroupingModifier(),
            aggNode.getGroupingLabels()
        );

        // Handle parameterized aggregations
        if (aggNode.getParameter() != null) {
            if (aggNode.getParameter() instanceof NumberLiteralNode numParam) {
                aggPlanNode.setNumericParameter(numParam.getValue());
            } else if (aggNode.getParameter() instanceof StringLiteralNode strParam) {
                aggPlanNode.setStringParameter(strParam.getValue());
            }
        }

        aggPlanNode.addChild(childPlan);
        return aggPlanNode;
    }

    private PromPlanNode convertFunctionCall(FunctionCallNode funcNode) {
        String funcName = funcNode.getFunctionName().toLowerCase(Locale.ROOT);

        // Parse function type
        FunctionType funcType;
        try {
            funcType = FunctionType.fromString(funcName);
        } catch (IllegalArgumentException e) {
            throw new UnsupportedOperationException("Function " + funcName + "() is not yet supported");
        }

        // Create function plan node
        FuncPlanNode funcPlanNode = new FuncPlanNode(generateId(), funcType);

        // Convert all arguments as children of the function plan node.
        // Scalar arguments (NumberLiteralNode) become ScalarPlanNode children,
        // vector arguments become FetchPlanNode/FuncPlanNode/etc. children.
        for (PromASTNode arg : funcNode.getArguments()) {
            PromPlanNode childPlan = convertNode(arg);
            funcPlanNode.addChild(childPlan);
        }

        return funcPlanNode;
    }

    private PromPlanNode convertRangeVectorSelector(RangeVectorSelectorNode rangeNode) {
        FetchPlanNode fetchNode = new FetchPlanNode(generateId(), rangeNode.getMetricName(), rangeNode.getRangeMs());

        // Add label matchers
        for (LabelMatcherNode matcher : rangeNode.getMatchers()) {
            fetchNode.addLabelMatcher(matcher.getLabelName(), matcher.getMatcherType(), matcher.getValue());
        }

        // Handle offset and @ modifier
        if (rangeNode.getOffsetMs() != 0) {
            fetchNode.setOffsetMs(rangeNode.getOffsetMs());
        }
        if (rangeNode.getAtTimestamp() != null) {
            fetchNode.setAtTimestamp(rangeNode.getAtTimestamp());
        }

        return fetchNode;
    }

    private PromPlanNode convertInstantVectorSelector(InstantVectorSelectorNode vectorNode) {
        FetchPlanNode fetchNode = new FetchPlanNode(
            generateId(),
            vectorNode.getMetricName(),
            null  // No range for instant vector
        );

        // Add label matchers
        for (LabelMatcherNode matcher : vectorNode.getMatchers()) {
            fetchNode.addLabelMatcher(matcher.getLabelName(), matcher.getMatcherType(), matcher.getValue());
        }

        // Handle offset and @ modifier
        if (vectorNode.getOffsetMs() != 0) {
            fetchNode.setOffsetMs(vectorNode.getOffsetMs());
        }
        if (vectorNode.getAtTimestamp() != null) {
            fetchNode.setAtTimestamp(vectorNode.getAtTimestamp());
        }

        return fetchNode;
    }

    private PromPlanNode convertSubquery(SubqueryNode subqueryNode) {
        PromPlanNode innerPlan = convertNode(subqueryNode.getInnerExpr());
        return new org.opensearch.tsdb.lang.prom.promql.plan.nodes.SubqueryPlanNode(
            generateId(),
            innerPlan,
            subqueryNode.getRangeMs(),
            subqueryNode.getStepMs(),
            subqueryNode.getOffsetMs(),
            subqueryNode.getAtTimestamp()
        );
    }

    private static int generateId() {
        return ID_GENERATOR.getAndIncrement();
    }

    /**
     * Reset ID generator (useful for testing).
     */
    public static void resetIdGenerator() {
        ID_GENERATOR.set(0);
    }
}
