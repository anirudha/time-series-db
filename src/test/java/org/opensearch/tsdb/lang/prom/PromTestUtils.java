/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.lang.prom;

import org.opensearch.tsdb.lang.prom.promql.parser.nodes.AggregationNode;
import org.opensearch.tsdb.lang.prom.promql.parser.nodes.BinaryExprNode;
import org.opensearch.tsdb.lang.prom.promql.parser.nodes.NumberLiteralNode;
import org.opensearch.tsdb.lang.prom.promql.parser.nodes.PromASTNode;
import org.opensearch.tsdb.lang.prom.promql.parser.nodes.StringLiteralNode;
import org.opensearch.tsdb.lang.prom.promql.parser.nodes.SubqueryNode;
import org.opensearch.tsdb.lang.prom.promql.parser.nodes.UnaryExprNode;
import org.opensearch.tsdb.lang.prom.promql.parser.nodes.VectorSelectorNode;
import org.opensearch.tsdb.lang.prom.promql.plan.nodes.PromPlanNode;

import java.io.PrintStream;

/**
 * Utility functions for PromQL tests.
 */
public class PromTestUtils {

    /**
     * Prints the AST node and its children recursively.
     *
     * @param node  The AST node to print.
     * @param depth The current depth in the tree, used for indentation.
     * @param ps    The PrintStream to which the output will be written.
     */
    public static void printAST(PromASTNode node, int depth, PrintStream ps) {
        for (int i = 0; i < depth; i++) {
            ps.print("  ");
        }
        ps.println(formatNodeName(node));

        for (PromASTNode childNode : node.getChildren()) {
            printAST(childNode, depth + 1, ps);
        }
    }

    private static String formatNodeName(PromASTNode node) {
        if (node instanceof BinaryExprNode binNode) {
            StringBuilder sb = new StringBuilder("BinaryExprNode[");
            sb.append(binNode.getOperator().getSymbol());
            if (binNode.isBoolModifier()) {
                sb.append(" bool");
            }
            if (binNode.getVectorMatching() != null) {
                sb.append(" ").append(binNode.getVectorMatching().toString());
            }
            sb.append("]");
            return sb.toString();
        } else if (node instanceof UnaryExprNode unaryNode) {
            return "UnaryExprNode[" + unaryNode.getOperator().getSymbol() + "]";
        } else if (node instanceof NumberLiteralNode numNode) {
            return "NumberLiteralNode[" + numNode.getValue() + "]";
        } else if (node instanceof StringLiteralNode strNode) {
            return "StringLiteralNode[" + strNode.getValue() + "]";
        } else if (node instanceof AggregationNode aggNode && aggNode.getParameter() != null) {
            return "AggregationNode[param=" + formatNodeName(aggNode.getParameter()) + "]";
        } else if (node instanceof SubqueryNode sqNode) {
            StringBuilder sb = new StringBuilder("SubqueryNode[range=");
            sb.append(sqNode.getRangeMs()).append("ms");
            if (sqNode.getStepMs() > 0) {
                sb.append(",step=").append(sqNode.getStepMs()).append("ms");
            }
            if (sqNode.getOffsetMs() != 0) {
                sb.append(",offset=").append(sqNode.getOffsetMs()).append("ms");
            }
            if (sqNode.getAtTimestamp() != null) {
                sb.append(",@=").append(sqNode.getAtTimestamp());
            }
            sb.append("]");
            return sb.toString();
        } else if (node instanceof VectorSelectorNode vsNode) {
            StringBuilder sb = new StringBuilder(node.getClass().getSimpleName());
            boolean hasModifiers = vsNode.getOffsetMs() != 0 || vsNode.getAtTimestamp() != null;
            if (hasModifiers) {
                sb.append("[");
                boolean first = true;
                if (vsNode.getOffsetMs() != 0) {
                    sb.append("offset=").append(vsNode.getOffsetMs()).append("ms");
                    first = false;
                }
                if (vsNode.getAtTimestamp() != null) {
                    if (!first) sb.append(",");
                    sb.append("@=").append(vsNode.getAtTimestamp());
                }
                sb.append("]");
            }
            return sb.toString();
        }
        return node.getClass().getSimpleName();
    }

    /**
     * Prints the plan node and its children recursively.
     *
     * @param node  The plan node to print.
     * @param depth The current depth in the tree, used for indentation.
     * @param ps    The PrintStream to which the output will be written.
     */
    public static void printPlan(PromPlanNode node, int depth, PrintStream ps) {
        for (int i = 0; i < depth; i++) {
            ps.print("  ");
        }
        ps.println(node.getExplainName());

        for (PromPlanNode childNode : node.getChildren()) {
            printPlan(childNode, depth + 1, ps);
        }
    }
}
