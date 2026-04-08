/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.lang.prom.engine.functions;

import org.opensearch.tsdb.lang.prom.common.FunctionType;

import java.util.EnumMap;
import java.util.Map;

/**
 * Registry that maps FunctionType to PromQLFunction implementations.
 */
public class FunctionRegistry {
    private final Map<FunctionType, PromQLFunction> functions = new EnumMap<>(FunctionType.class);

    /**
     * Creates a registry with all default implementations registered.
     */
    public static FunctionRegistry defaultRegistry() {
        FunctionRegistry registry = new FunctionRegistry();
        RateFunctions.register(registry);
        MathFunctions.register(registry);
        AggOverTimeFunctions.register(registry);
        MiscFunctions.register(registry);
        SortFunctions.register(registry);
        TypeConversionFunctions.register(registry);
        HistogramFunctions.register(registry);
        return registry;
    }

    /**
     * Registers an implementation for a function type.
     */
    public void register(FunctionType type, PromQLFunction func) {
        functions.put(type, func);
    }

    /**
     * Gets the implementation for the given type.
     * @return the implementation, or null if not registered
     */
    public PromQLFunction get(FunctionType type) {
        return functions.get(type);
    }
}
