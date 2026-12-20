package com.github.jsuereth.otlp.mmap.equivalence.scenarios;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Canonical registry of all 45 runnable equivalence scenario IDs (Suites A-H) plus short aliases.
 */
public final class ScenarioRegistry {

    static final String DEFAULT_SCHEMA_URL = "https://opentelemetry.io/schemas/1.28.0";

    private static final Map<String, ScenarioDescriptor> REGISTRY;
    private static final Map<String, String> ALIASES = Map.of(
            "A3", "A3_fill_missing",
            "B6", "B6_shared_sdk",
            "F1", "F1_trace_based",
            "H1", "H1_otap");

    static {
        Map<String, ScenarioDescriptor> map = new TreeMap<>();
        registerAll(map, SuiteA.descriptors());
        registerAll(map, SuiteB.descriptors());
        registerAll(map, SuiteC.descriptors());
        registerAll(map, SuiteD.descriptors());
        registerAll(map, SuiteE.descriptors());
        registerAll(map, SuiteF.descriptors());
        registerAll(map, SuiteG.descriptors());
        registerAll(map, SuiteH.descriptors());
        REGISTRY = Collections.unmodifiableMap(map);
    }

    private ScenarioRegistry() {}

    private static void registerAll(Map<String, ScenarioDescriptor> map, List<ScenarioDescriptor> list) {
        for (ScenarioDescriptor d : list) {
            if (map.put(d.id(), d) != null) {
                throw new IllegalStateException("Duplicate scenario ID: " + d.id());
            }
        }
    }

    public static ScenarioDescriptor resolve(String rawId) {
        if (rawId == null || rawId.isBlank()) {
            throw new IllegalArgumentException("Scenario ID must not be empty");
        }
        String key = rawId.trim();
        String aliased = ALIASES.get(key);
        if (aliased != null) {
            key = aliased;
        }
        ScenarioDescriptor direct = REGISTRY.get(key);
        if (direct != null) {
            return direct;
        }
        for (Map.Entry<String, ScenarioDescriptor> entry : REGISTRY.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(key)) {
                return entry.getValue();
            }
        }
        throw new IllegalArgumentException("Unknown scenario \"" + rawId + "\" (available: " + ids() + ")");
    }

    public static List<ScenarioDescriptor> all() {
        return List.copyOf(REGISTRY.values());
    }

    public static List<String> ids() {
        return new ArrayList<>(REGISTRY.keySet());
    }
}
