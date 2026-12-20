package com.github.jsuereth.otlp.mmap.equivalence.scenarios;

import java.util.Objects;

/**
 * Metadata and workload entrypoint for a registered equivalence scenario.
 */
public record ScenarioDescriptor(
        String id,
        String suite,
        String title,
        boolean multiCycle,
        String pendingReason,
        ScenarioFunc run) {

    public ScenarioDescriptor {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(suite, "suite");
        Objects.requireNonNull(title, "title");
        Objects.requireNonNull(run, "run");
    }

    public static ScenarioDescriptor of(String id, String suite, String title, ScenarioFunc run) {
        return new ScenarioDescriptor(id, suite, title, false, null, run);
    }

    public static ScenarioDescriptor multiCycle(String id, String suite, String title, ScenarioFunc run) {
        return new ScenarioDescriptor(id, suite, title, true, null, run);
    }

    public static ScenarioDescriptor pending(
            String id, String suite, String title, boolean multiCycle, String pendingReason, ScenarioFunc run) {
        return new ScenarioDescriptor(id, suite, title, multiCycle, pendingReason, run);
    }
}
