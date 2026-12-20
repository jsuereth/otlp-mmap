package com.github.jsuereth.otlp.mmap.equivalence;

import com.github.jsuereth.otlp.mmap.equivalence.harness.MmapHarness;
import com.github.jsuereth.otlp.mmap.equivalence.harness.ReferenceHarness;
import com.github.jsuereth.otlp.mmap.equivalence.harness.RunnerOptions;
import com.github.jsuereth.otlp.mmap.equivalence.scenarios.ScenarioDescriptor;
import com.github.jsuereth.otlp.mmap.equivalence.scenarios.ScenarioRegistry;

import java.nio.file.Path;
import java.util.Locale;

/**
 * CLI entrypoint for the Java Reference + OTLP-MMAP Differential Equivalence Runner.
 *
 * <p>Contract:
 * <pre>
 *   --mode reference|mmap
 *   --scenario &lt;ID&gt;
 *   --endpoint &lt;OTLP_GRPC_URL&gt;
 *   --mmap-file &lt;PATH&gt;
 *   --mmap-dir &lt;DIR&gt;
 *   --config &lt;YAML_PATH&gt;
 *   --list
 * </pre>
 */
public final class RunnerMain {

    private RunnerMain() {}

    public static void main(String[] args) {
        String mode = "";
        String scenarioId = "";
        String endpoint = "";
        String mmapFile = "";
        String mmapDir = "";
        String configPath = "";
        boolean listOnly = false;

        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            if ("--list".equals(arg) || "-list".equals(arg)) {
                listOnly = true;
                continue;
            }
            String flag;
            String value;
            int eq = arg.indexOf('=');
            if (eq > 0) {
                flag = arg.substring(0, eq);
                value = arg.substring(eq + 1);
            } else {
                flag = arg;
                if (i + 1 >= args.length) {
                    System.err.println("error: missing value for flag " + flag);
                    System.exit(2);
                    return;
                }
                value = args[++i];
            }

            switch (flag) {
                case "--mode", "-mode" -> mode = value;
                case "--scenario", "-scenario" -> scenarioId = value;
                case "--endpoint", "-endpoint" -> endpoint = value;
                case "--mmap-file", "-mmap-file" -> mmapFile = value;
                case "--mmap-dir", "-mmap-dir" -> mmapDir = value;
                case "--config", "-config" -> configPath = value;
                default -> {
                    System.err.println("error: unknown flag " + flag);
                    System.exit(2);
                    return;
                }
            }
        }

        if (listOnly) {
            for (ScenarioDescriptor d : ScenarioRegistry.all()) {
                System.out.printf("%s\t[%s]\t%s%n", d.id(), d.suite(), d.title());
            }
            return;
        }

        if (scenarioId.isBlank()) {
            System.err.println("error: --scenario is required (use --list to inspect available scenarios)");
            System.exit(2);
            return;
        }

        ScenarioDescriptor desc;
        try {
            desc = ScenarioRegistry.resolve(scenarioId);
        } catch (IllegalArgumentException e) {
            System.err.println("error: " + e.getMessage());
            System.exit(2);
            return;
        }

        String normalizedMode = mode.trim().toLowerCase(Locale.ROOT);
        RunnerOptions opts = new RunnerOptions(
                normalizedMode,
                desc.id(),
                endpoint,
                mmapFile.isBlank() ? null : Path.of(mmapFile),
                mmapDir.isBlank() ? null : Path.of(mmapDir),
                configPath.isBlank() ? null : Path.of(configPath));

        try {
            switch (normalizedMode) {
                case "reference" -> ReferenceHarness.run(desc, opts);
                case "mmap" -> MmapHarness.run(desc, opts);
                default -> {
                    System.err.println("error: invalid --mode \"" + mode + "\" (expected 'reference' or 'mmap')");
                    System.exit(2);
                }
            }
        } catch (Throwable t) {
            System.err.println("scenario " + desc.id() + " (" + normalizedMode + ") failed: " + t.getMessage());
            t.printStackTrace(System.err);
            System.exit(1);
        }
    }
}
