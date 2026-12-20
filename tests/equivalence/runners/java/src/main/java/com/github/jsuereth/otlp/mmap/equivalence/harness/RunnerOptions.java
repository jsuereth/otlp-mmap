package com.github.jsuereth.otlp.mmap.equivalence.harness;

import java.nio.file.Path;

/**
 * Runtime execution options for both {@code reference} and {@code mmap} modes.
 */
public record RunnerOptions(
        String mode,
        String scenarioId,
        String endpoint,
        Path mmapFile,
        Path mmapDir,
        Path configPath,
        long flushSleepMs) {

    public RunnerOptions(
            String mode,
            String scenarioId,
            String endpoint,
            Path mmapFile,
            Path mmapDir,
            Path configPath) {
        this(mode, scenarioId, endpoint, mmapFile, mmapDir, configPath, -1L);
    }
}
