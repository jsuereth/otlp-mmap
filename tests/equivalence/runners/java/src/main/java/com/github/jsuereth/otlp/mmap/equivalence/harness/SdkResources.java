package com.github.jsuereth.otlp.mmap.equivalence.harness;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;

import java.util.List;

/**
 * Shared SDK resource definitions (schema URL + attributes) used identically by both
 * Reference Java SDK and OTLP-MMAP Java SDK modes.
 */
public final class SdkResources {

    public static final String DEFAULT_SERVICE_NAME = "conformance-svc";
    public static final String DEFAULT_SCHEMA_URL = "https://opentelemetry.io/schemas/1.28.0";

    private SdkResources() {}

    public record ResourceSpec(String schemaUrl, Attributes attributes) {}

    public static ResourceSpec forScenario(String scenarioId) {
        return switch (scenarioId) {
            case "A1" -> new ResourceSpec(
                    "",
                    Attributes.builder()
                            .put("service.name", DEFAULT_SERVICE_NAME)
                            .put("res.str", "hello-resource")
                            .put("res.bool", true)
                            .put("res.int64", 42L)
                            .put("res.float64", 3.14159d)
                            .put(AttributeKey.stringArrayKey("res.str_arr"), List.of("alpha", "beta", ""))
                            .put(AttributeKey.booleanArrayKey("res.bool_arr"), List.of(true, false, true))
                            .put(AttributeKey.longArrayKey("res.int64_arr"), List.of(-1L, 0L, 9007199254740991L))
                            .put(AttributeKey.doubleArrayKey("res.float64_arr"), List.of(-0.5d, 0.0d, 2.5d))
                            .put("res.empty_str", "")
                            .put("res.utf8", "\u65E5\u672C\u8A9E\uD83D\uDE80")
                            .build());
            case "A3_fill_missing", "A3_override", "A3_sdk_only" -> new ResourceSpec(
                    DEFAULT_SCHEMA_URL,
                    Attributes.builder()
                            .put("service.name", DEFAULT_SERVICE_NAME)
                            .put("sdk.only.attr", "from-sdk")
                            .build());
            case "A4" -> new ResourceSpec(
                    DEFAULT_SCHEMA_URL,
                    Attributes.builder()
                            .put("service.name", DEFAULT_SERVICE_NAME)
                            .put("service.version", "1.0.0")
                            .build());
            default -> new ResourceSpec(
                    "",
                    Attributes.of(AttributeKey.stringKey("service.name"), DEFAULT_SERVICE_NAME));
        };
    }
}
