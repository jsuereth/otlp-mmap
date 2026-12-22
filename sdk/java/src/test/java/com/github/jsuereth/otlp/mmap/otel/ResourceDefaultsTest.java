package com.github.jsuereth.otlp.mmap.otel;

import com.github.jsuereth.otlp.mmap.transport.DictionaryStore;
import com.github.jsuereth.otlp.mmap.transport.MmapConfig;
import com.github.jsuereth.otlp.mmap.wire.AnyValue;
import com.github.jsuereth.otlp.mmap.wire.DictionaryCodec;
import com.github.jsuereth.otlp.mmap.wire.WireBuffer;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.foreign.MemorySegment;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.*;

class ResourceDefaultsTest {

    @Test
    void sdkVersionDerivedFromMavenResourceFiltering() {
        String ver = ResourceDefaults.sdkVersion();
        assertNotNull(ver);
        assertFalse(ver.isBlank());
        assertNotEquals("unknown", ver);
        assertFalse(ver.contains("${"), "version.properties must be Maven-filtered, got " + ver);
        assertTrue(ver.matches("\\d+\\.\\d+\\.\\d+.*"), "expected semver, got " + ver);
    }

    @Test
    void defaultServiceNameFromCommand() {
        assertEquals(
                "unknown_service:java",
                ResourceDefaults.defaultServiceNameFromCommand("/usr/lib/jvm/bin/java"));
        assertEquals(
                "unknown_service",
                ResourceDefaults.defaultServiceNameFromCommand(null));
        assertEquals(
                "unknown_service",
                ResourceDefaults.defaultServiceNameFromCommand("   "));
    }

    @Test
    void parseOtelResourceAttributesPercentDecodingAndMalformedPairs() {
        String raw =
                " cloud.region = us%20east%2C1 , eq.val = a%3Db , "
                        + "utf8.val = %E6%97%A5%E6%9C%AC%E8%AA%9E%F0%9F%9A%80 , "
                        + "plus.val = a+b , padded = %20hi%20 , empty.val = , "
                        + "no_equals , =empty_key , bad.hex = %ZZ , bad.trunc = %2 , "
                        + "bad.utf8 = %FF%FE , , dup = first , dup = second ";

        Map<String, String> parsed = ResourceDefaults.parseOtelResourceAttributes(raw);
        assertEquals(7, parsed.size(), "parsed=" + parsed);
        assertEquals("us east,1", parsed.get("cloud.region"));
        assertEquals("a=b", parsed.get("eq.val"));
        assertEquals("\u65E5\u672C\u8A9E\uD83D\uDE80", parsed.get("utf8.val"));
        assertEquals("a+b", parsed.get("plus.val"));
        assertEquals(" hi ", parsed.get("padded"));
        assertEquals("", parsed.get("empty.val"));
        assertEquals("second", parsed.get("dup"));
        assertFalse(parsed.containsKey("no_equals"));
        assertFalse(parsed.containsKey("bad.hex"));
        assertFalse(parsed.containsKey("bad.trunc"));
        assertFalse(parsed.containsKey("bad.utf8"));
    }

    @Test
    void resolveResourceAttributesPrecedence() {
        Function<String, String> emptyEnv = k -> null;

        // 1. Defaults only
        Attributes defaults = ResourceDefaults.resolveResourceAttributes(
                Attributes.empty(), emptyEnv, "unknown_service:java");
        assertEquals(4, defaults.size());
        assertEquals("unknown_service:java", defaults.get(AttributeKey.stringKey("service.name")));
        assertEquals("otlp-mmap", defaults.get(AttributeKey.stringKey("telemetry.sdk.name")));
        assertEquals("java", defaults.get(AttributeKey.stringKey("telemetry.sdk.language")));
        assertEquals(
                ResourceDefaults.sdkVersion(),
                defaults.get(AttributeKey.stringKey("telemetry.sdk.version")));

        // 2. OTEL_RESOURCE_ATTRIBUTES overrides defaults
        Map<String, String> env1 = Map.of(
                "OTEL_RESOURCE_ATTRIBUTES", "service.name=attr-svc,cloud.region=us%20west%2C2");
        Attributes r1 = ResourceDefaults.resolveResourceAttributes(
                Attributes.empty(), env1::get, "unknown_service:java");
        assertEquals("attr-svc", r1.get(AttributeKey.stringKey("service.name")));
        assertEquals("us west,2", r1.get(AttributeKey.stringKey("cloud.region")));

        // 3. OTEL_SERVICE_NAME overrides OTEL_RESOURCE_ATTRIBUTES service.name
        Map<String, String> env2 = Map.of(
                "OTEL_RESOURCE_ATTRIBUTES", "service.name=attr-svc,env=prod",
                "OTEL_SERVICE_NAME", "env-svc");
        Attributes r2 = ResourceDefaults.resolveResourceAttributes(
                Attributes.empty(), env2::get, "unknown_service:java");
        assertEquals("env-svc", r2.get(AttributeKey.stringKey("service.name")));
        assertEquals("prod", r2.get(AttributeKey.stringKey("env")));

        // 4. Blank OTEL_SERVICE_NAME treated as unset
        Map<String, String> envBlank = Map.of(
                "OTEL_RESOURCE_ATTRIBUTES", "service.name=attr-svc",
                "OTEL_SERVICE_NAME", "   ");
        Attributes rBlank = ResourceDefaults.resolveResourceAttributes(
                Attributes.empty(), envBlank::get, "unknown_service:java");
        assertEquals("attr-svc", rBlank.get(AttributeKey.stringKey("service.name")));

        // 5. Explicit programmatic attributes win over env vars (including cross-type override)
        Map<String, String> env3 = Map.of(
                "OTEL_RESOURCE_ATTRIBUTES", "service.name=attr-svc,env=prod,count=99",
                "OTEL_SERVICE_NAME", "env-svc");
        Attributes user = Attributes.builder()
                .put("service.name", "code-svc")
                .put("env", "staging")
                .put(AttributeKey.longKey("count"), 42L)
                .build();
        Attributes r3 = ResourceDefaults.resolveResourceAttributes(
                user, env3::get, "unknown_service:java");
        assertEquals("code-svc", r3.get(AttributeKey.stringKey("service.name")));
        assertEquals("staging", r3.get(AttributeKey.stringKey("env")));
        assertEquals(42L, r3.get(AttributeKey.longKey("count")));
        assertNull(
                r3.get(AttributeKey.stringKey("count")),
                "cross-type override must not leave duplicate string key");
    }

    @Test
    void mmapOpenTelemetryWritesDefaultAndOverriddenResourceToDictionary(@TempDir Path tempDir)
            throws Exception {
        // Default build (no explicit serviceName)
        Path f1 = tempDir.resolve("defaults.otlp");
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(f1)
                .config(MmapConfig.edge2MiB())
                .asyncMetricIntervalMs(0)
                .build()) {
            Map<String, AnyValue> res = readFirstResource(otel.mmapFile().dictionary());
            assertTrue(
                    ((AnyValue.Str) res.get("service.name")).value().startsWith("unknown_service"),
                    "expected default unknown_service*, got " + res.get("service.name"));
            assertEquals(AnyValue.ofString("otlp-mmap"), res.get("telemetry.sdk.name"));
            assertEquals(AnyValue.ofString("java"), res.get("telemetry.sdk.language"));
            assertEquals(
                    AnyValue.ofString(ResourceDefaults.sdkVersion()),
                    res.get("telemetry.sdk.version"));
        }

        // Explicit serviceName + attribute
        Path f2 = tempDir.resolve("override.otlp");
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(f2)
                .config(MmapConfig.edge2MiB())
                .serviceName("java-explicit-svc")
                .resourceAttribute("custom.key", "custom-val")
                .asyncMetricIntervalMs(0)
                .build()) {
            Map<String, AnyValue> res = readFirstResource(otel.mmapFile().dictionary());
            assertEquals(AnyValue.ofString("java-explicit-svc"), res.get("service.name"));
            assertEquals(AnyValue.ofString("custom-val"), res.get("custom.key"));
            assertEquals(AnyValue.ofString("otlp-mmap"), res.get("telemetry.sdk.name"));
            assertEquals(AnyValue.ofString("java"), res.get("telemetry.sdk.language"));
        }
    }

    private static Map<String, AnyValue> readFirstResource(DictionaryStore dict) {
        int end = (int) dict.endOffset();
        MemorySegment seg = dict.segment();
        int off = 64;
        DictionaryCodec.ResourceEntry resource = null;
        while (off < end) {
            DictionaryCodec.Entry entry = dict.readEntry(off);
            if (entry instanceof DictionaryCodec.ResourceEntry re) {
                resource = re;
                break;
            }
            int entryLen = WireBuffer.getI32(seg, off);
            off += (entryLen + 7) & ~7;
        }
        assertNotNull(resource, "ResourceEntry must be present in Dictionary v2");
        Map<String, AnyValue> out = new HashMap<>();
        for (AnyValue.TlvAttr attr : resource.attributes()) {
            DictionaryCodec.StringEntry keyEntry =
                    (DictionaryCodec.StringEntry) dict.readEntry((int) attr.keyRef());
            assertFalse(
                    out.containsKey(keyEntry.value()),
                    "Duplicate resource attribute key: " + keyEntry.value());
            out.put(keyEntry.value(), attr.value());
        }
        return out;
    }
}
