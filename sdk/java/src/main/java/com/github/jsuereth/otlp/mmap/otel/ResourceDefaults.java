package com.github.jsuereth.otlp.mmap.otel;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import java.util.function.Function;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * OpenTelemetry Resource SDK defaults and environment variable resolution
 * ({@code telemetry.sdk.*}, default {@code service.name}, {@code OTEL_RESOURCE_ATTRIBUTES},
 * and {@code OTEL_SERVICE_NAME}).
 */
final class ResourceDefaults {

    private static final Logger LOG = Logger.getLogger(ResourceDefaults.class.getName());

    static final String TELEMETRY_SDK_NAME = "otlp-mmap";
    static final String TELEMETRY_SDK_LANGUAGE = "java";
    private static final String VERSION_RESOURCE = "version.properties";
    private static final String SDK_VERSION = loadSdkVersion();

    private record Entry(AttributeKey<?> key, Object value) {}

    private ResourceDefaults() {}

    private static String loadSdkVersion() {
        try (InputStream in = ResourceDefaults.class.getResourceAsStream(VERSION_RESOURCE)) {
            if (in != null) {
                Properties props = new Properties();
                props.load(in);
                String propVer = props.getProperty("version");
                if (propVer != null && !propVer.isBlank() && !propVer.contains("${")) {
                    return propVer.trim();
                }
            }
        } catch (IOException e) {
            LOG.log(Level.FINE, "Unable to read version.properties; falling back to JAR manifest", e);
        }
        Package pkg = MmapOpenTelemetry.class.getPackage();
        if (pkg != null) {
            String implVer = pkg.getImplementationVersion();
            if (implVer != null && !implVer.isBlank()) {
                return implVer.trim();
            }
        }
        return "unknown";
    }

    static String sdkVersion() {
        return SDK_VERSION;
    }

    static String defaultServiceName() {
        String cmd = ProcessHandle.current().info().command().orElse(null);
        return defaultServiceNameFromCommand(cmd);
    }

    static String defaultServiceNameFromCommand(String command) {
        if (command == null || command.isBlank()) {
            return "unknown_service";
        }
        try {
            Path fileName = Path.of(command.trim()).getFileName();
            if (fileName == null) {
                return "unknown_service";
            }
            String name = fileName.toString().trim();
            return name.isEmpty() ? "unknown_service" : "unknown_service:" + name;
        } catch (RuntimeException e) {
            return "unknown_service";
        }
    }

    private static int hexNibble(char c) {
        if (c >= '0' && c <= '9') return c - '0';
        if (c >= 'a' && c <= 'f') return c - 'a' + 10;
        if (c >= 'A' && c <= 'F') return c - 'A' + 10;
        return -1;
    }

    /**
     * Strictly decodes RFC 3986 percent-encoded UTF-8 strings ({@code %XX}).
     * Preserves {@code +} literally and returns {@code null} on malformed escapes or invalid UTF-8.
     */
    static String percentDecode(String input) {
        if (input.indexOf('%') < 0) {
            return input;
        }
        int len = input.length();
        ByteArrayOutputStream out = new ByteArrayOutputStream(len);
        for (int i = 0; i < len; ) {
            char c = input.charAt(i);
            if (c == '%') {
                if (i + 2 >= len) {
                    return null;
                }
                int hi = hexNibble(input.charAt(i + 1));
                int lo = hexNibble(input.charAt(i + 2));
                if (hi < 0 || lo < 0) {
                    return null;
                }
                out.write((hi << 4) | lo);
                i += 3;
            } else {
                // Encode non-percent char as UTF-8 bytes so mixed literal UTF-8 + %XX decodes cleanly.
                if (c < 0x80) {
                    out.write(c);
                    i++;
                } else {
                    int cp = input.codePointAt(i);
                    byte[] utf8 = new String(Character.toChars(cp)).getBytes(StandardCharsets.UTF_8);
                    out.write(utf8, 0, utf8.length);
                    i += Character.charCount(cp);
                }
            }
        }
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(out.toByteArray()))
                    .toString();
        } catch (CharacterCodingException e) {
            return null;
        }
    }

    /**
     * Parses {@code OTEL_RESOURCE_ATTRIBUTES} per the OpenTelemetry Resource SDK specification.
     * Trims unencoded whitespace before percent-decoding so {@code %20} boundary spaces are kept.
     * Malformed pairs are ignored without throwing.
     */
    static Map<String, String> parseOtelResourceAttributes(String raw) {
        Map<String, String> out = new LinkedHashMap<>();
        if (raw == null || raw.isBlank()) {
            return out;
        }
        int start = 0;
        int len = raw.length();
        while (start <= len) {
            int comma = raw.indexOf(',', start);
            String entry = (comma < 0 ? raw.substring(start) : raw.substring(start, comma)).trim();
            start = comma < 0 ? len + 1 : comma + 1;
            if (entry.isEmpty()) {
                continue;
            }
            int eq = entry.indexOf('=');
            if (eq <= 0) {
                LOG.log(Level.WARNING, "Ignoring malformed OTEL_RESOURCE_ATTRIBUTES entry: {0}", entry);
                continue;
            }
            String rawKey = entry.substring(0, eq).trim();
            if (rawKey.isEmpty()) {
                LOG.log(Level.WARNING, "Ignoring malformed OTEL_RESOURCE_ATTRIBUTES entry (empty key): {0}", entry);
                continue;
            }
            String rawVal = entry.substring(eq + 1).trim();
            String key = percentDecode(rawKey);
            if (key == null || key.isEmpty()) {
                LOG.log(Level.WARNING, "Ignoring malformed OTEL_RESOURCE_ATTRIBUTES entry (invalid key encoding): {0}", entry);
                continue;
            }
            String val = percentDecode(rawVal);
            if (val == null) {
                LOG.log(Level.WARNING, "Ignoring malformed OTEL_RESOURCE_ATTRIBUTES entry (invalid value encoding): {0}", entry);
                continue;
            }
            out.put(key, val);
        }
        return out;
    }

    static Attributes resolveResourceAttributes(Attributes userAttrs) {
        return resolveResourceAttributes(userAttrs, System::getenv, defaultServiceName());
    }

    /**
     * Resolves final resource attributes in strict precedence order:
     * SDK defaults &lt; {@code OTEL_RESOURCE_ATTRIBUTES} &lt; {@code OTEL_SERVICE_NAME}
     * &lt; explicit programmatic user attributes.
     */
    @SuppressWarnings("unchecked")
    static Attributes resolveResourceAttributes(
            Attributes userAttrs,
            Function<String, String> envGetter,
            String defaultSvc) {
        Map<String, Entry> merged = new LinkedHashMap<>();

        // 1. SDK defaults
        putString(merged, "service.name", defaultSvc);
        putString(merged, "telemetry.sdk.name", TELEMETRY_SDK_NAME);
        putString(merged, "telemetry.sdk.language", TELEMETRY_SDK_LANGUAGE);
        putString(merged, "telemetry.sdk.version", sdkVersion());

        // 2. OTEL_RESOURCE_ATTRIBUTES
        String rawResAttrs = envGetter.apply("OTEL_RESOURCE_ATTRIBUTES");
        if (rawResAttrs != null && !rawResAttrs.isBlank()) {
            for (Map.Entry<String, String> e : parseOtelResourceAttributes(rawResAttrs).entrySet()) {
                putString(merged, e.getKey(), e.getValue());
            }
        }

        // 3. OTEL_SERVICE_NAME (takes precedence over OTEL_RESOURCE_ATTRIBUTES service.name)
        String envSvc = envGetter.apply("OTEL_SERVICE_NAME");
        if (envSvc != null && !envSvc.isBlank()) {
            putString(merged, "service.name", envSvc.trim());
        }

        // 4. Explicit programmatic user attributes (highest precedence, deduplicated by key name)
        if (userAttrs != null && !userAttrs.isEmpty()) {
            userAttrs.forEach((key, val) -> {
                if (key != null && !key.getKey().isEmpty() && val != null) {
                    merged.put(key.getKey(), new Entry(key, val));
                }
            });
        }

        AttributesBuilder builder = Attributes.builder();
        for (Entry entry : merged.values()) {
            builder.put((AttributeKey<Object>) entry.key(), entry.value());
        }
        return builder.build();
    }

    private static void putString(Map<String, Entry> map, String key, String value) {
        map.put(key, new Entry(AttributeKey.stringKey(key), value));
    }
}
