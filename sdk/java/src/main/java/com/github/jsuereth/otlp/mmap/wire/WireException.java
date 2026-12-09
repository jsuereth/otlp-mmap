package com.github.jsuereth.otlp.mmap.wire;

/**
 * Structured protocol violation or boundary error thrown by OTLP-MMAP v2 codecs and readers.
 */
public final class WireException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public enum Code {
        INVALID_MAGIC,
        INVALID_VERSION,
        INVALID_FLAGS,
        TRUNCATED,
        INVALID_VALUE_TAG,
        MAX_DEPTH_EXCEEDED,
        INVALID_UTF8,
        INVALID_DICTIONARY_REF,
        INVALID_DICTIONARY_KIND,
        DICTIONARY_FULL,
        MESSAGE_TOO_LARGE,
        RING_FULL,
        INVALID_FRAME,
        INVALID_CSR,
        INVALID_CONFIG
    }

    private final Code code;

    public WireException(Code code, String message) {
        super(code + ": " + message);
        this.code = code;
    }

    public WireException(Code code, String message, Throwable cause) {
        super(code + ": " + message, cause);
        this.code = code;
    }

    public Code code() {
        return code;
    }
}
