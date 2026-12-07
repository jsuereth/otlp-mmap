package io.opentelemetry.mmap.transport;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.VarHandle;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static io.opentelemetry.mmap.wire.ProtocolConstants.*;

/**
 * Cross-process wakeup notifier implementing Spec Section 10:
 * <ol>
 *   <li>Empty-transition-guarded Dekker {@code SeqCst} fence + {@code wait_state} check.</li>
 *   <li>Linux shared {@code SYS_futex(FUTEX_WAKE)} via Java FFM {@link Linker} downcall (graceful fallback).</li>
 *   <li>Portable {@code AF_UNIX} {@code SOCK_DGRAM} doorbell ({@code <mmap_path>.sock}) via Java NIO or Linux FFM {@code sendto}.</li>
 * </ol>
 */
public final class WakeupNotifier implements AutoCloseable {

    private static final int FUTEX_WAKE = 1; // Without FUTEX_PRIVATE_FLAG for cross-process shared futex
    private static final long SYS_FUTEX = detectLinuxSysFutex();
    private static final MethodHandle SYSCALL_FUTEX = resolveFutexDowncall();

    // Optional native AF_UNIX SOCK_DGRAM fallback when JDK DatagramChannel does not support UNIX domain datagrams
    private static final int AF_UNIX = 1;
    private static final int SOCK_DGRAM = 2;
    private static final int SOCK_NONBLOCK = 0x800; // Linux O_NONBLOCK
    private static final int MSG_DONTWAIT = 0x40;
    private static final MethodHandle SOCKET_MH = resolveSocketDowncall();
    private static final MethodHandle SENDTO_MH = resolveSendtoDowncall();
    private static final MethodHandle CLOSE_MH = resolveCloseDowncall();

    private final MemorySegment fileSegment;
    private final MemorySegment waitStateAddr;
    private final boolean futexEnabled;
    private final boolean udsEnabled;
    private final Path udsSocketPath;

    // Lazy UDS resources
    private final DatagramChannel nioDatagramChannel;
    private final UnixDomainSocketAddress nioTargetAddr;
    private final int nativeUdsFd;
    private final Arena nativeUdsArena;
    private final MemorySegment nativeSockAddrUn;
    private final int nativeSockAddrLen;
    private final MemorySegment nativeOneByte;

    public WakeupNotifier(MemorySegment fileSegment, Path mmapPath, boolean futexEnabled, boolean udsEnabled) {
        this.fileSegment = fileSegment;
        this.waitStateAddr = fileSegment.asSlice(HDR_WAIT_STATE_OFF, 4);
        this.futexEnabled = futexEnabled && SYSCALL_FUTEX != null && SYS_FUTEX > 0;
        this.udsEnabled = udsEnabled && mmapPath != null;
        this.udsSocketPath = mmapPath != null ? Path.of(mmapPath.toString() + ".sock") : null;

        DatagramChannel dc = null;
        UnixDomainSocketAddress target = null;
        int fd = -1;
        Arena udsArena = null;
        MemorySegment sockAddr = null;
        int sockAddrLen = 0;
        MemorySegment oneByte = null;

        if (this.udsEnabled) {
            try {
                dc = DatagramChannel.open(StandardProtocolFamily.UNIX);
                dc.configureBlocking(false);
                target = UnixDomainSocketAddress.of(this.udsSocketPath);
            } catch (UnsupportedOperationException | IOException ignored) {
                if (dc != null) {
                    try { dc.close(); } catch (IOException ignored2) {}
                    dc = null;
                }
                // Fallback to native FFM AF_UNIX SOCK_DGRAM on Linux if available
                if (SOCKET_MH != null && SENDTO_MH != null && CLOSE_MH != null) {
                    byte[] pathBytes = this.udsSocketPath.toString().getBytes(StandardCharsets.UTF_8);
                    if (pathBytes.length < 107) {
                        try {
                            fd = (int) SOCKET_MH.invokeExact(AF_UNIX, SOCK_DGRAM | SOCK_NONBLOCK, 0);
                            if (fd >= 0) {
                                udsArena = Arena.ofShared();
                                sockAddr = udsArena.allocate(110);
                                sockAddr.fill((byte) 0);
                                sockAddr.set(ValueLayout.JAVA_SHORT, 0, (short) AF_UNIX);
                                MemorySegment.copy(pathBytes, 0, sockAddr, ValueLayout.JAVA_BYTE, 2, pathBytes.length);
                                sockAddrLen = 2 + pathBytes.length + 1;
                                oneByte = udsArena.allocate(1);
                                oneByte.set(ValueLayout.JAVA_BYTE, 0, (byte) 1);
                            }
                        } catch (Throwable ignored3) {
                            fd = -1;
                        }
                    }
                }
            }
        }
        this.nioDatagramChannel = dc;
        this.nioTargetAddr = target;
        this.nativeUdsFd = fd;
        this.nativeUdsArena = udsArena;
        this.nativeSockAddrUn = sockAddr;
        this.nativeSockAddrLen = sockAddrLen;
        this.nativeOneByte = oneByte;
    }

    public static boolean isFutexAvailable() {
        return SYSCALL_FUTEX != null && SYS_FUTEX > 0;
    }

    /**
     * Producer notify path (Spec Section 10.1): executes {@code SeqCst} fence, checks {@code wait_state == 1},
     * increments {@code wake_epoch}, claims {@code 1 -> 0} transition, and fires futex/UDS wakeup.
     */
    public void notifyIfSleeping() {
        VarHandle.fullFence();
        if (Atomics.getIntOpaque(fileSegment, HDR_WAIT_STATE_OFF) == WAIT_STATE_SLEEPING) {
            Atomics.addInt(fileSegment, HDR_WAKE_EPOCH_OFF, 1);
            if (Atomics.casInt(fileSegment, HDR_WAIT_STATE_OFF, WAIT_STATE_SLEEPING, WAIT_STATE_RUNNING)) {
                fireKernelWakeup();
            }
        }
    }

    /**
     * Unconditional wakeup used during flush / DRAINING / CLOSED lifecycle transitions.
     */
    public void forceNotify() {
        VarHandle.fullFence();
        Atomics.addInt(fileSegment, HDR_WAKE_EPOCH_OFF, 1);
        Atomics.casInt(fileSegment, HDR_WAIT_STATE_OFF, WAIT_STATE_SLEEPING, WAIT_STATE_RUNNING);
        fireKernelWakeup();
    }

    private void fireKernelWakeup() {
        if (futexEnabled && waitStateAddr.isNative()) {
            try {
                long ignored = (long) SYSCALL_FUTEX.invokeExact(
                        SYS_FUTEX,
                        waitStateAddr,
                        FUTEX_WAKE,
                        1,
                        MemorySegment.NULL,
                        MemorySegment.NULL,
                        0);
            } catch (Throwable ignored) {
                // Non-fatal: collector has bounded 250 ms safety timeout
            }
        }
        if (udsEnabled) {
            sendUdsDoorbell();
        }
    }

    private void sendUdsDoorbell() {
        if (nioDatagramChannel != null && nioTargetAddr != null) {
            try {
                nioDatagramChannel.send(ByteBuffer.wrap(new byte[] {1}), nioTargetAddr);
            } catch (IOException ignored) {
                // Ignore EAGAIN / ENOENT / ECONNREFUSED per spec Section 10.2
            }
        } else if (nativeUdsFd >= 0 && SENDTO_MH != null) {
            try {
                long ignored = (long) SENDTO_MH.invokeExact(
                        nativeUdsFd, nativeOneByte, 1L, MSG_DONTWAIT, nativeSockAddrUn, nativeSockAddrLen);
            } catch (Throwable ignored) {
                // Best-effort non-blocking doorbell
            }
        }
    }

    @Override
    public void close() {
        if (nioDatagramChannel != null) {
            try {
                nioDatagramChannel.close();
            } catch (IOException ignored) {}
        }
        if (nativeUdsFd >= 0 && CLOSE_MH != null) {
            try {
                int ignored = (int) CLOSE_MH.invokeExact(nativeUdsFd);
            } catch (Throwable ignored) {}
        }
        if (nativeUdsArena != null) {
            try {
                nativeUdsArena.close();
            } catch (Throwable ignored) {}
        }
    }

    private static long detectLinuxSysFutex() {
        String os = System.getProperty("os.name", "").toLowerCase(java.util.Locale.ROOT);
        if (!os.contains("linux")) {
            return -1L;
        }
        String arch = System.getProperty("os.arch", "").toLowerCase(java.util.Locale.ROOT);
        if (arch.equals("amd64") || arch.equals("x86_64")) {
            return 202L;
        }
        if (arch.equals("aarch64") || arch.equals("arm64")) {
            return 98L;
        }
        return -1L;
    }

    @SuppressWarnings("restricted")
    private static MethodHandle resolveFutexDowncall() {
        if (SYS_FUTEX <= 0) {
            return null;
        }
        try {
            Linker linker = Linker.nativeLinker();
            SymbolLookup stdlib = linker.defaultLookup();
            var sym = stdlib.find("syscall");
            if (sym.isEmpty()) {
                return null;
            }
            // long syscall(long number, void* uaddr, int op, int val, void* timeout, void* uaddr2, int val3)
            FunctionDescriptor desc = FunctionDescriptor.of(
                    ValueLayout.JAVA_LONG,
                    ValueLayout.JAVA_LONG,
                    ValueLayout.ADDRESS,
                    ValueLayout.JAVA_INT,
                    ValueLayout.JAVA_INT,
                    ValueLayout.ADDRESS,
                    ValueLayout.ADDRESS,
                    ValueLayout.JAVA_INT);
            return linker.downcallHandle(sym.get(), desc, Linker.Option.firstVariadicArg(1));
        } catch (Throwable ignored) {
            return null;
        }
    }

    @SuppressWarnings("restricted")
    private static MethodHandle resolveSocketDowncall() {
        if (SYS_FUTEX <= 0) return null;
        try {
            Linker linker = Linker.nativeLinker();
            var sym = linker.defaultLookup().find("socket");
            if (sym.isEmpty()) return null;
            return linker.downcallHandle(sym.get(),
                    FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT));
        } catch (Throwable ignored) {
            return null;
        }
    }

    @SuppressWarnings("restricted")
    private static MethodHandle resolveSendtoDowncall() {
        if (SYS_FUTEX <= 0) return null;
        try {
            Linker linker = Linker.nativeLinker();
            var sym = linker.defaultLookup().find("sendto");
            if (sym.isEmpty()) return null;
            return linker.downcallHandle(sym.get(),
                    FunctionDescriptor.of(
                            ValueLayout.JAVA_LONG,
                            ValueLayout.JAVA_INT,
                            ValueLayout.ADDRESS,
                            ValueLayout.JAVA_LONG,
                            ValueLayout.JAVA_INT,
                            ValueLayout.ADDRESS,
                            ValueLayout.JAVA_INT));
        } catch (Throwable ignored) {
            return null;
        }
    }

    @SuppressWarnings("restricted")
    private static MethodHandle resolveCloseDowncall() {
        if (SYS_FUTEX <= 0) return null;
        try {
            Linker linker = Linker.nativeLinker();
            var sym = linker.defaultLookup().find("close");
            if (sym.isEmpty()) return null;
            return linker.downcallHandle(sym.get(),
                    FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.JAVA_INT));
        } catch (Throwable ignored) {
            return null;
        }
    }
}
