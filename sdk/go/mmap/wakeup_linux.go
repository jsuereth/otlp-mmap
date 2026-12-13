//go:build linux

package mmap

import (
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	// Shared (non-private) futex operations per Spec §10.1:
	// MUST NOT include FUTEX_PRIVATE_FLAG (128) so independent processes mapping
	// the same file coordinate via (inode, page_offset).
	futexWait = 0
	futexWake = 1
)

// notifier implements Spec §10 cross-process wakeup via Linux shared SYS_FUTEX
// and optional AF_UNIX SOCK_DGRAM doorbell fallback.
type notifier struct {
	waitState       *atomic.Uint32
	wakeEpoch       *atomic.Uint32
	producerWaiters *atomic.Uint32
	spaceEpoch      *atomic.Uint32
	useFutex        bool
	useBackpressure bool
	useUDS          bool
	closed          atomic.Bool
	udsMu           sync.Mutex
	udsFD           int
	udsAddr         *unix.SockaddrUnix
	oneByteBuf      [1]byte
}

func newNotifier(hdr headerAtomics, mmapPath string, featureFlags uint32) *notifier {
	n := &notifier{
		waitState:       hdr.waitState,
		wakeEpoch:       hdr.wakeEpoch,
		producerWaiters: hdr.producerWaiters,
		spaceEpoch:      hdr.spaceEpoch,
		useFutex:        (featureFlags & FeatureFutexWakeup) != 0,
		useBackpressure: (featureFlags & FeatureBackpressureWakeup) != 0,
		useUDS:          (featureFlags & FeatureUDSDoorbell) != 0,
		udsFD:           -1,
		oneByteBuf:      [1]byte{1},
	}
	if n.useUDS && mmapPath != "" {
		fd, err := unix.Socket(unix.AF_UNIX, unix.SOCK_DGRAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
		if err == nil {
			n.udsFD = fd
			n.udsAddr = &unix.SockaddrUnix{Name: mmapPath + ".sock"}
		}
	}
	return n
}

// Notify executes the Dekker empty-transition producer wakeup protocol (Spec §10.1 & §10.2).
// CompareAndSwap(WaitStateSleeping, WaitStateRunning) provides full SeqCst ordering on x86_64/arm64
// so it cannot reorder before the preceding ring tail/frame_len Release store.
func (n *notifier) Notify() {
	if n == nil || n.closed.Load() || n.waitState == nil {
		return
	}
	if !n.waitState.CompareAndSwap(WaitStateSleeping, WaitStateRunning) {
		return
	}
	n.wakeEpoch.Add(1)
	if n.useFutex {
		_, _, _ = unix.Syscall6(
			unix.SYS_FUTEX,
			uintptr(unsafe.Pointer(n.waitState)),
			futexWake,
			1,
			0,
			0,
			0,
		)
	}
	if n.useUDS {
		n.udsMu.Lock()
		if n.udsFD >= 0 && n.udsAddr != nil {
			_ = unix.Sendto(n.udsFD, n.oneByteBuf[:], unix.MSG_DONTWAIT, n.udsAddr)
		}
		n.udsMu.Unlock()
	}
}

// WaitForSpace sleeps on space_epoch via shared Linux SYS_FUTEX when HAS_BACKPRESSURE_WAKEUP
// is active, or falls back to bounded backoff sleep otherwise (ADR-010, Spec §10.3.2).
func (n *notifier) WaitForSpace(maxWait time.Duration, backoff time.Duration, hasSpace func() bool) {
	if n == nil || n.closed.Load() {
		return
	}
	if maxWait > 10*time.Millisecond {
		maxWait = 10 * time.Millisecond
	}
	if maxWait < 100*time.Microsecond {
		maxWait = 100 * time.Microsecond
	}
	if n.useBackpressure && n.producerWaiters != nil && n.spaceEpoch != nil {
		n.producerWaiters.Add(1)
		epoch := n.spaceEpoch.Load()
		if !hasSpace() {
			ts := unix.NsecToTimespec(maxWait.Nanoseconds())
			_, _, _ = unix.Syscall6(
				unix.SYS_FUTEX,
				uintptr(unsafe.Pointer(n.spaceEpoch)),
				futexWait,
				uintptr(epoch),
				uintptr(unsafe.Pointer(&ts)),
				0,
				0,
			)
		}
		n.producerWaiters.Add(^uint32(0))
		return
	}
	if backoff > maxWait {
		backoff = maxWait
	}
	time.Sleep(backoff)
}

// Close releases the optional UDS socket descriptor.
func (n *notifier) Close() {
	if n == nil {
		return
	}
	n.closed.Store(true)
	n.udsMu.Lock()
	if n.udsFD >= 0 {
		_ = unix.Close(n.udsFD)
		n.udsFD = -1
	}
	n.udsMu.Unlock()
}
