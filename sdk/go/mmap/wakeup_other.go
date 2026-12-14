//go:build !linux

package mmap

import (
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
)

type notifier struct {
	waitState  *atomic.Uint32
	wakeEpoch  *atomic.Uint32
	useUDS     bool
	closed     atomic.Bool
	udsMu      sync.Mutex
	udsFD      int
	udsAddr    *unix.SockaddrUnix
	oneByteBuf [1]byte
}

func newNotifier(hdr headerAtomics, mmapPath string, featureFlags uint32) *notifier {
	n := &notifier{
		waitState:  hdr.waitState,
		wakeEpoch:  hdr.wakeEpoch,
		useUDS:     (featureFlags & FeatureUDSDoorbell) != 0,
		udsFD:      -1,
		oneByteBuf: [1]byte{1},
	}
	if n.useUDS && mmapPath != "" {
		fd, err := unix.Socket(unix.AF_UNIX, unix.SOCK_DGRAM, 0)
		if err == nil {
			unix.CloseOnExec(fd)
			_ = unix.SetNonblock(fd, true)
			n.udsFD = fd
			n.udsAddr = &unix.SockaddrUnix{Name: mmapPath + ".sock"}
		}
	}
	return n
}

func (n *notifier) Notify() {
	if n == nil || n.closed.Load() || n.waitState == nil {
		return
	}
	if !n.waitState.CompareAndSwap(WaitStateSleeping, WaitStateRunning) {
		return
	}
	n.wakeEpoch.Add(1)
	if n.useUDS {
		n.udsMu.Lock()
		if n.udsFD >= 0 && n.udsAddr != nil {
			_ = unix.Sendto(n.udsFD, n.oneByteBuf[:], unix.MSG_DONTWAIT, n.udsAddr)
		}
		n.udsMu.Unlock()
	}
}

func (n *notifier) WaitForSpace(maxWait time.Duration, backoff time.Duration, _ func() bool) {
	if maxWait > 10*time.Millisecond {
		maxWait = 10 * time.Millisecond
	}
	if backoff > maxWait {
		backoff = maxWait
	}
	if backoff < 50*time.Microsecond {
		backoff = 50 * time.Microsecond
	}
	time.Sleep(backoff)
}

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
