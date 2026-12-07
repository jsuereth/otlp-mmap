//go:build !linux

package mmap

import (
	"sync/atomic"

	"golang.org/x/sys/unix"
)

type notifier struct {
	waitState  *atomic.Uint32
	wakeEpoch  *atomic.Uint32
	useUDS     bool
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
			_ = unix.SetNonblock(fd, true)
			n.udsFD = fd
			n.udsAddr = &unix.SockaddrUnix{Name: mmapPath + ".sock"}
		}
	}
	return n
}

func (n *notifier) Notify() {
	if n == nil || n.waitState == nil {
		return
	}
	if !n.waitState.CompareAndSwap(WaitStateSleeping, WaitStateRunning) {
		return
	}
	n.wakeEpoch.Add(1)
	if n.useUDS && n.udsFD >= 0 && n.udsAddr != nil {
		_ = unix.Sendto(n.udsFD, n.oneByteBuf[:], unix.MSG_DONTWAIT, n.udsAddr)
	}
}

func (n *notifier) Close() {
	if n != nil && n.udsFD >= 0 {
		_ = unix.Close(n.udsFD)
		n.udsFD = -1
	}
}
