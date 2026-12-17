package homa

import (
	"fmt"
	"sync/atomic"
	"time"
)

type Metrics struct {
	RPCsSent     atomic.Uint64
	RPCsRecv     atomic.Uint64
	GrantsSent   atomic.Uint64
	ResendsSent  atomic.Uint64
	BusySent     atomic.Uint64
	RejectedBusy atomic.Uint64
	StreamsGCed  atomic.Uint64
	TotalLatNs   atomic.Uint64
	LatCount     atomic.Uint64
	MaxLatNs     atomic.Uint64
	ewmaRTTNs    atomic.Uint64
}

func (m *Metrics) RecordLatency(d time.Duration) {
	ns := uint64(d.Nanoseconds())
	m.TotalLatNs.Add(ns)
	m.LatCount.Add(1)
	for {
		cur := m.MaxLatNs.Load()
		if ns <= cur || m.MaxLatNs.CompareAndSwap(cur, ns) {
			break
		}
	}
	for {
		old := m.ewmaRTTNs.Load()
		next := ns
		if old > 0 {
			next = (old*7 + ns) / 8
		}
		if m.ewmaRTTNs.CompareAndSwap(old, next) {
			break
		}
	}
}

func (m *Metrics) AdaptiveResendTimeout() time.Duration {
	rtt := m.ewmaRTTNs.Load()
	if rtt == 0 {
		return 2 * time.Millisecond
	}
	to := time.Duration(rtt * 3)
	if to < 500*time.Microsecond {
		return 500 * time.Microsecond
	}
	if to > 50*time.Millisecond {
		return 50 * time.Millisecond
	}
	return to
}

func (m *Metrics) String() string {
	cnt := m.LatCount.Load()
	var avg time.Duration
	if cnt > 0 {
		avg = time.Duration(m.TotalLatNs.Load() / cnt)
	}
	return fmt.Sprintf(
		"RPCs(sent=%d, recv=%d) | Grants=%d | Resends=%d | Busy=%d | Rejected=%d | Lat(avg=%v, max=%v)",
		m.RPCsSent.Load(), m.RPCsRecv.Load(), m.GrantsSent.Load(),
		m.ResendsSent.Load(), m.BusySent.Load(), m.RejectedBusy.Load(),
		avg, time.Duration(m.MaxLatNs.Load()),
	)
}
