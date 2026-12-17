package homa

import (
	"bytes"
	"context"
	"math/rand"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type lossyPacketConn struct {
	net.PacketConn
	dropRate float64
	dropped  atomic.Uint64
	mu       sync.Mutex
	rng      *rand.Rand
}

func newLossyConn(addr string, dropRate float64, seed int64) (*lossyPacketConn, error) {
	uaddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return nil, err
	}
	c, err := net.ListenUDP("udp", uaddr)
	if err != nil {
		return nil, err
	}
	_ = c.SetReadBuffer(1024 * 1024)
	_ = c.SetWriteBuffer(1024 * 1024)
	return &lossyPacketConn{
		PacketConn: c,
		dropRate:   dropRate,
		rng:        rand.New(rand.NewSource(seed)),
	}, nil
}

func (l *lossyPacketConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	l.mu.Lock()
	drop := l.rng.Float64() < l.dropRate
	l.mu.Unlock()

	if drop {
		l.dropped.Add(1)
		return len(p), nil
	}
	return l.PacketConn.WriteTo(p, addr)
}

func TestAdaptiveResendUnderPacketLoss(t *testing.T) {
	srvLossy, err := newLossyConn("127.0.0.1:0", 0.10, 42)
	if err != nil {
		t.Fatal(err)
	}
	cliLossy, err := newLossyConn("127.0.0.1:0", 0.15, 99)
	if err != nil {
		t.Fatal(err)
	}

	var srv *Endpoint
	srv = NewEndpointWithConn(srvLossy, func(raddr net.Addr, rpcID uint64, payload []byte) {
		cp := append([]byte(nil), payload...)
		ReleasePayload(payload)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = srv.SendMsg(ctx, raddr, rpcID, cp, true)
		}()
	})
	defer srv.Close()

	cli := NewEndpointWithConn(cliLossy, nil)
	defer cli.Close()

	const (
		workers  = 8
		reqsPerW = 10
		msgSize  = 128 * 1024
	)

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for r := 0; r < reqsPerW; r++ {
				payload := bytes.Repeat([]byte{byte(workerID*31 + r + 1)}, msgSize)
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				resp, err := cli.Call(ctx, srv.LocalAddr(), payload)
				cancel()
				if err != nil {
					t.Errorf("worker %d req %d failed: %v", workerID, r, err)
					return
				}
				if !bytes.Equal(resp, payload) {
					t.Errorf("worker %d req %d data mismatch", workerID, r)
					return
				}
			}
		}(w)
	}
	wg.Wait()

	t.Logf("Dropped packets: client=%d, server=%d", cliLossy.dropped.Load(), srvLossy.dropped.Load())
	t.Logf("Client metrics: %s", cli.Metrics.String())
	t.Logf("Server metrics: %s", srv.Metrics.String())

	if cli.Metrics.ResendsSent.Load() == 0 && srv.Metrics.ResendsSent.Load() == 0 {
		t.Fatalf("expected adaptive RESEND packets to be triggered")
	}
}
