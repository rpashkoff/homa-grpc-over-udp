package homa

import (
	"context"
	"fmt"
	"net"
	"runtime"
	"sync/atomic"
	"syscall"

	"golang.org/x/sys/unix"
)

func listenReusePort(addr string) (*net.UDPConn, error) {
	lc := net.ListenConfig{
		Control: func(network, address string, c syscall.RawConn) error {
			var opErr error
			err := c.Control(func(fd uintptr) {
				_ = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_REUSEADDR, 1)
				opErr = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_REUSEPORT, 1)
			})
			if err != nil {
				return err
			}
			return opErr
		},
	}
	pc, err := lc.ListenPacket(context.Background(), "udp", addr)
	if err != nil {
		return nil, err
	}
	conn := pc.(*net.UDPConn)
	_ = conn.SetReadBuffer(1024 * 1024)
	_ = conn.SetWriteBuffer(1024 * 1024)
	return conn, nil
}

type EndpointPool struct {
	endpoints []*Endpoint
	rr        atomic.Uint64
}

func NewEndpointPool(addr string, workers int, handler RawHandler) (*EndpointPool, error) {
	if workers <= 0 {
		if runtime.GOOS == "linux" {
			workers = runtime.NumCPU()
		} else {
			workers = 1
		}
	}

	_, port, _ := net.SplitHostPort(addr)
	bindAddr := addr
	pool := &EndpointPool{
		endpoints: make([]*Endpoint, 0, workers),
	}

	for i := 0; i < workers; i++ {
		conn, err := listenReusePort(bindAddr)
		if err != nil {
			pool.Close()
			return nil, fmt.Errorf("reuseport worker %d: %w", i, err)
		}
		if i == 0 && port != "0" && port != "" {
			bindAddr = conn.LocalAddr().String()
		}
		ep := NewEndpointWithConn(conn, handler)
		ep.SetInitialRPCID(uint64(i+1) * 1_000_000_000)
		pool.endpoints = append(pool.endpoints, ep)
	}
	return pool, nil
}

func NewServerEndpointPool(addr string, workers int, handler RawHandler) (*EndpointPool, error) {
	if workers <= 0 {
		if runtime.GOOS == "linux" {
			workers = runtime.NumCPU()
		} else {
			workers = 2 // 2 server sockets avoid XNU scheduler contention while doubling RX throughput
		}
	}

	firstConn, err := listenReusePort(addr)
	if err != nil {
		return nil, fmt.Errorf("reuseport server worker 0: %w", err)
	}
	sharedAddr := firstConn.LocalAddr().String()

	pool := &EndpointPool{
		endpoints: make([]*Endpoint, 0, workers),
	}
	firstEP := NewEndpointWithConn(firstConn, handler)
	firstEP.SetInitialRPCID(1_000_000_000)
	pool.endpoints = append(pool.endpoints, firstEP)

	for i := 1; i < workers; i++ {
		bindTarget := sharedAddr
		if runtime.GOOS == "darwin" {
			bindTarget = addr // Distinct ephemeral ports on macOS for true multi-core RX scaling
		}
		conn, err := listenReusePort(bindTarget)
		if err != nil {
			pool.Close()
			return nil, fmt.Errorf("reuseport server worker %d: %w", i, err)
		}
		ep := NewEndpointWithConn(conn, handler)
		ep.SetInitialRPCID(uint64(i+1) * 1_000_000_000)
		pool.endpoints = append(pool.endpoints, ep)
	}
	return pool, nil
}

// LocalAddrs returns all bound socket addresses (1 shared addr on Linux, N worker addrs on macOS).
func (p *EndpointPool) LocalAddrs() []string {
	seen := make(map[string]bool, len(p.endpoints))
	var out []string
	for _, ep := range p.endpoints {
		a := ep.LocalAddr().String()
		if !seen[a] {
			seen[a] = true
			out = append(out, a)
		}
	}
	return out
}

func (p *EndpointPool) Endpoints() []*Endpoint { return p.endpoints }

func (p *EndpointPool) Pick() *Endpoint {
	idx := p.rr.Add(1) % uint64(len(p.endpoints))
	return p.endpoints[idx]
}

func (p *EndpointPool) CallVec(ctx context.Context, target net.Addr, vec [][]byte) ([]byte, error) {
	return p.Pick().CallVec(ctx, target, vec)
}

func (p *EndpointPool) LocalAddr() net.Addr {
	return p.endpoints[0].LocalAddr()
}

func (p *EndpointPool) AggregateMetrics() string {
	var sent, recv, grants, resends, busy, rejected uint64
	for _, ep := range p.endpoints {
		sent += ep.Metrics.RPCsSent.Load()
		recv += ep.Metrics.RPCsRecv.Load()
		grants += ep.Metrics.GrantsSent.Load()
		resends += ep.Metrics.ResendsSent.Load()
		busy += ep.Metrics.BusySent.Load()
		rejected += ep.Metrics.RejectedBusy.Load()
	}
	return fmt.Sprintf("Pool(sockets=%d) | RPCs(sent=%d, recv=%d) | Grants=%d | Resends=%d | Busy=%d | Rejected=%d",
		len(p.endpoints), sent, recv, grants, resends, busy, rejected)
}

func (p *EndpointPool) Close() {
	for _, ep := range p.endpoints {
		ep.Close()
	}
}
