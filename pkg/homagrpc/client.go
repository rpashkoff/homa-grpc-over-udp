package homagrpc

import (
	"context"
	"fmt"
	"net"
	"runtime"
	"sync"
	"sync/atomic"

	"homa-grpc/pkg/homa"

	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/metadata"
)

type ClientConn struct {
	pool         *homa.EndpointPool
	targets      []*net.UDPAddr
	targetRR     atomic.Uint64
	codec        encoding.Codec
	interceptors []grpc.UnaryClientInterceptor
	streams      sync.Map
	nextStream   uint64
}

func Dial(targets ...string) (*ClientConn, error) {
	return DialHomaRPC(targets...)
}

// DialHomaRPC connects to one or more Homa server addresses (round-robining across all ports on macOS).
func DialHomaRPC(targets ...string) (*ClientConn, error) {
	if len(targets) == 0 {
		return nil, fmt.Errorf("at least one target address is required")
	}

	raddrs := make([]*net.UDPAddr, 0, len(targets))
	for _, t := range targets {
		raddr, err := net.ResolveUDPAddr("udp", t)
		if err != nil {
			return nil, err
		}
		raddrs = append(raddrs, raddr)
	}

	c := &ClientConn{
		targets:    raddrs,
		codec:      newHybridCodec(),
		nextStream: 1,
	}

	bindIP := "0.0.0.0:0"
	if raddrs[0].IP.IsLoopback() {
		bindIP = "127.0.0.1:0"
	}

	workers := 4
	if runtime.GOOS == "darwin" {
		workers = 2 // Matches the 2 server sockets without 16-goroutine ticker overhead
	}

	pool, err := homa.NewEndpointPool(bindIP, workers, func(_ net.Addr, _ uint64, raw []byte) {
		defer homa.ReleasePayload(raw)
		if f, ok := decodeBinaryFrame(raw); ok && f.StreamID != 0 {
			if val, exists := c.streams.Load(f.StreamID); exists {
				if len(f.Body) > 0 {
					f.Body = append([]byte(nil), f.Body...)
				}
				val.(*homaStream).push(f)
			}
		}
	})
	if err != nil {
		return nil, err
	}
	c.pool = pool
	return c, nil
}

// WithUnaryInterceptors attaches client-side unary interceptors.
func (c *ClientConn) WithUnaryInterceptors(interceptors ...grpc.UnaryClientInterceptor) *ClientConn {
	c.interceptors = append(c.interceptors, interceptors...)
	return c
}

func (c *ClientConn) pickTarget() *net.UDPAddr {
	if len(c.targets) == 1 {
		return c.targets[0]
	}
	idx := c.targetRR.Add(1) % uint64(len(c.targets))
	return c.targets[idx]
}

func (c *ClientConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	invoker := func(ctx context.Context, method string, req, rep any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		body, err := c.codec.Marshal(req)
		if err != nil {
			return err
		}
		md, _ := metadata.FromOutgoingContext(ctx)

		bp, vec := encodeFrameVec(rpcFrame{
			Kind: FrameUnary, Method: method, MD: md, Body: body,
		})
		respRaw, err := c.pool.CallVec(ctx, c.pickTarget(), vec)
		homa.PutMsgBuf(bp)
		if err != nil {
			return err
		}
		defer homa.ReleasePayload(respRaw)

		resp, ok := decodeBinaryFrame(respRaw)
		if !ok {
			return fmt.Errorf("malformed binary response")
		}
		if resp.Kind == FrameError {
			return fmt.Errorf("remote error: %s", resp.Err)
		}
		return c.codec.Unmarshal(resp.Body, rep)
	}

	for i := len(c.interceptors) - 1; i >= 0; i-- {
		next := invoker
		ic := c.interceptors[i]
		invoker = func(ctx context.Context, method string, req, rep any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
			return ic(ctx, method, req, rep, cc, next, opts...)
		}
	}
	return invoker(ctx, method, args, reply, nil, opts...)
}

func (c *ClientConn) NewStream(ctx context.Context, _ *grpc.StreamDesc, method string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
	sid := atomic.AddUint64(&c.nextStream, 2)
	md, _ := metadata.FromOutgoingContext(ctx)
	ep := c.pool.Pick()
	st := newHomaStream(ctx, ep, c.pickTarget(), c.codec, method, sid, md)
	c.streams.Store(sid, st)
	return st, nil
}

func (c *ClientConn) Stats() string { return c.pool.AggregateMetrics() }
func (c *ClientConn) Close() error  { c.pool.Close(); return nil }
