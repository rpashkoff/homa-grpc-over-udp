package homagrpc

import (
	"context"
	"fmt"
	"net"
	"sync"
	"time"

	"homa-grpc/pkg/homa"

	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/metadata"
)

type Server struct {
	pool         *homa.EndpointPool
	codec        encoding.Codec
	unary        map[string]grpc.MethodDesc
	streams      map[string]grpc.StreamDesc
	impls        map[string]any
	interceptors []grpc.UnaryServerInterceptor
	active       sync.Map
	streamTTL    time.Duration
	closed       chan struct{}
}

func NewServer(addr string, streamTTL time.Duration, interceptors ...grpc.UnaryServerInterceptor) (*Server, error) {
	return NewHomaServer(addr, streamTTL, interceptors...)
}

func NewHomaServer(addr string, streamTTL time.Duration, interceptors ...grpc.UnaryServerInterceptor) (*Server, error) {
	if streamTTL <= 0 {
		streamTTL = 30 * time.Second
	}
	s := &Server{
		codec:        newHybridCodec(),
		unary:        make(map[string]grpc.MethodDesc),
		streams:      make(map[string]grpc.StreamDesc),
		impls:        make(map[string]any),
		interceptors: interceptors,
		streamTTL:    streamTTL,
		closed:       make(chan struct{}),
	}

	pool, err := homa.NewServerEndpointPool(addr, 0, nil)
	if err != nil {
		return nil, err
	}
	for _, ep := range pool.Endpoints() {
		localEP := ep
		localEP.SetRawHandler(func(raddr net.Addr, rpcID uint64, raw []byte) {
			s.dispatch(localEP, raddr, rpcID, raw)
		})
	}
	s.pool = pool
	go s.streamGCLoop()
	return s, nil
}

func (s *Server) streamGCLoop() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-s.closed:
			return
		case <-ticker.C:
			cutoff := time.Now().Add(-s.streamTTL).UnixNano()
			s.active.Range(func(key, val any) bool {
				st := val.(*homaStream)
				if st.lastActive.Load() < cutoff {
					st.cancel()
					s.active.Delete(key)
				}
				return true
			})
		}
	}
}

func (s *Server) RegisterService(desc *grpc.ServiceDesc, impl any) {
	for _, m := range desc.Methods {
		full := fmt.Sprintf("/%s/%s", desc.ServiceName, m.MethodName)
		s.unary[full] = m
		s.impls[full] = impl
	}
	for _, st := range desc.Streams {
		full := fmt.Sprintf("/%s/%s", desc.ServiceName, st.StreamName)
		s.streams[full] = st
		s.impls[full] = impl
	}
}

func (s *Server) dispatch(ep *homa.Endpoint, raddr net.Addr, rpcID uint64, raw []byte) {
	f, ok := decodeBinaryFrame(raw)
	if !ok {
		homa.ReleasePayload(raw)
		return
	}
	if f.Kind == FrameUnary {
		go func() {
			defer homa.ReleasePayload(raw)
			ctx := metadata.NewIncomingContext(context.Background(), f.MD)
			m, exists := s.unary[f.Method]
			if !exists {
				bp, vec := encodeFrameVec(rpcFrame{Kind: FrameError, Err: "method not found"})
				_ = ep.SendVec(ctx, raddr, rpcID, vec, true)
				time.AfterFunc(2*time.Second, func() { homa.PutMsgBuf(bp) })
				return
			}

			var chain grpc.UnaryServerInterceptor
			if len(s.interceptors) > 0 {
				chain = func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
					curr := handler
					for i := len(s.interceptors) - 1; i >= 0; i-- {
						next := curr
						ic := s.interceptors[i]
						curr = func(c context.Context, r any) (any, error) { return ic(c, r, info, next) }
					}
					return curr(ctx, req)
				}
			}

			resp, err := m.Handler(s.impls[f.Method], ctx, func(v any) error {
				return s.codec.Unmarshal(f.Body, v)
			}, chain)

			var bp *[]byte
			var vec [][]byte
			if err != nil {
				bp, vec = encodeFrameVec(rpcFrame{Kind: FrameError, Err: err.Error()})
			} else {
				body, _ := s.codec.Marshal(resp)
				bp, vec = encodeFrameVec(rpcFrame{Kind: FrameUnary, Body: body})
			}
			_ = ep.SendVec(ctx, raddr, rpcID, vec, true)
			time.AfterFunc(2*time.Second, func() { homa.PutMsgBuf(bp) })
		}()
		return
	}

	if len(f.Body) > 0 {
		f.Body = append([]byte(nil), f.Body...)
	}
	homa.ReleasePayload(raw)

	key := fmt.Sprintf("%s:%d", raddr.String(), f.StreamID)
	val, loaded := s.active.Load(key)
	if !loaded {
		if f.Kind == FrameStreamEnd || f.Kind == FrameError {
			return
		}
		sd, exists := s.streams[f.Method]
		if !exists {
			return
		}
		ctx := metadata.NewIncomingContext(context.Background(), f.MD)
		st := newHomaStream(ctx, ep, raddr, s.codec, f.Method, f.StreamID, f.MD)
		val, loaded = s.active.LoadOrStore(key, st)
		if !loaded {
			go func() {
				defer func() {
					st.cancel()
					s.active.Delete(key)
				}()
				err := sd.Handler(s.impls[f.Method], st)
				st.closeWithErr(err)
			}()
		}
	}
	val.(*homaStream).push(f)
}

func (s *Server) LocalAddr() net.Addr { return s.pool.LocalAddr() }
func (s *Server) Stats() string       { return s.pool.AggregateMetrics() }
func (s *Server) Close() {
	close(s.closed)
	s.pool.Close()
}
func (s *Server) LocalAddrs() []string { return s.pool.LocalAddrs() }
