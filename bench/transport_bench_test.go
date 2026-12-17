package bench

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"sort"
	"sync"
	"testing"
	"time"

	"homa-grpc/pkg/homagrpc"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding"
)

type jsonBenchCodec struct{}

func (jsonBenchCodec) Name() string                    { return "json" }
func (jsonBenchCodec) Marshal(v any) ([]byte, error)   { return json.Marshal(v) }
func (jsonBenchCodec) Unmarshal(b []byte, v any) error { return json.Unmarshal(b, v) }

func init() { encoding.RegisterCodec(jsonBenchCodec{}) }

type benchMsg struct{ Data []byte }

type benchService interface {
	Echo(context.Context, *benchMsg) (*benchMsg, error)
}

type benchImpl struct{}

func (benchImpl) Echo(_ context.Context, in *benchMsg) (*benchMsg, error) {
	return &benchMsg{Data: in.Data}, nil
}

var benchDesc = grpc.ServiceDesc{
	ServiceName: "bench.BenchService",
	HandlerType: (*benchService)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "Echo",
		Handler: func(srv any, ctx context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
			req := new(benchMsg)
			if err := dec(req); err != nil {
				return nil, err
			}
			return srv.(benchService).Echo(ctx, req)
		},
	}},
}

func startClassicGRPC(b *testing.B) (*grpc.ClientConn, func()) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	s := grpc.NewServer(grpc.ForceServerCodec(jsonBenchCodec{}))
	s.RegisterService(&benchDesc, benchImpl{})
	go func() { _ = s.Serve(lis) }()

	cc, err := grpc.NewClient(lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.ForceCodec(jsonBenchCodec{})),
	)
	if err != nil {
		b.Fatal(err)
	}
	return cc, func() {
		_ = cc.Close()
		s.Stop()
		_ = lis.Close()
	}
}

func startHomaGRPC(b *testing.B) (*homagrpc.ClientConn, func()) {
	s, err := homagrpc.NewServer("127.0.0.1:0", 10*time.Second)
	if err != nil {
		b.Fatal(err)
	}
	s.RegisterService(&benchDesc, benchImpl{})

	cc, err := homagrpc.Dial(s.LocalAddrs()...)
	if err != nil {
		b.Fatal(err)
	}
	return cc, func() {
		_ = cc.Close()
		s.Close()
	}
}

func BenchmarkTransport_PayloadSizes(b *testing.B) {
	sizes := []struct {
		name string
		size int
	}{
		{"Small_256B_Unscheduled", 256},
		{"Medium_4KB_Boundary", 4096},
		{"Large_32KB_Scheduled_SRPT", 32 * 1024},
	}

	for _, sc := range sizes {
		payload := make([]byte, sc.size)
		req := &benchMsg{Data: payload}

		b.Run("ClassicGRPC_"+sc.name, func(b *testing.B) {
			cc, cleanup := startClassicGRPC(b)
			defer cleanup()
			b.SetBytes(int64(sc.size * 2))
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				var resp benchMsg
				for pb.Next() {
					ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					err := cc.Invoke(ctx, "/bench.BenchService/Echo", req, &resp)
					cancel()
					if err != nil {
						b.Error(err)
						return
					}
				}
			})
		})

		b.Run("HomaGRPC_"+sc.name, func(b *testing.B) {
			cc, cleanup := startHomaGRPC(b)
			defer cleanup()
			b.SetBytes(int64(sc.size * 2))
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				var resp benchMsg
				for pb.Next() {
					ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					err := cc.Invoke(ctx, "/bench.BenchService/Echo", req, &resp)
					cancel()
					if err != nil {
						b.Error(err)
						return
					}
				}
			})
		})
	}
}

func BenchmarkTailLatency_MixedWorkload(b *testing.B) {
	smallReq := &benchMsg{Data: make([]byte, 256)}
	largeReq := &benchMsg{Data: make([]byte, 128*1024)}

	runMixed := func(b *testing.B, invoke func(context.Context, *benchMsg, *benchMsg) error) {
		stopBg := make(chan struct{})
		var bgWG sync.WaitGroup
		for i := 0; i < 4; i++ {
			bgWG.Add(1)
			go func() {
				defer bgWG.Done()
				var rep benchMsg
				for {
					select {
					case <-stopBg:
						return
					default:
						ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
						_ = invoke(ctx, largeReq, &rep)
						cancel()
					}
				}
			}()
		}

		var mu sync.Mutex
		var latencies []time.Duration

		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var rep benchMsg
			var local []time.Duration
			for pb.Next() {
				t0 := time.Now()
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				err := invoke(ctx, smallReq, &rep)
				cancel()
				if err == nil {
					local = append(local, time.Since(t0))
				}
			}
			mu.Lock()
			latencies = append(latencies, local...)
			mu.Unlock()
		})
		b.StopTimer()

		close(stopBg)
		bgWG.Wait()

		if len(latencies) > 0 {
			sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
			p50 := latencies[len(latencies)*50/100]
			p99 := latencies[len(latencies)*99/100]
			b.ReportMetric(float64(p50.Microseconds()), "p50_us")
			b.ReportMetric(float64(p99.Microseconds()), "p99_us")
		}
	}

	b.Run("ClassicGRPC_MixedTraffic", func(b *testing.B) {
		cc, cleanup := startClassicGRPC(b)
		defer cleanup()
		runMixed(b, func(ctx context.Context, req, rep *benchMsg) error {
			return cc.Invoke(ctx, "/bench.BenchService/Echo", req, rep)
		})
	})

	b.Run("HomaGRPC_MixedTraffic", func(b *testing.B) {
		cc, cleanup := startHomaGRPC(b)
		defer cleanup()
		runMixed(b, func(ctx context.Context, req, rep *benchMsg) error {
			return cc.Invoke(ctx, "/bench.BenchService/Echo", req, rep)
		})
	})
}

func Example_printSummary() {
	fmt.Println("Homa-gRPC benchmark suite ready")
	// Output: Homa-gRPC benchmark suite ready
}
