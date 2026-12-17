package main

import (
	"context"
	"fmt"
	"io"
	"time"

	"homa-grpc/pkg/homagrpc"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type Msg struct{ Data []byte }

type DemoService interface {
	Unary(context.Context, *Msg) (*Msg, error)
	Chat(grpc.BidiStreamingServer[Msg, Msg]) error
}

type demoImpl struct{}

func (demoImpl) Unary(ctx context.Context, in *Msg) (*Msg, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	return &Msg{Data: []byte(fmt.Sprintf("ACK %dB (trace=%v)", len(in.Data), md.Get("x-trace-id")))}, nil
}

func (demoImpl) Chat(stream grpc.BidiStreamingServer[Msg, Msg]) error {
	for {
		in, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if err := stream.Send(&Msg{Data: []byte(fmt.Sprintf("StreamEcho %dB", len(in.Data)))}); err != nil {
			return err
		}
	}
}

var DemoDesc = grpc.ServiceDesc{
	ServiceName: "demo.DemoService",
	HandlerType: (*DemoService)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "Unary",
		Handler: func(srv any, ctx context.Context, dec func(any) error, ic grpc.UnaryServerInterceptor) (any, error) {
			req := new(Msg)
			if err := dec(req); err != nil {
				return nil, err
			}
			if ic == nil {
				return srv.(DemoService).Unary(ctx, req)
			}
			return ic(ctx, req, &grpc.UnaryServerInfo{Server: srv, FullMethod: "/demo.DemoService/Unary"},
				func(c context.Context, r any) (any, error) { return srv.(DemoService).Unary(c, r.(*Msg)) })
		},
	}},
	Streams: []grpc.StreamDesc{{
		StreamName:    "Chat",
		ClientStreams: true,
		ServerStreams: true,
		Handler: func(srv any, stream grpc.ServerStream) error {
			return srv.(DemoService).Chat(&grpc.GenericServerStream[Msg, Msg]{ServerStream: stream})
		},
	}},
}

func main() {
	srv, err := homagrpc.NewServer("127.0.0.1:0", 10*time.Second)
	if err != nil {
		panic(err)
	}
	defer srv.Close()
	srv.RegisterService(&DemoDesc, demoImpl{})

	cc, err := homagrpc.Dial(srv.LocalAddr().String())
	if err != nil {
		panic(err)
	}
	defer cc.Close()

	// 1. Large Unary RPC (64 KB)
	ctx := metadata.AppendToOutgoingContext(context.Background(), "x-trace-id", "homa-001")
	var out Msg
	if err := cc.Invoke(ctx, "/demo.DemoService/Unary", &Msg{Data: make([]byte, 64*1024)}, &out); err != nil {
		panic(err)
	}
	fmt.Println("Unary:", string(out.Data))

	// 2. Bidirectional Streaming
	cs, err := cc.NewStream(context.Background(), &DemoDesc.Streams[0], "/demo.DemoService/Chat")
	if err != nil {
		panic(err)
	}
	for i := 0; i < 3; i++ {
		_ = cs.SendMsg(&Msg{Data: make([]byte, 16*1024)})
		var reply Msg
		_ = cs.RecvMsg(&reply)
		fmt.Println("Stream:", string(reply.Data))
	}
	_ = cs.CloseSend()

	time.Sleep(50 * time.Millisecond)
	fmt.Println("Client Stats:", cc.Stats())
	fmt.Println("Server Stats:", srv.Stats())
}
