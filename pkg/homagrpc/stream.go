package homagrpc

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"homa-grpc/pkg/homa"

	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/metadata"
)

type homaStream struct {
	ctx        context.Context
	cancel     context.CancelFunc
	ep         *homa.Endpoint
	raddr      net.Addr
	codec      encoding.Codec
	method     string
	streamID   uint64
	md         metadata.MD
	writeSeq   uint32
	readSeq    uint32
	lastActive atomic.Int64
	mu         sync.Mutex
	reorder    map[uint32]rpcFrame
	ready      []rpcFrame
	notify     chan struct{}
	remoteDone bool
}

func newHomaStream(ctx context.Context, ep *homa.Endpoint, raddr net.Addr, codec encoding.Codec, method string, sid uint64, md metadata.MD) *homaStream {
	c, cancel := context.WithCancel(ctx)
	s := &homaStream{
		ctx: c, cancel: cancel, ep: ep, raddr: raddr, codec: codec,
		method: method, streamID: sid, md: md,
		reorder: make(map[uint32]rpcFrame), notify: make(chan struct{}, 16),
	}
	s.touch()
	return s
}

func (s *homaStream) touch() { s.lastActive.Store(time.Now().UnixNano()) }

func (s *homaStream) push(f rpcFrame) {
	s.touch()
	s.mu.Lock()
	s.reorder[f.Seq] = f
	for {
		next, ok := s.reorder[s.readSeq]
		if !ok {
			break
		}
		delete(s.reorder, s.readSeq)
		s.readSeq++
		if next.Kind == FrameStreamEnd || next.Kind == FrameError {
			s.remoteDone = true
		}
		s.ready = append(s.ready, next)
	}
	s.mu.Unlock()
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

func (s *homaStream) SendMsg(m any) error {
	s.touch()
	body, err := s.codec.Marshal(m)
	if err != nil {
		return err
	}
	seq := atomic.AddUint32(&s.writeSeq, 1) - 1
	id := s.ep.NextRPCID()
	var md metadata.MD
	if seq == 0 {
		md = s.md
	}
	bp, vec := encodeFrameVec(rpcFrame{
		Kind: FrameStreamMsg, Method: s.method, StreamID: s.streamID,
		Seq: seq, MD: md, Body: body,
	})
	err = s.ep.SendVec(s.ctx, s.raddr, id, vec, false)
	time.AfterFunc(2*time.Second, func() { homa.PutMsgBuf(bp) })
	return err
}

func (s *homaStream) RecvMsg(m any) error {
	for {
		s.mu.Lock()
		if len(s.ready) > 0 {
			f := s.ready[0]
			s.ready = s.ready[1:]
			s.mu.Unlock()
			switch f.Kind {
			case FrameError:
				return fmt.Errorf("remote stream error: %s", f.Err)
			case FrameStreamEnd:
				return io.EOF
			default:
				return s.codec.Unmarshal(f.Body, m)
			}
		}
		if s.remoteDone {
			s.mu.Unlock()
			return io.EOF
		}
		s.mu.Unlock()

		select {
		case <-s.notify:
		case <-s.ctx.Done():
			return s.ctx.Err()
		}
	}
}

func (s *homaStream) CloseSend() error {
	seq := atomic.AddUint32(&s.writeSeq, 1) - 1
	id := s.ep.NextRPCID()
	bp, vec := encodeFrameVec(rpcFrame{Kind: FrameStreamEnd, StreamID: s.streamID, Seq: seq})
	err := s.ep.SendVec(s.ctx, s.raddr, id, vec, false)
	time.AfterFunc(2*time.Second, func() { homa.PutMsgBuf(bp) })
	return err
}

func (s *homaStream) closeWithErr(err error) {
	seq := atomic.AddUint32(&s.writeSeq, 1) - 1
	id := s.ep.NextRPCID()
	kind, errMsg := FrameStreamEnd, ""
	if err != nil {
		kind, errMsg = FrameError, err.Error()
	}
	bp, vec := encodeFrameVec(rpcFrame{Kind: kind, StreamID: s.streamID, Seq: seq, Err: errMsg})
	_ = s.ep.SendVec(context.Background(), s.raddr, id, vec, false)
	time.AfterFunc(2*time.Second, func() { homa.PutMsgBuf(bp) })
}

func (s *homaStream) Header() (metadata.MD, error) { return s.md, nil }
func (s *homaStream) Trailer() metadata.MD         { return nil }
func (s *homaStream) Context() context.Context     { return s.ctx }
func (s *homaStream) SetHeader(metadata.MD) error  { return nil }
func (s *homaStream) SendHeader(metadata.MD) error { return nil }
func (s *homaStream) SetTrailer(metadata.MD)       {}
