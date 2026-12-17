package homagrpc

import (
	"encoding/binary"
	"encoding/json"

	"homa-grpc/pkg/homa"

	"google.golang.org/grpc/encoding"
	_ "google.golang.org/grpc/encoding/proto"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

const (
	FrameUnary     uint8 = 1
	FrameStreamMsg uint8 = 2
	FrameStreamEnd uint8 = 3
	FrameError     uint8 = 4
)

type rpcFrame struct {
	Kind     uint8
	Method   string
	StreamID uint64
	Seq      uint32
	MD       metadata.MD
	Body     []byte
	Err      string
}

func encodeBinaryFramePooled(f rpcFrame) (*[]byte, []byte) {
	var mdPairs [][2]string
	for k, vals := range f.MD {
		for _, v := range vals {
			mdPairs = append(mdPairs, [2]string{k, v})
		}
	}
	size := 1 + 8 + 4 + 2 + len(f.Method) + 2 + 2 + len(f.Err) + len(f.Body)
	for _, p := range mdPairs {
		size += 4 + len(p[0]) + len(p[1])
	}

	bp := homa.GetMsgBuf(size)
	buf := *bp
	buf[0] = f.Kind
	binary.BigEndian.PutUint64(buf[1:9], f.StreamID)
	binary.BigEndian.PutUint32(buf[9:13], f.Seq)

	off := 13
	binary.BigEndian.PutUint16(buf[off:off+2], uint16(len(f.Method)))
	off += 2
	copy(buf[off:], f.Method)
	off += len(f.Method)

	binary.BigEndian.PutUint16(buf[off:off+2], uint16(len(mdPairs)))
	off += 2
	for _, p := range mdPairs {
		binary.BigEndian.PutUint16(buf[off:off+2], uint16(len(p[0])))
		off += 2
		copy(buf[off:], p[0])
		off += len(p[0])
		binary.BigEndian.PutUint16(buf[off:off+2], uint16(len(p[1])))
		off += 2
		copy(buf[off:], p[1])
		off += len(p[1])
	}

	binary.BigEndian.PutUint16(buf[off:off+2], uint16(len(f.Err)))
	off += 2
	copy(buf[off:], f.Err)
	off += len(f.Err)

	copy(buf[off:], f.Body)
	return bp, buf
}

func encodeFrameVec(f rpcFrame) (*[]byte, [][]byte) {
	body := f.Body
	f.Body = nil
	bp, hdr := encodeBinaryFramePooled(f)
	if len(body) == 0 {
		return bp, [][]byte{hdr}
	}
	return bp, [][]byte{hdr, body}
}

func decodeBinaryFrame(b []byte) (rpcFrame, bool) {
	if len(b) < 19 {
		return rpcFrame{}, false
	}
	f := rpcFrame{
		Kind:     b[0],
		StreamID: binary.BigEndian.Uint64(b[1:9]),
		Seq:      binary.BigEndian.Uint32(b[9:13]),
	}
	off := 13
	mlen := int(binary.BigEndian.Uint16(b[off : off+2]))
	off += 2
	if len(b) < off+mlen+2 {
		return rpcFrame{}, false
	}
	f.Method = string(b[off : off+mlen])
	off += mlen

	mdCnt := int(binary.BigEndian.Uint16(b[off : off+2]))
	off += 2
	if mdCnt > 0 {
		f.MD = make(metadata.MD, mdCnt)
		for i := 0; i < mdCnt; i++ {
			if len(b) < off+2 {
				return rpcFrame{}, false
			}
			klen := int(binary.BigEndian.Uint16(b[off : off+2]))
			off += 2
			if len(b) < off+klen+2 {
				return rpcFrame{}, false
			}
			k := string(b[off : off+klen])
			off += klen
			vlen := int(binary.BigEndian.Uint16(b[off : off+2]))
			off += 2
			if len(b) < off+vlen {
				return rpcFrame{}, false
			}
			f.MD.Append(k, string(b[off:off+vlen]))
			off += vlen
		}
	}

	if len(b) < off+2 {
		return rpcFrame{}, false
	}
	elen := int(binary.BigEndian.Uint16(b[off : off+2]))
	off += 2
	if len(b) < off+elen {
		return rpcFrame{}, false
	}
	f.Err = string(b[off : off+elen])
	off += elen
	f.Body = b[off:]
	return f, true
}

type hybridCodec struct{ proto encoding.Codec }

func newHybridCodec() encoding.Codec { return hybridCodec{proto: encoding.GetCodec("proto")} }
func (hybridCodec) Name() string     { return "homa-proto" }
func (c hybridCodec) Marshal(v any) ([]byte, error) {
	if _, ok := v.(proto.Message); ok && c.proto != nil {
		return c.proto.Marshal(v)
	}
	return json.Marshal(v)
}
func (c hybridCodec) Unmarshal(b []byte, v any) error {
	if _, ok := v.(proto.Message); ok && c.proto != nil {
		return c.proto.Unmarshal(b, v)
	}
	return json.Unmarshal(b, v)
}
