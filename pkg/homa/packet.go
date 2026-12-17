package homa

import (
	"encoding/binary"
	"net"
	"sync"
	"time"
)

const (
	HeaderSize       = 18
	MaxPacket        = HeaderSize + MaxPayload
	MaxGrants        = 4
	MaxMessageSize   = 4 * 1024 * 1024  // 4 MB max single RPC size
	MaxInflightBytes = 64 * 1024 * 1024 // 64 MB global admission control budget

	PktData   uint8 = 1
	PktGrant  uint8 = 2
	PktResend uint8 = 3
	PktBusy   uint8 = 4
	FlagResp  uint8 = 0x80

	smallBufCap = 8 * 1024
	largeBufCap = 64 * 1024
)

var (
	pktPool = sync.Pool{
		New: func() any {
			b := make([]byte, MaxPacket)
			return &b
		},
	}
	smallMsgPool = sync.Pool{
		New: func() any {
			b := make([]byte, 0, smallBufCap)
			return &b
		},
	}
	largeMsgPool = sync.Pool{
		New: func() any {
			b := make([]byte, 0, largeBufCap)
			return &b
		},
	}
)

func getPktBuf() *[]byte { return pktPool.Get().(*[]byte) }

func putPktBuf(b *[]byte) {
	if b != nil && cap(*b) >= MaxPacket {
		*b = (*b)[:MaxPacket]
		pktPool.Put(b)
	}
}

func GetMsgBuf(size int) *[]byte {
	var bp *[]byte
	if size <= smallBufCap {
		bp = smallMsgPool.Get().(*[]byte)
	} else {
		bp = largeMsgPool.Get().(*[]byte)
	}
	if cap(*bp) < size {
		nb := make([]byte, size)
		return &nb
	}
	*bp = (*bp)[:size]
	return bp
}

func PutMsgBuf(bp *[]byte) {
	if bp == nil {
		return
	}
	c := cap(*bp)
	*bp = (*bp)[:0]
	if c <= smallBufCap {
		smallMsgPool.Put(bp)
	} else if c <= 1024*1024 {
		largeMsgPool.Put(bp)
	}
}

type Packet struct {
	Type     uint8
	Prio     uint8
	IsResp   bool
	RPCID    uint64
	TotalLen uint32
	Offset   uint32
	Payload  []byte
}

func (p Packet) MarshalTo(dst []byte) []byte {
	total := HeaderSize + len(p.Payload)
	dst[0] = p.Type
	dst[1] = p.Prio & 0x7F
	if p.IsResp {
		dst[1] |= FlagResp
	}
	binary.BigEndian.PutUint64(dst[2:10], p.RPCID)
	binary.BigEndian.PutUint32(dst[10:14], p.TotalLen)
	binary.BigEndian.PutUint32(dst[14:18], p.Offset)
	if len(p.Payload) > 0 {
		copy(dst[18:total], p.Payload)
	}
	return dst[:total]
}

func UnmarshalPacket(b []byte) (Packet, bool) {
	if len(b) < HeaderSize {
		return Packet{}, false
	}
	return Packet{
		Type:     b[0],
		Prio:     b[1] & 0x7F,
		IsResp:   (b[1] & FlagResp) != 0,
		RPCID:    binary.BigEndian.Uint64(b[2:10]),
		TotalLen: binary.BigEndian.Uint32(b[10:14]),
		Offset:   binary.BigEndian.Uint32(b[14:18]),
		Payload:  b[18:],
	}, true
}

type outMsg struct {
	rpcID       uint64
	addr        net.Addr
	vec         [][]byte
	total       uint32
	sent, limit uint32
	prio        uint8
	isResp      bool
	updated     time.Time
	expiresAt   int64
	notify      chan struct{}
}

func vecTotalLen(vec [][]byte) uint32 {
	var n uint32
	for _, s := range vec {
		n += uint32(len(s))
	}
	return n
}

func copyVecRange(dst []byte, vec [][]byte, start, end uint32) int {
	written := 0
	var pos uint32
	for _, seg := range vec {
		segLen := uint32(len(seg))
		segEnd := pos + segLen
		if segEnd <= start {
			pos = segEnd
			continue
		}
		if pos >= end {
			break
		}
		from := uint32(0)
		if start > pos {
			from = start - pos
		}
		to := segLen
		if end < segEnd {
			to = end - pos
		}
		written += copy(dst[written:], seg[from:to])
		pos = segEnd
	}
	return written
}

func MarshalVecTo(dst []byte, pType, prio uint8, isResp bool, rpcID uint64, totalLen, offset, length uint32, vec [][]byte) []byte {
	total := HeaderSize + int(length)
	dst[0] = pType
	dst[1] = prio & 0x7F
	if isResp {
		dst[1] |= FlagResp
	}
	binary.BigEndian.PutUint64(dst[2:10], rpcID)
	binary.BigEndian.PutUint32(dst[10:14], totalLen)
	binary.BigEndian.PutUint32(dst[14:18], offset)
	if length > 0 {
		copyVecRange(dst[HeaderSize:total], vec, offset, offset+length)
	}
	return dst[:total]
}
