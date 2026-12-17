package homa

import (
	"context"
	"net"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/net/ipv4"
)

const (
	shardCount     = 16
	shardMask      = shardCount - 1
	writeBatchSize = 8
)

var waiterPool = sync.Pool{
	New: func() any { return make(chan []byte, 1) },
}

func getWaiter() chan []byte {
	ch := waiterPool.Get().(chan []byte)
	select {
	case <-ch:
	default:
	}
	return ch
}

func putWaiter(ch chan []byte) {
	select {
	case <-ch:
	default:
	}
	waiterPool.Put(ch)
}

type inMsg struct {
	rpcID                uint64
	addr                 net.Addr
	total, rcvd, granted uint32
	bufPtr               *[]byte
	buf                  []byte
	chunks               []uint64
	isResp               bool
	updated              time.Time
}

func newInMsg(rpcID uint64, addr net.Addr, total uint32, isResp bool) *inMsg {
	words := max(1, ((total+MaxPayload-1)/MaxPayload+63)/64)
	bp := GetMsgBuf(int(total))
	return &inMsg{
		rpcID: rpcID, addr: addr, total: total,
		granted: min(total, UnschedSize), bufPtr: bp, buf: *bp,
		chunks: make([]uint64, words), isResp: isResp, updated: time.Now(),
	}
}

func (m *inMsg) hasChunk(off uint32) bool {
	idx := off / MaxPayload
	return int(idx/64) < len(m.chunks) && (m.chunks[idx/64]&(1<<(idx%64))) != 0
}

func (m *inMsg) markChunk(off uint32) {
	idx := off / MaxPayload
	if int(idx/64) < len(m.chunks) {
		m.chunks[idx/64] |= 1 << (idx % 64)
	}
}

type epShard struct {
	mu      sync.Mutex
	in      map[uint64]*inMsg
	out     map[uint64]*outMsg
	waiters map[uint64]chan []byte
}

type RawHandler func(raddr net.Addr, rpcID uint64, payload []byte)

type Endpoint struct {
	conn          net.PacketConn
	pconn         *ipv4.PacketConn
	useBatch      bool
	lastTOS       atomic.Int32
	nextID        uint64
	inflightBytes atomic.Int64
	Metrics       Metrics
	shards        [shardCount]epShard
	rawHandler    RawHandler
	schedWake     chan struct{}
	closed        chan struct{}
	closeOnce     sync.Once
}

func NewEndpoint(addr string, rawHandler RawHandler) (*Endpoint, error) {
	uaddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return nil, err
	}
	conn, err := net.ListenUDP("udp", uaddr)
	if err != nil {
		return nil, err
	}
	_ = conn.SetReadBuffer(1024 * 1024)
	_ = conn.SetWriteBuffer(1024 * 1024)
	return NewEndpointWithConn(conn, rawHandler), nil
}

func NewEndpointWithConn(conn net.PacketConn, rawHandler RawHandler) *Endpoint {
	var pconn *ipv4.PacketConn
	_, isUDP := conn.(*net.UDPConn)
	if isUDP {
		pconn = ipv4.NewPacketConn(conn)
	}
	ep := &Endpoint{
		conn: conn, pconn: pconn, useBatch: isUDP && runtime.GOOS == "linux",
		nextID: 2, rawHandler: rawHandler,
		schedWake: make(chan struct{}, 1), closed: make(chan struct{}),
	}
	for i := range ep.shards {
		ep.shards[i].in = make(map[uint64]*inMsg)
		ep.shards[i].out = make(map[uint64]*outMsg)
		ep.shards[i].waiters = make(map[uint64]chan []byte)
	}
	ep.lastTOS.Store(-1)
	go ep.recvLoop()
	go ep.controlLoop()
	return ep
}

func (ep *Endpoint) shard(id uint64) *epShard   { return &ep.shards[(id>>1)&shardMask] }
func (ep *Endpoint) LocalAddr() net.Addr        { return ep.conn.LocalAddr() }
func (ep *Endpoint) NextRPCID() uint64          { return atomic.AddUint64(&ep.nextID, 2) }
func (ep *Endpoint) SetInitialRPCID(id uint64)  { atomic.StoreUint64(&ep.nextID, id) }
func (ep *Endpoint) Closed() <-chan struct{}    { return ep.closed }
func (ep *Endpoint) SetRawHandler(h RawHandler) { ep.rawHandler = h }

func ReleasePayload(b []byte) {
	if cap(b) > 0 && cap(b) <= 1024*1024 {
		b = b[:0]
		PutMsgBuf(&b)
	}
}

func (ep *Endpoint) setPriorityTOS(prio uint8) {
	if ep.pconn == nil || runtime.GOOS == "darwin" {
		return
	}
	if tos := int32(prio) << 5; ep.lastTOS.Load() != tos {
		if ep.lastTOS.CompareAndSwap(ep.lastTOS.Load(), tos) {
			_ = ep.pconn.SetTOS(int(tos))
		}
	}
}

func (ep *Endpoint) writeDatagram(raw []byte, addr net.Addr) {
	for attempt := 0; attempt < 5; attempt++ {
		if _, err := ep.conn.WriteTo(raw, addr); err == nil {
			return
		}
		runtime.Gosched()
	}
}

func (ep *Endpoint) sendSingle(p Packet, addr net.Addr) {
	ep.setPriorityTOS(p.Prio)
	bufPtr := getPktBuf()
	ep.writeDatagram(p.MarshalTo(*bufPtr), addr)
	putPktBuf(bufPtr)
}

func (ep *Endpoint) Call(ctx context.Context, target net.Addr, req []byte) ([]byte, error) {
	return ep.CallVec(ctx, target, [][]byte{req})
}

func (ep *Endpoint) SendMsg(ctx context.Context, addr net.Addr, id uint64, data []byte, isResp bool) error {
	return ep.SendVec(ctx, addr, id, [][]byte{data}, isResp)
}

func (ep *Endpoint) CallVec(ctx context.Context, target net.Addr, vec [][]byte) ([]byte, error) {
	start := time.Now()
	id := ep.NextRPCID()
	sh := ep.shard(id)
	ch := getWaiter()

	sh.mu.Lock()
	sh.waiters[id] = ch
	sh.mu.Unlock()
	defer func() {
		sh.mu.Lock()
		delete(sh.waiters, id)
		delete(sh.out, id)
		sh.mu.Unlock()
		putWaiter(ch)
	}()

	ep.Metrics.RPCsSent.Add(1)
	if err := ep.sendVecInternal(ctx, target, id, vec, false, true); err != nil {
		return nil, err
	}
	select {
	case resp := <-ch:
		ep.Metrics.RecordLatency(time.Since(start))
		return resp, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (ep *Endpoint) SendVec(ctx context.Context, addr net.Addr, id uint64, vec [][]byte, isResp bool) error {
	return ep.sendVecInternal(ctx, addr, id, vec, isResp, false)
}

func (ep *Endpoint) sendVecInternal(ctx context.Context, addr net.Addr, id uint64, vec [][]byte, isResp, keepOut bool) error {
	total := vecTotalLen(vec)
	sh := ep.shard(id)
	m := &outMsg{
		rpcID: id, addr: addr, vec: vec, total: total,
		limit: min(total, UnschedSize), prio: 7, isResp: isResp,
		updated: time.Now(), notify: make(chan struct{}, 16),
	}
	sh.mu.Lock()
	sh.out[id] = m
	if !keepOut {
		m.expiresAt = time.Now().Add(2 * time.Second).UnixNano()
	}
	sh.mu.Unlock()

	var msgs [writeBatchSize]ipv4.Message
	var bufs [writeBatchSize]*[]byte
	var rawBufs [writeBatchSize][]byte

	for {
		sh.mu.Lock()
		prio, startOff, limit := m.prio, m.sent, m.limit
		if startOff < limit && startOff < total {
			m.sent = min(limit, total)
			m.updated = time.Now()
		}
		endOff := m.sent
		sh.mu.Unlock()

		if startOff < endOff {
			ep.setPriorityTOS(prio)
			for curr := startOff; curr < endOff; {
				n := 0
				for n < writeBatchSize && curr < endOff {
					end := min(curr+MaxPayload, endOff)
					bufs[n] = getPktBuf()
					raw := MarshalVecTo(*bufs[n], PktData, prio, isResp, id, total, curr, end-curr, vec)
					rawBufs[n] = raw
					msgs[n] = ipv4.Message{Buffers: [][]byte{raw}, Addr: addr}
					curr, n = end, n+1
				}

				sentBatch := false
				if ep.useBatch && n > 1 {
					if _, err := ep.pconn.WriteBatch(msgs[:n], 0); err == nil {
						sentBatch = true
					}
				}
				if !sentBatch {
					for i := 0; i < n; i++ {
						ep.writeDatagram(rawBufs[i], addr)
					}
				}

				for i := 0; i < n; i++ {
					putPktBuf(bufs[i])
					rawBufs[i] = nil
				}
			}
		}

		if endOff >= total {
			return nil
		}
		select {
		case <-m.notify:
		case <-ctx.Done():
			return ctx.Err()
		case <-ep.closed:
			return net.ErrClosed
		}
	}
}

func (ep *Endpoint) recvLoop() {
	const rxBufSize = MaxPacket + 256
	buf := make([]byte, rxBufSize)
	for {
		n, raddr, err := ep.conn.ReadFrom(buf)
		if err != nil {
			select {
			case <-ep.closed:
				return
			default:
				continue
			}
		}
		ep.handleRaw(raddr, buf[:n])
	}
}

func (ep *Endpoint) handleRaw(raddr net.Addr, raw []byte) {
	pkt, ok := UnmarshalPacket(raw)
	if !ok {
		return
	}
	switch pkt.Type {
	case PktData:
		ep.onData(raddr, pkt)
	case PktGrant:
		ep.onGrant(pkt)
	case PktResend:
		ep.onResend(raddr, pkt)
	case PktBusy:
		sh := ep.shard(pkt.RPCID)
		sh.mu.Lock()
		if m, ok := sh.in[pkt.RPCID]; ok {
			m.updated = time.Now()
		}
		sh.mu.Unlock()
	}
}

func (ep *Endpoint) onData(addr net.Addr, p Packet) {
	if p.TotalLen == 0 || p.TotalLen > MaxMessageSize {
		ep.Metrics.RejectedBusy.Add(1)
		ep.sendSingle(Packet{Type: PktBusy, Prio: 7, IsResp: p.IsResp, RPCID: p.RPCID}, addr)
		return
	}

	sh := ep.shard(p.RPCID)

	// Single-packet fast path: avoids inMsg, bitset, and sh.in overhead
	if p.Offset == 0 && uint32(len(p.Payload)) == p.TotalLen {
		if p.IsResp {
			sh.mu.Lock()
			delete(sh.out, p.RPCID)
			ch := sh.waiters[p.RPCID]
			delete(sh.waiters, p.RPCID)
			sh.mu.Unlock()
			if ch != nil {
				bp := GetMsgBuf(int(p.TotalLen))
				copy(*bp, p.Payload)
				ep.Metrics.RPCsRecv.Add(1)
				ch <- *bp
			}
			return
		}
		ep.Metrics.RPCsRecv.Add(1)
		if ep.rawHandler != nil {
			bp := GetMsgBuf(int(p.TotalLen))
			copy(*bp, p.Payload)
			ep.rawHandler(addr, p.RPCID, *bp)
		}
		return
	}

	sh.mu.Lock()
	if p.IsResp {
		delete(sh.out, p.RPCID)
	}

	m, exists := sh.in[p.RPCID]
	if !exists {
		if ep.inflightBytes.Add(int64(p.TotalLen)) > MaxInflightBytes {
			ep.inflightBytes.Add(-int64(p.TotalLen))
			sh.mu.Unlock()
			ep.Metrics.RejectedBusy.Add(1)
			ep.sendSingle(Packet{Type: PktBusy, Prio: 7, IsResp: p.IsResp, RPCID: p.RPCID}, addr)
			return
		}
		m = newInMsg(p.RPCID, addr, p.TotalLen, p.IsResp)
		sh.in[p.RPCID] = m
	}

	if !m.hasChunk(p.Offset) && p.Offset+uint32(len(p.Payload)) <= m.total {
		copy(m.buf[p.Offset:], p.Payload)
		m.markChunk(p.Offset)
		m.rcvd += uint32(len(p.Payload))
	}

	m.updated = time.Now()
	complete := m.rcvd >= m.total
	needGrant := !complete && m.granted < m.total && (m.granted-m.rcvd < GrantWindow/2)
	if complete {
		delete(sh.in, p.RPCID)
		ep.inflightBytes.Add(-int64(m.total))
	}
	sh.mu.Unlock()

	if needGrant {
		select {
		case ep.schedWake <- struct{}{}:
		default:
		}
	}
	if !complete {
		return
	}

	ep.Metrics.RPCsRecv.Add(1)
	if m.isResp {
		sh.mu.Lock()
		ch := sh.waiters[m.rpcID]
		delete(sh.waiters, m.rpcID)
		sh.mu.Unlock()
		if ch != nil {
			ch <- m.buf
			return
		}
	}

	if ep.rawHandler != nil {
		ep.rawHandler(m.addr, m.rpcID, m.buf)
	} else {
		PutMsgBuf(m.bufPtr)
	}
}

func (ep *Endpoint) onGrant(p Packet) {
	sh := ep.shard(p.RPCID)
	sh.mu.Lock()
	if m, ok := sh.out[p.RPCID]; ok {
		if p.Offset > m.limit {
			m.limit = p.Offset
		}
		m.prio = p.Prio
		m.updated = time.Now()
		select {
		case m.notify <- struct{}{}:
		default:
		}
	}
	sh.mu.Unlock()
}
func (ep *Endpoint) onResend(addr net.Addr, p Packet) {
	sh := ep.shard(p.RPCID)
	sh.mu.Lock()
	m, ok := sh.out[p.RPCID]
	if !ok || p.Offset >= m.total {
		sh.mu.Unlock()
		return
	}
	if p.Offset >= m.limit {
		ep.Metrics.BusySent.Add(1)
		sh.mu.Unlock()
		ep.sendSingle(Packet{Type: PktBusy, Prio: 7, IsResp: m.isResp, RPCID: m.rpcID}, addr)
		return
	}
	end := min(p.Offset+MaxPayload, m.total)
	bp := getPktBuf()
	raw := MarshalVecTo(*bp, PktData, m.prio, m.isResp, m.rpcID, m.total, p.Offset, end-p.Offset, m.vec)
	prio := m.prio
	sh.mu.Unlock()
	ep.setPriorityTOS(prio)
	ep.writeDatagram(raw, addr)
	putPktBuf(bp)
}
func (ep *Endpoint) controlLoop() {
	ticker := time.NewTicker(100 * time.Microsecond)
	defer ticker.Stop()
	for {
		select {
		case <-ep.closed:
			return
		case <-ep.schedWake:
			ep.runScheduler()
		case <-ticker.C:
			ep.runScheduler()
		}
	}
}
func (ep *Endpoint) runScheduler() {
	resendTO := ep.Metrics.AdaptiveResendTimeout()
	now := time.Now()
	nowNano := now.UnixNano()
	type cand struct {
		rpcID     uint64
		remaining uint32
	}
	type queuedCtrl struct {
		pkt  Packet
		addr net.Addr
	}
	type queuedVec struct {
		prio   uint8
		rpcID  uint64
		total  uint32
		length uint32
		vec    [][]byte
		addr   net.Addr
	}
	var active []cand
	var toSendCtrl []queuedCtrl
	var toSendVec []queuedVec
	for i := range ep.shards {
		sh := &ep.shards[i]
		sh.mu.Lock()
		for id, m := range sh.out {
			if m.expiresAt > 0 && nowNano > m.expiresAt {
				delete(sh.out, id)
				continue
			}
			if !m.isResp && now.Sub(m.updated) > resendTO*2 {
				end := min(uint32(MaxPayload), m.total)
				toSendVec = append(toSendVec, queuedVec{
					prio: 7, rpcID: m.rpcID, total: m.total, length: end, vec: m.vec, addr: m.addr,
				})
				m.updated = now
			}
		}
		for id, m := range sh.in {
			if now.Sub(m.updated) > 5*time.Second {
				delete(sh.in, id)
				ep.inflightBytes.Add(-int64(m.total))
				PutMsgBuf(m.bufPtr)
				continue
			}
			if m.granted < m.total {
				active = append(active, cand{rpcID: m.rpcID, remaining: m.total - m.rcvd})
			}
			if now.Sub(m.updated) > resendTO {
				if m.granted > UnschedSize && m.rcvd < m.granted {
					ep.Metrics.GrantsSent.Add(1)
					toSendCtrl = append(toSendCtrl, queuedCtrl{
						pkt:  Packet{Type: PktGrant, Prio: 7, IsResp: m.isResp, RPCID: m.rpcID, TotalLen: m.total, Offset: m.granted},
						addr: m.addr,
					})
				}
				for off := uint32(0); off < m.granted; off += MaxPayload {
					if !m.hasChunk(off) {
						ep.Metrics.ResendsSent.Add(1)
						toSendCtrl = append(toSendCtrl, queuedCtrl{
							pkt:  Packet{Type: PktResend, Prio: 7, IsResp: m.isResp, RPCID: m.rpcID, Offset: off},
							addr: m.addr,
						})
						m.updated = now
						break
					}
				}
			}
		}
		sh.mu.Unlock()
	}
	if len(active) > 1 {
		sort.Slice(active, func(i, j int) bool {
			return active[i].remaining < active[j].remaining
		})
	}
	for i := 0; i < min(len(active), MaxGrants); i++ {
		sh := ep.shard(active[i].rpcID)
		sh.mu.Lock()
		if m, ok := sh.in[active[i].rpcID]; ok && m.granted-m.rcvd < GrantWindow/2 {
			if next := min(m.rcvd+GrantWindow, m.total); next > m.granted {
				m.granted = next
				ep.Metrics.GrantsSent.Add(1)
				toSendCtrl = append(toSendCtrl, queuedCtrl{
					pkt:  Packet{Type: PktGrant, Prio: uint8(max(1, 7-i)), IsResp: m.isResp, RPCID: m.rpcID, TotalLen: m.total, Offset: m.granted},
					addr: m.addr,
				})
			}
		}
		sh.mu.Unlock()
	}
	for _, item := range toSendVec {
		bp := getPktBuf()
		raw := MarshalVecTo(*bp, PktData, item.prio, false, item.rpcID, item.total, 0, item.length, item.vec)
		ep.setPriorityTOS(item.prio)
		ep.writeDatagram(raw, item.addr)
		putPktBuf(bp)
	}
	for _, item := range toSendCtrl {
		ep.sendSingle(item.pkt, item.addr)
	}
}
func (ep *Endpoint) Close() {
	ep.closeOnce.Do(func() {
		close(ep.closed)
		_ = ep.conn.SetReadDeadline(time.Now())
		_ = ep.conn.Close()
	})
}
