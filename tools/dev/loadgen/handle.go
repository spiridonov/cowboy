package loadgen

import (
	"math"
	"time"

	"github.com/golang/snappy"
)

// Request is one push: the body of POST /loki/api/v1/push, Loki's native form (protobuf in snappy), of one tenant.
type Request struct {
	Tenant  string
	Body    []byte
	Streams int
	Lines   int
	Bytes   int // bytes of lines
	// MetaBytes is the bytes of structured metadata, names and values: what Loki counts next to the lines (Bytes + MetaBytes is the rate of its distributors).
	MetaBytes int
}

type entry struct {
	off, end   int32 // the line, in Handle.buf
	moff, mend int32 // the metadata that changes with the line, in Handle.mbuf, already as the push wants it
	mbytes     int32 // the bytes of names and values of that and of the stream's own, which every line of it carries
	ts         int64
}

type slot struct {
	labels  string
	fam     Family
	ctx     uint64 // the stream's seed: what its lines repeat is a function of it
	meta    bool   // the stream has structured metadata
	cmeta   []byte // the metadata every line of the stream carries, as the push wants it
	cbytes  int
	entries []entry
}

// Handle makes the requests of one virtual user: its own random numbers and buffers over the shared pool. It is not safe for use by more
// than one goroutine.
type Handle struct {
	p    *Pool
	r    *rng
	g    gen
	buf  []byte // the lines of the request being made
	mbuf []byte // the metadata of its lines
	slot map[int32]int
	used []slot
	body []byte
	sbuf []byte
	ebuf []byte
	// seeding: the pool's cursor is shared, so these are only scratch
}

// NewHandle makes a handle with its own random numbers: the same seed makes the same requests.
func (p *Pool) NewHandle(seed uint64) *Handle {
	r := newRNG(mix(p.cfg.Seed, seed+1))
	return &Handle{p: p, r: r, g: gen{r: r}, slot: map[int32]int{}}
}

func (h *Handle) reset() {
	h.buf = h.buf[:0]
	h.mbuf = h.mbuf[:0]
	clear(h.slot)
	for i := range h.used {
		h.used[i].entries = h.used[i].entries[:0]
	}
	h.used = h.used[:0]
}

func (h *Handle) slotFor(t *tenant, j int, now time.Time) *slot {
	if i, ok := h.slot[int32(j)]; ok {
		return &h.used[i]
	}
	labels, fam := h.p.labels(t, j, float64(now.UnixNano())/1e9)
	ctx := mix(t.seed, uint64(j*h.p.cfg.Pods+h.p.cfg.Pod)+1<<40)
	i := len(h.used)
	if i < cap(h.used) {
		h.used = h.used[:i+1]
	} else {
		h.used = append(h.used, slot{})
	}
	sl := &h.used[i]
	sl.labels, sl.fam, sl.ctx = labels, fam, ctx
	sl.meta = hasMeta(ctx, h.p.cfg.MetaShare)
	sl.cmeta, sl.cbytes = sl.cmeta[:0], 0
	if sl.meta {
		sl.cmeta, sl.cbytes = constMeta(sl.cmeta, ctx)
	}
	h.slot[int32(j)] = i
	return &h.used[i]
}

// Next makes a push of the size of one of a tenant: the tenant is picked by the number of pushes it makes, its streams by their rates, and
// a stream that is picked gets a few lines (Burst) with timestamps in the last second.
func (h *Handle) Next(now time.Time) Request {
	p := h.p
	t := p.tenants[p.pick.pick(h.r)]
	// a push is a lognormal size around the tenant's (the median is lowered so that the mean is the tenant's)
	size := int(t.reqBytes * math.Exp(0.7*h.r.norm()-0.245))
	size = clampInt(size, 200, 8<<20)
	h.reset()
	total, lines := 0, 0
	nowNs := now.UnixNano()
	for total < size {
		j := t.streamsAlias.pick(h.r)
		s := h.slotFor(t, j, now)
		m := 1 + int(math.Floor(math.Log(1-h.r.float())/math.Log(1-1/p.cfg.Burst+1e-9)))
		if p.cfg.Burst <= 1 {
			m = 1
		}
		ts := nowNs - int64(h.r.float()*1e9)
		for k := 0; k < m && total < size; k++ {
			start := len(h.buf)
			h.g.ctx = s.ctx
			h.buf = h.g.Line(h.buf, s.fam, time.Unix(0, ts))
			e := entry{off: int32(start), end: int32(len(h.buf)), ts: ts}
			h.addMeta(s, &e, time.Unix(0, ts))
			s.entries = append(s.entries, e)
			total += len(h.buf) - start
			lines++
			ts += int64(1+h.r.intn(200)) * 1e6
			if ts > nowNs {
				ts = nowNs
			}
		}
	}
	return h.encode(t, total, lines)
}

// Seed makes the next request of the seeding pass, one line for each stream of a tenant that has not had one, or nil when every stream
// of the pod has. The pass makes the streams known to the cluster before the load starts, as they are in a cell that has run for a while.
func (h *Handle) Seed(now time.Time) *Request {
	p := h.p
	p.seedMu.Lock()
	for p.seedT < len(p.tenants) && p.seedJ >= p.tenants[p.seedT].nOwn {
		p.seedT++
		p.seedJ = 0
	}
	if p.seedT >= len(p.tenants) {
		p.seedMu.Unlock()
		return nil
	}
	t := p.tenants[p.seedT]
	from := p.seedJ
	to := min(from+p.cfg.SeedStreams, t.nOwn)
	p.seedJ = to
	// the pass makes the streams known at a rate, not all at once: each batch takes the time its streams are worth
	at := p.seedAt
	if at.Before(now) {
		at = now
	}
	p.seedAt = at.Add(time.Duration(float64(to-from) / p.cfg.SeedPerSec * float64(time.Second)))
	p.seedMu.Unlock()
	if wait := time.Until(at); wait > 0 {
		time.Sleep(wait)
	}

	h.reset()
	total := 0
	nowNs := now.UnixNano()
	for j := from; j < to; j++ {
		s := h.slotFor(t, j, now)
		start := len(h.buf)
		ts := nowNs - int64(h.r.float()*1e9)
		h.g.ctx = s.ctx
		h.buf = h.g.Line(h.buf, s.fam, time.Unix(0, ts))
		e := entry{off: int32(start), end: int32(len(h.buf)), ts: ts}
		h.addMeta(s, &e, time.Unix(0, ts))
		s.entries = append(s.entries, e)
		total += len(h.buf) - start
	}
	req := h.encode(t, total, to-from)
	return &req
}

// addMeta makes the metadata that changes with a line, when its stream has any, and counts the bytes of it and of the stream's own.
func (h *Handle) addMeta(s *slot, e *entry, ts time.Time) {
	if !s.meta {
		return
	}
	e.moff = int32(len(h.mbuf))
	var n int
	h.mbuf, n = h.g.lineMeta(h.mbuf, ts)
	e.mend = int32(len(h.mbuf))
	e.mbytes = int32(n + s.cbytes)
}

func appendVarint(b []byte, v uint64) []byte {
	for v >= 0x80 {
		b = append(b, byte(v)|0x80)
		v >>= 7
	}
	return append(b, byte(v))
}

// encode writes the PushRequest of Loki's push.proto by hand: streams (1) of labels (1) and entries (2), an entry being a timestamp (1,
// seconds and nanos) and a line (2) and its structured metadata (3, repeated: a name and a value).
func (h *Handle) encode(t *tenant, total, lines int) Request {
	h.body = h.body[:0]
	metaBytes := 0
	for i := range h.used {
		s := &h.used[i]
		h.sbuf = h.sbuf[:0]
		h.sbuf = append(h.sbuf, 0x0a)
		h.sbuf = appendVarint(h.sbuf, uint64(len(s.labels)))
		h.sbuf = append(h.sbuf, s.labels...)
		for _, e := range s.entries {
			h.ebuf = h.ebuf[:0]
			sec, nanos := e.ts/1e9, e.ts%1e9
			tsLen := 1 + varintLen(uint64(sec))
			if nanos != 0 {
				tsLen += 1 + varintLen(uint64(nanos))
			}
			h.ebuf = append(h.ebuf, 0x0a)
			h.ebuf = appendVarint(h.ebuf, uint64(tsLen))
			h.ebuf = append(h.ebuf, 0x08)
			h.ebuf = appendVarint(h.ebuf, uint64(sec))
			if nanos != 0 {
				h.ebuf = append(h.ebuf, 0x10)
				h.ebuf = appendVarint(h.ebuf, uint64(nanos))
			}
			line := h.buf[e.off:e.end]
			h.ebuf = append(h.ebuf, 0x12)
			h.ebuf = appendVarint(h.ebuf, uint64(len(line)))
			h.ebuf = append(h.ebuf, line...)
			if s.meta {
				h.ebuf = append(h.ebuf, s.cmeta...)
				h.ebuf = append(h.ebuf, h.mbuf[e.moff:e.mend]...)
				metaBytes += int(e.mbytes)
			}
			h.sbuf = append(h.sbuf, 0x12)
			h.sbuf = appendVarint(h.sbuf, uint64(len(h.ebuf)))
			h.sbuf = append(h.sbuf, h.ebuf...)
		}
		h.body = append(h.body, 0x0a)
		h.body = appendVarint(h.body, uint64(len(h.sbuf)))
		h.body = append(h.body, h.sbuf...)
	}
	return Request{Tenant: t.id, Body: snappy.Encode(nil, h.body), Streams: len(h.used), Lines: lines, Bytes: total, MetaBytes: metaBytes}
}

func varintLen(v uint64) int {
	n := 1
	for v >= 0x80 {
		v >>= 7
		n++
	}
	return n
}
