package loadgen

// The structured metadata of a line: the pairs that an OTLP collector or Alloy puts next to a line (the pod's UID, the node, the container,
// the line's level and trace), as Loki's push carries them, which are not labels and make no stream. About a fifth of the bytes a large
// production cell receives are structured metadata: 196 B for each line, on top of the 770 B of the line.
//
// A stream either has metadata or does not (MetaShare of the streams do). One that has it has the same attributes of its pod on every
// line, derived from the stream's seed (the pod's UID, the node, the container's ID and the namespace: about 170 B of names and values),
// and a few that change with the line (its level, and, for most lines, the trace and the span). So the lines of a stream repeat most of their
// metadata, as lines do in real data, and compress with it.

import "time"

// pbPair appends a LabelAdapter to the entry being built in the form the push wants it, field 3 of Entry: tag, length, and inside it the name
// (field 1) and the value (field 2). It returns the bytes added without the framing, which is what a limit on metadata counts.
func pbPair(dst []byte, name string, value []byte) ([]byte, int) {
	inner := 1 + varintLen(uint64(len(name))) + len(name) + 1 + varintLen(uint64(len(value))) + len(value)
	dst = append(dst, 0x1a)
	dst = appendVarint(dst, uint64(inner))
	dst = append(dst, 0x0a)
	dst = appendVarint(dst, uint64(len(name)))
	dst = append(dst, name...)
	dst = append(dst, 0x12)
	dst = appendVarint(dst, uint64(len(value)))
	dst = append(dst, value...)
	return dst, len(name) + len(value)
}

// hasMeta says whether the stream whose seed is ctx has structured metadata.
func hasMeta(ctx uint64, share float64) bool { return share > 0 && unit(ctx, 0x6d657461) < share }

// constMeta appends the attributes of the stream's pod, which every line of the stream carries, and says how many bytes of names and values
// they are.
func constMeta(dst []byte, ctx uint64) ([]byte, int) {
	var scratch [64]byte
	var n, k int
	// the pod's UID, 8-4-4-4-12 hex digits
	h := hexOf(scratch[:0], mix(ctx, 1), 16)
	h2 := hexOf(nil, mix(ctx, 2), 16)
	uid := append(append(append(append(append(append(append([]byte(nil), h[:8]...), '-'), h[8:12]...), '-'), h[12:16]...), '-'), h2[:4]...)
	uid = append(append(uid, '-'), h2[4:16]...)
	dst, k = pbPair(dst, "k8s_pod_uid", uid)
	n += k
	// the node, one of a few hundred
	node := mix(ctx, 3) % 400
	nb := append([]byte("ip-10-1-"), appendInt(nil, int(node/250))...)
	nb = append(nb, '-')
	nb = appendInt(nb, int(node%250))
	nb = append(nb, ".ec2.internal"...)
	dst, k = pbPair(dst, "k8s_node_name", nb)
	n += k
	// the container's ID, 40 hex digits
	dst, k = pbPair(dst, "k8s_container_id", hexOf(nil, mix(ctx, 4), 40))
	n += k
	// the namespace
	ns := append([]byte("ns-"), hexOf(nil, mix(ctx, 5)%5000, 6)...)
	dst, k = pbPair(dst, "k8s_namespace_name", ns)
	n += k
	return dst, n
}

// lineMeta appends the pairs that change with the line: its level, and for 60% of the lines a trace and a span.
func (g *gen) lineMeta(dst []byte, ts time.Time) ([]byte, int) {
	var n, k int
	level := "info"
	switch r := g.r.intn(100); {
	case r >= 94:
		level = "error"
	case r >= 86:
		level = "warn"
	case r >= 80:
		level = "debug"
	}
	dst, k = pbPair(dst, "detected_level", []byte(level))
	n += k
	if g.r.intn(10) < 6 {
		var b [32]byte
		dst, k = pbPair(dst, "trace_id", g.r.appendHex(b[:0], 32))
		n += k
		dst, k = pbPair(dst, "span_id", g.r.appendHex(b[:0], 16))
		n += k
	}
	return dst, n
}
