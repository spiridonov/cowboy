package localstore

import "sort"

// Sample is the bytes of lines that a stream received in a bucket of time: Bucket is the time of adoption divided by Params.RateBucket.
type Sample struct {
	Bucket int64
	Bytes  int64
}

// hotStream is the buckets that were kept of a stream, in order of bucket.
type hotStream struct{ samples []Sample }

// rate counts plain bytes of lines, adopted at adoptedAt, in the bucket of a stream. A bucket that is over with at least RateFloor bytes in it is
// remembered, so the cost of the measure is two numbers a stream and the buckets of the streams that are fast. s.mu is held for writing.
func (s *Store) rate(k Key, fi *fileInfo, adoptedAt, plain int64) {
	width := int64(s.params.RateBucket)
	if width <= 0 {
		return
	}
	b := adoptedAt / width
	if adoptedAt < 0 && adoptedAt%width != 0 {
		b--
	}
	if fi.rateBucket != b {
		if fi.rateBytes >= s.params.RateFloor && fi.rateBytes > 0 {
			s.remember(k, Sample{fi.rateBucket, fi.rateBytes})
		}
		fi.rateBucket, fi.rateBytes = b, 0
	}
	fi.rateBytes += plain
}

// remember keeps a bucket of a hot stream, and forgets the oldest one when it has RateKeep of them.
func (s *Store) remember(k Key, sm Sample) {
	if s.hot == nil {
		s.hot = map[Key]*hotStream{}
	}
	h := s.hot[k]
	if h == nil {
		h = &hotStream{}
		s.hot[k] = h
	}
	if n := len(h.samples); n > 0 && h.samples[n-1].Bucket >= sm.Bucket {
		return // a record adopted out of order into a bucket that has been remembered: the bucket is not counted twice
	}
	h.samples = append(h.samples, sm)
	if keep := max(s.params.RateKeep, 1); len(h.samples) > keep {
		h.samples = append(h.samples[:0], h.samples[len(h.samples)-keep:]...)
	}
}

// HotStreams calls fn with the remembered buckets of each stream that has any, in order of bucket, and the bucket that its stream is filling
// now, which fn may leave out as it is not over. A stream whose buckets are all older than keepFrom (a bucket number) is forgotten: it has
// not been fast for a while. It returns nothing for a store that does not measure.
func (s *Store) HotStreams(keepFrom int64, fn func(k Key, samples []Sample, filling Sample)) {
	type item struct {
		k       Key
		samples []Sample
		filling Sample
	}
	s.mu.Lock()
	items := make([]item, 0, len(s.hot))
	for k, h := range s.hot {
		if n := len(h.samples); n == 0 || h.samples[n-1].Bucket < keepFrom {
			delete(s.hot, k)
			continue
		}
		it := item{k: k, samples: append([]Sample(nil), h.samples...)}
		if fi := s.index[k.Tenant][k.ID]; fi != nil {
			it.filling = Sample{fi.rateBucket, fi.rateBytes}
		}
		items = append(items, it)
	}
	s.mu.Unlock()
	sort.Slice(items, func(i, j int) bool {
		if items[i].k.Tenant != items[j].k.Tenant {
			return items[i].k.Tenant < items[j].k.Tenant
		}
		return items[i].k.ID < items[j].k.ID
	})
	for _, it := range items {
		fn(it.k, it.samples, it.filling)
	}
}
