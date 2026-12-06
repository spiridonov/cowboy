package workers

// noise is n bytes of text that snappy cannot shrink: tests that cut a run by its size need lines whose chunk is as big as they are, and
// the lines of a test are mostly one letter repeated, which a chunk takes a tenth of. The same seed makes the same text.
func noise(n int, seed string) string {
	x := uint64(14695981039346656037)
	for i := 0; i < len(seed); i++ {
		x = (x ^ uint64(seed[i])) * 1099511628211
	}
	b := make([]byte, n)
	for i := range b {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		b[i] = "0123456789abcdef"[x>>60]
	}
	return string(b)
}
