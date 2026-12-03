package localstore

import (
	"fmt"
	"math/rand"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/spiridonov/cowboy/pkg/chunk"
	"github.com/spiridonov/cowboy/pkg/ids"
)

// BenchmarkAppend is the appends of a replica of the reference cell: records of 17 lines of about 900 bytes (15 KB) to many streams,
// a record of a slice to each stream, with the writers each taking its own streams, as the worker's appends do.
func BenchmarkAppend(b *testing.B) {
	for _, writers := range []int{1, 2, 4, 8, 16} {
		b.Run(fmt.Sprintf("writers=%d", writers), func(b *testing.B) {
			s, err := Open(filepath.Join(b.TempDir(), "store"), Params{MaxAge: 2 * time.Hour, Window: 12 * time.Hour, TargetBytes: chunk.TargetBytes})
			if err != nil {
				b.Fatal(err)
			}
			const streams = 256
			rng := rand.New(rand.NewSource(1))
			lines := make([][]chunk.Entry, 8)
			for i := range lines {
				lines[i] = sized(1, 17, 900, i%2 == 0, rng)
			}
			seqs := make([]uint64, streams)
			keys := make([]Key, streams) // IDs are hashes: the first two hex digits spread the files over 256 directories
			for i := range keys {
				keys[i] = Key{"t", ids.StreamID(rng.Uint64())}
			}
			b.SetBytes(15 << 10)
			b.ResetTimer()
			var wg sync.WaitGroup
			per := b.N / writers
			for w := 0; w < writers; w++ {
				n := per
				if w == 0 {
					n += b.N - per*writers
				}
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; i < n; i++ {
						id := (i*writers + w) % streams // the streams of a writer are its own: i*writers+w mod streams
						seqs[id]++
						if err := s.Append(keys[id], seqs[id], int64(seqs[id]), lines[i%len(lines)]); err != nil {
							b.Error(err)
							return
						}
					}
				}()
			}
			wg.Wait()
			b.StopTimer()
			_ = s.Close()
		})
	}
}
