package lokiquery

import (
	"context"
	"errors"
	"fmt"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"golang.org/x/sync/errgroup"

	"github.com/grafana/loki/v3/pkg/chunkenc"
	lokichunk "github.com/grafana/loki/v3/pkg/storage/chunk"

	"github.com/spiridonov/cowboy/pkg/chunk"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/objstore"
)

// chunkClient is Loki's chunk client over the bucket: the object store half of Loki's chunk fetcher, which asks it for the chunks it has the
// references of. A chunk object is the bytes of Loki's own chunk encoding and nothing more (DESIGN.md 5.7), so the client decodes it with Loki's code,
// and gives the chunk the labels that the index reader saw when it answered with the reference.
type chunkClient struct {
	bucket   objstore.Bucket
	labels   *labelCache
	parallel int
}

func (c *chunkClient) Stop() {}

func (c *chunkClient) PutChunks(context.Context, []lokichunk.Chunk) error {
	return fmt.Errorf("%w: the flush writes chunks, not the querier", ErrNotSupported)
}

func (c *chunkClient) DeleteChunk(context.Context, string, string) error {
	return fmt.Errorf("%w: delete of a chunk", ErrNotSupported)
}

func (c *chunkClient) IsChunkNotFoundErr(err error) bool { return errors.Is(err, objstore.ErrNotFound) }

func (c *chunkClient) IsRetryableErr(error) bool { return false }

// GetChunks reads the chunks' objects, a few at a time, and returns them decoded, in the order they were asked for.
func (c *chunkClient) GetChunks(ctx context.Context, chunks []lokichunk.Chunk) ([]lokichunk.Chunk, error) {
	out := make([]lokichunk.Chunk, len(chunks))
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(max(c.parallel, 1))
	for i := range chunks {
		g.Go(func() error {
			ref := chunks[i].ChunkRef
			lbs, ok := c.labels.get(ref.UserID, ref.Fingerprint)
			if !ok {
				return fmt.Errorf("lokiquery: the labels of stream %016x of %q are not known (the index reader names them before the chunks are read)", ref.Fingerprint, ref.UserID)
			}
			key := chunk.KeyOfMillis(ref.UserID, ids.StreamID(ref.Fingerprint), int64(ref.From), int64(ref.Through), ref.Checksum)
			data, err := c.bucket.Get(gctx, key)
			if err != nil {
				return fmt.Errorf("chunk %s: %w", key, err)
			}
			if err := chunk.VerifyChecksum(data, ref.Checksum); err != nil {
				return fmt.Errorf("chunk %s: %w", key, err)
			}
			mc, err := chunkenc.NewByteChunk(data, chunk.BlockBytes, chunk.TargetBytes)
			if err != nil {
				return fmt.Errorf("chunk %s: %w", key, err)
			}
			out[i] = chunks[i]
			out[i].Metric = labels.NewBuilder(lbs).Set(model.MetricNameLabel, "logs").Labels()
			out[i].Data = chunkenc.NewFacade(mc, chunk.BlockBytes, chunk.TargetBytes)
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return out, nil
}
