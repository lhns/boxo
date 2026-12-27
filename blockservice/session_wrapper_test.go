package blockservice

import (
	"context"
	"testing"

	"github.com/ipfs/boxo/blockstore"
	"github.com/ipfs/boxo/exchange/offline"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	ds "github.com/ipfs/go-datastore"
	dssync "github.com/ipfs/go-datastore/sync"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// delegating is a BlockService around another one that only passes calls on, as
// content blockers are.
type delegating struct{ BlockService }

// A session embedded for such a wrapper is the one that the service inside uses.
func TestSessionThroughWrapper(t *testing.T) {
	remote := blockstore.NewBlockstore(dssync.MutexWrap(ds.NewMapDatastore()))
	a, b := blocks.NewBlock([]byte("a")), blocks.NewBlock([]byte("b"))
	require.NoError(t, remote.PutMany(context.Background(), []blocks.Block{a, b}))
	ex := &fakeIsNewSessionCreateExchange{ses: offline.Exchange(remote)}
	inner := New(blockstore.NewBlockstore(dssync.MutexWrap(ds.NewMapDatastore())), ex)
	wrapper := &delegating{inner}
	ctx := ContextWithSession(context.Background(), wrapper)

	_, err := wrapper.GetBlock(ctx, a.Cid())
	require.NoError(t, err)
	assert.True(t, ex.newSessionWasCalled, "GetBlock outside the session")
	for range wrapper.GetBlocks(ctx, []cid.Cid{b.Cid()}) {
	}
}
