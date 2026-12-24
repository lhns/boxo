package client

import (
	"context"
	"testing"
	"time"

	bspm "github.com/ipfs/boxo/bitswap/client/internal/peermanager"
	bsmsg "github.com/ipfs/boxo/bitswap/message"
	tn "github.com/ipfs/boxo/bitswap/testnet"
	"github.com/ipfs/boxo/blockstore"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	ds "github.com/ipfs/go-datastore"
	dssync "github.com/ipfs/go-datastore/sync"
	delay "github.com/ipfs/go-ipfs-delay"
	"github.com/ipfs/go-test/random"
	tnet "github.com/libp2p/go-libp2p-testing/net"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"
)

// If a session starts to want a block while a copy of it is being processed, it
// must either get that copy or keep asking for the block.
func TestBlockArrivesWhileRequested(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	net := tn.VirtualNetwork(delay.Fixed(0)).Adapter(tnet.RandIdentityOrFatal(t))
	bs := New(ctx, net, nil, blockstore.NewBlockstore(dssync.MutexWrap(ds.NewMapDatastore())))
	defer bs.Close()

	blk := random.BlocksOfSize(1, 16)[0]
	ks := []cid.Cid{blk.Cid()}
	from := random.Peers(1)[0]
	msg := bsmsg.New(false)
	msg.AddBlock(blk)

	// Request the block after it was found to be unwanted
	session := bs.NewSession(ctx)
	var received <-chan blocks.Block
	queue := &hookQueue{onResponse: func() {
		var err error
		received, err = session.GetBlocks(ctx, ks)
		require.NoError(t, err)
		require.Eventually(t, func() bool { return len(bs.sim.InterestedSessions(ks)) == 1 }, time.Second, time.Millisecond)
	}}
	bs.pm = bspm.New(ctx, func(context.Context, peer.ID) bspm.PeerQueue { return queue }, bspm.BroadcastControl{})
	bs.pm.Connected(from)
	bs.ReceiveMessage(ctx, from, msg)

	select {
	case <-received:
		return // got that copy
	case <-time.After(50 * time.Millisecond):
	}
	require.Len(t, bs.sim.InterestedSessions(ks), 1, "block neither received nor wanted")

	queue.onResponse = func() {}
	bs.ReceiveMessage(ctx, from, msg)
	got, ok := <-received
	require.True(t, ok)
	require.Equal(t, blk.Cid(), got.Cid())
}

// hookQueue calls onResponse while a message is being processed.
type hookQueue struct {
	onResponse func()
}

func (q *hookQueue) ResponseReceived([]cid.Cid)      { q.onResponse() }
func (q *hookQueue) AddBroadcastWantHaves([]cid.Cid) {}
func (q *hookQueue) AddWants([]cid.Cid, []cid.Cid)   {}
func (q *hookQueue) AddCancels([]cid.Cid)            {}
func (q *hookQueue) HasMessage() bool                { return false }
func (q *hookQueue) Startup()                        {}
func (q *hookQueue) Shutdown()                       {}
