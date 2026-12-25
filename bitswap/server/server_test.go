package server

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ipfs/boxo/bitswap/message"
	pb "github.com/ipfs/boxo/bitswap/message/pb"
	bsnet "github.com/ipfs/boxo/bitswap/network"
	blockstore "github.com/ipfs/boxo/blockstore"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	ds "github.com/ipfs/go-datastore"
	dssync "github.com/ipfs/go-datastore/sync"
	"github.com/libp2p/go-libp2p/core/peer"
)

const blockSize = 16 << 10 // one block fills a message

// fakeNet takes what the server sends. A write to a stuck peer waits until the
// server closes, a write to any other takes delay.
type fakeNet struct {
	bsnet.BitSwapNetwork
	stuck func(peer.ID) bool
	delay time.Duration

	mu      sync.Mutex
	calls   int
	got     map[peer.ID]int // blocks written
	begun   map[peer.ID]int // bytes of blocks handed to SendMessage
	writing map[peer.ID]int // calls in progress
	most    map[peer.ID]int // most calls in progress at once
}

func newFakeNet(stuck func(peer.ID) bool) *fakeNet {
	return &fakeNet{stuck: stuck, got: map[peer.ID]int{}, begun: map[peer.ID]int{}, writing: map[peer.ID]int{}, most: map[peer.ID]int{}}
}

func always(peer.ID) bool { return true }
func never(peer.ID) bool  { return false }

func (n *fakeNet) Self() peer.ID                                 { return "self" }
func (n *fakeNet) TagPeer(peer.ID, string, int)                  {}
func (n *fakeNet) UntagPeer(peer.ID, string)                     {}
func (n *fakeNet) DisconnectFrom(context.Context, peer.ID) error { return nil }

func (n *fakeNet) SendMessage(ctx context.Context, p peer.ID, m message.BitSwapMessage) error {
	n.mu.Lock()
	n.calls++
	n.writing[p]++
	n.most[p] = max(n.most[p], n.writing[p])
	for _, b := range m.Blocks() {
		n.begun[p] += len(b.RawData())
	}
	n.mu.Unlock()
	defer func() {
		n.mu.Lock()
		n.writing[p]--
		n.mu.Unlock()
	}()
	if n.stuck(p) {
		<-ctx.Done()
		return ctx.Err()
	}
	time.Sleep(n.delay)
	n.mu.Lock()
	defer n.mu.Unlock()
	n.got[p] += len(m.Blocks())
	return nil
}

// read returns a value of n under its lock.
func (n *fakeNet) read(f func() int) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return f()
}

// waiting is the number of messages that wait for p.
func waiting(s *Server, p peer.ID) int {
	s.sendLk.Lock()
	defer s.sendLk.Unlock()
	if ps := s.sending[p]; ps != nil {
		return len(ps.waiting)
	}
	return 0
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for", what)
		}
	}
}

// newServer serves a store with the returned blocks over net.
func newServer(t *testing.T, net *fakeNet, k int, opts ...Option) (*Server, []cid.Cid) {
	bs := blockstore.NewBlockstore(dssync.MutexWrap(ds.NewMapDatastore()))
	var cs []cid.Cid
	for i := 0; i < k; i++ {
		data := make([]byte, blockSize)
		copy(data, fmt.Sprint(i))
		b := blocks.NewBlock(data)
		if err := bs.Put(context.Background(), b); err != nil {
			t.Fatal(err)
		}
		cs = append(cs, b.Cid())
	}
	s := New(context.Background(), net, bs, append([]Option{WithWantHaveReplaceSize(0)}, opts...)...)
	t.Cleanup(s.Close)
	return s, cs
}

func want(s *Server, p peer.ID, cs []cid.Cid) {
	m := message.New(false)
	for i, c := range cs {
		m.AddEntry(c, int32(len(cs)-i), pb.Message_Wantlist_Block, true)
	}
	s.ReceiveMessage(context.Background(), p, m)
}

// More peers than there are workers take nothing. Another peer is served all
// the same, each stuck one holds no more than its limit and its senders, and
// Close doesn't wait for them.
func TestStuckPeersHoldNobodyUp(t *testing.T) {
	const stuckPeers, perPeer, limit, workers = 16, 200, 16 * blockSize, 8
	net := newFakeNet(func(p peer.ID) bool { return p != "reader" })
	s, cs := newServer(t, net, perPeer+50, MaxOutstandingBytesPerPeer(limit), TaskWorkerCount(workers))

	for i := 0; i < stuckPeers; i++ {
		want(s, peer.ID(fmt.Sprint("stuck", i)), cs[:perPeer])
	}
	time.Sleep(500 * time.Millisecond)
	want(s, "reader", cs[perPeer:])
	eventually(t, "the reader's blocks", func() bool {
		return net.read(func() int { return net.got["reader"] }) == 50
	})
	time.Sleep(200 * time.Millisecond)

	for i := 0; i < stuckPeers; i++ {
		p := peer.ID(fmt.Sprint("stuck", i))
		if k := net.read(func() int { return net.most[p] }); k != workers {
			t.Errorf("%d writes at once for %s", k, p)
		}
		bytes := net.read(func() int { return net.begun[p] })
		s.sendLk.Lock()
		if ps := s.sending[p]; ps != nil {
			for _, env := range ps.waiting {
				for _, b := range env.Message.Blocks() {
					bytes += len(b.RawData())
				}
			}
		}
		s.sendLk.Unlock()
		if bytes > limit+blockSize {
			t.Errorf("%d bytes read for %s", bytes, p)
		}
		// A want is listed until its message is being written.
		if k := len(s.WantlistForPeer(p)); k != perPeer-workers {
			t.Errorf("%d of %d wants of %s are listed", k, perPeer, p)
		}
	}

	calls := net.read(func() int { return net.calls })
	done := make(chan struct{})
	go func() { s.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Close waits for the stuck peers")
	}
	if k := net.read(func() int { return net.calls }); k != calls {
		t.Errorf("%d messages written while closing", k-calls)
	}
}

// A single peer has as many writes at once as there are workers.
func TestFastPeerUsesAllSenders(t *testing.T) {
	const workers = 4
	net := newFakeNet(never)
	net.delay = 20 * time.Millisecond
	s, cs := newServer(t, net, 64, TaskWorkerCount(workers))
	want(s, "p", cs)
	eventually(t, "all blocks", func() bool {
		return net.read(func() int { return net.got["p"] }) == len(cs)
	})
	if k := net.read(func() int { return net.most["p"] }); k != workers {
		t.Errorf("%d writes at once, want %d", k, workers)
	}
	eventually(t, "the senders to exit", func() bool {
		s.sendLk.Lock()
		defer s.sendLk.Unlock()
		return len(s.sending) == 0
	})
}

func TestWantListedUntilWritten(t *testing.T) {
	net := newFakeNet(always)
	s, cs := newServer(t, net, 10, TaskWorkerCount(1))
	want(s, "p", cs)
	eventually(t, "the waiting messages", func() bool { return waiting(s, "p") == len(cs)-1 })
	if k := len(s.WantlistForPeer("p")); k != len(cs)-1 {
		t.Errorf("%d wants listed while %d messages wait", k, len(cs)-1)
	}
}

// What waits for a peer that left is dropped, and the engine is told.
func TestDisconnectDropsQueued(t *testing.T) {
	net := newFakeNet(always)
	s, cs := newServer(t, net, 10, TaskWorkerCount(2))
	want(s, "p", cs)
	eventually(t, "the waiting messages", func() bool { return waiting(s, "p") == len(cs)-2 })

	var sent atomic.Int32
	s.sendLk.Lock()
	for _, env := range s.sending["p"].waiting {
		done := env.Sent
		env.Sent = func() { sent.Add(1); done() }
	}
	s.sendLk.Unlock()

	s.PeerDisconnected("p")
	if k := waiting(s, "p"); k != 0 {
		t.Errorf("%d messages still wait for the peer that left", k)
	}
	if k := sent.Load(); k != int32(len(cs)-2) {
		t.Errorf("Sent was called for %d of %d dropped messages", k, len(cs)-2)
	}
}

// Without a limit on what is in flight to a peer, nothing bounds what would
// wait for it, so the workers write themselves and stop reading.
func TestNoLimitWritesInWorker(t *testing.T) {
	const workers = 8
	net := newFakeNet(always)
	s, cs := newServer(t, net, 40, MaxOutstandingBytesPerPeer(0), TaskWorkerCount(workers))
	want(s, "p", cs)
	eventually(t, "the writes", func() bool {
		return net.read(func() int { return net.writing["p"] }) == workers
	})
	time.Sleep(200 * time.Millisecond)
	if k := waiting(s, "p"); k != 0 {
		t.Errorf("%d messages wait", k)
	}
	if k := len(s.WantlistForPeer("p")); k != len(cs)-workers {
		t.Errorf("%d wants listed, want %d", k, len(cs)-workers)
	}
}
