package decision

import (
	"context"
	"fmt"
	"testing"
	"time"

	blockstore "github.com/ipfs/boxo/blockstore"
	blocks "github.com/ipfs/go-block-format"
	ds "github.com/ipfs/go-datastore"
	dssync "github.com/ipfs/go-datastore/sync"
	"github.com/ipfs/go-peertaskqueue"
	"github.com/ipfs/go-peertaskqueue/peertask"
	"github.com/ipfs/go-peertaskqueue/peertracker"
	"github.com/libp2p/go-libp2p/core/peer"
)

const (
	testLimit     = 64 << 10
	testBlockSize = 16 << 10
)

// taker takes envelopes like the server's workers do: once it has asked for one
// it waits for it, also across calls, or the envelope would be lost.
type taker struct {
	e    *Engine
	open <-chan *Envelope
}

// next is the next envelope, or nil if none comes in time.
func (k *taker) next(wait time.Duration) *Envelope {
	timeout := time.After(wait)
	if k.open == nil {
		select {
		case k.open = <-k.e.Outbox():
		case <-timeout:
			return nil
		}
	}
	select {
	case env := <-k.open:
		k.open = nil
		return env
	case <-timeout:
		return nil
	}
}

// blockNames returns n distinct block contents of testBlockSize.
func blockNames(prefix string, n int) []string {
	names := make([]string, n)
	for i := range names {
		data := make([]byte, testBlockSize)
		copy(data, fmt.Sprintf("%s-%d", prefix, i))
		names[i] = string(data)
	}
	return names
}

func newLimitedEngine(t *testing.T, names []string, opts ...Option) *Engine {
	bs := blockstore.NewBlockstore(dssync.MutexWrap(ds.NewMapDatastore()))
	for _, name := range names {
		if err := bs.Put(context.Background(), blocks.NewBlock([]byte(name))); err != nil {
			t.Fatal(err)
		}
	}
	opts = append([]Option{
		WithScoreLedger(NewTestScoreLedger(shortTerm, nil)),
		WithBlockstoreWorkerCount(4),
		WithMaxOutstandingBytesPerPeer(testLimit),
		WithTaskWorkerCount(1),
	}, opts...)
	e := newEngineForTesting(bs, &fakePeerTagger{}, "localhost", 0, opts...)
	t.Cleanup(func() { e.Close() })
	return e
}

// fillToLimit makes p want the blocks and takes envelopes without ever calling
// Sent, until the engine gives no more.
func fillToLimit(t *testing.T, k *taker, p peer.ID, names []string) []*Envelope {
	t.Helper()
	partnerWantBlocks(k.e, names, p)
	var held []*Envelope
	for {
		env := k.next(300 * time.Millisecond)
		if env == nil {
			break
		}
		if env.Peer != p {
			t.Fatal("unexpected peer", env.Peer)
		}
		held = append(held, env)
	}
	if len(held) == 0 || len(held) == len(names) {
		t.Fatalf("%d envelopes in flight: the limit didn't hold", len(held))
	}
	return held
}

// A peer whose messages are never sent reaches its limit. Once it has waited
// longer than peerStarvationTimeout it is the first in the queue, and the queue
// used to give nobody work while the first one could not take any.
func testPeerAtLimitDoesNotStopOthers(t *testing.T, opts ...Option) {
	stuckNames, otherNames := blockNames("stuck", 16), blockNames("other", 4)
	e := newLimitedEngine(t, append(append([]string{}, stuckNames...), otherNames...), opts...)
	k := &taker{e: e}
	stuck, other := peer.ID("stuck"), peer.ID("other")
	held := fillToLimit(t, k, stuck, stuckNames)

	e.scheduler.recordServedAt(other, time.Now())
	e.scheduler.recordServedAt(stuck, time.Now().Add(-peerStarvationTimeout-time.Second))
	partnerWantBlocks(e, otherNames, other)
	for got := 0; got < len(otherNames); {
		env := k.next(2 * time.Second)
		if env == nil {
			t.Fatalf("the other peer got %d of %d blocks", got, len(otherNames))
		}
		if env.Peer != other {
			t.Fatal("served", env.Peer)
		}
		got += len(env.Message.Blocks())
		env.Sent()
	}

	// When one of its messages is sent, the stuck peer is served again.
	held[0].Sent()
	if env := k.next(2 * time.Second); env == nil || env.Peer != stuck {
		t.Fatal("the peer was not served after it came below its limit")
	}
}

func TestPeerAtLimitDoesNotStopOthers(t *testing.T) {
	testPeerAtLimitDoesNotStopOthers(t)
}

func TestCustomComparatorSkipsAtLimit(t *testing.T) {
	// The comparator that prefers the peer that can't take work.
	testPeerAtLimitDoesNotStopOthers(t, WithTaskComparator(func(a, b *TaskInfo) bool {
		return a.Peer == "stuck" && b.Peer != "stuck"
	}))
}

func TestMarkIsRemoved(t *testing.T) {
	names := blockNames("b", 16)
	e := newLimitedEngine(t, names)
	k := &taker{e: e}
	held := fillToLimit(t, k, "p", names)
	if !e.scheduler.isAtLimit("p") {
		t.Fatal("the peer is at its limit but not marked")
	}
	for _, env := range held {
		env.Sent()
	}
	// It has more wants, so the queue keeps it, and it is below its limit.
	if env := k.next(2 * time.Second); env == nil {
		t.Fatal("not served again")
	}
	if e.scheduler.isAtLimit("p") {
		t.Fatal("still marked after its messages were sent")
	}
}

func TestDisconnectForgetsMark(t *testing.T) {
	stuckNames, otherNames := blockNames("stuck", 8), blockNames("other", 20)
	e := newLimitedEngine(t, append(append([]string{}, stuckNames...), otherNames...))
	k := &taker{e: e}
	fillToLimit(t, k, "stuck", stuckNames)
	e.PeerDisconnected("stuck")

	// The other peer has plenty of work when the first one comes back.
	partnerWantBlocks(e, otherNames, "other")
	env := k.next(2 * time.Second)
	if env == nil || env.Peer != "other" {
		t.Fatal("the other peer was not served")
	}
	env.Sent()
	partnerWantBlocks(e, stuckNames, "stuck")
	// One envelope for the other peer may have been prepared already.
	for i := 0; i < 2; i++ {
		env = k.next(2 * time.Second)
		if env == nil {
			t.Fatal("nothing served")
		}
		env.Sent()
		if env.Peer == "stuck" {
			return
		}
	}
	t.Fatal("the returning peer waits behind the other one")
}

// popTasks relies on this behaviour of go-peertaskqueue. Check it when the
// dependency is updated.
func TestQueueAssumptions(t *testing.T) {
	var last peer.ID // ranks below every other peer
	q := peertaskqueue.New(
		peertaskqueue.IgnoreFreezing(true),
		peertaskqueue.MaxOutstandingWorkPerPeer(10),
		peertaskqueue.PeerComparator(func(a, b *peertracker.PeerTracker) bool {
			if (a.Target() == last) != (b.Target() == last) {
				return b.Target() == last
			}
			return a.Target() == "a"
		}),
	)
	q.PushTasks("a", peertask.Task{Topic: 1, Work: 10}, peertask.Task{Topic: 2, Work: 10})
	q.PushTasks("b", peertask.Task{Topic: 3, Work: 10})

	if p, tasks, _ := q.PopTasks(10); p != "a" || len(tasks) != 1 {
		t.Fatal("expected a task of a", p, len(tasks))
	}
	if p, tasks, pending := q.PopTasks(10); p != "a" || len(tasks) != 0 || pending <= 0 {
		t.Fatal("expected no task and pending work for a peer at its limit", p, len(tasks), pending)
	}
	last = "a"
	q.TasksDone("a")
	if p, tasks, _ := q.PopTasks(10); p != "b" || len(tasks) != 1 {
		t.Fatal("TasksDone without tasks didn't re-sort the peer", p, len(tasks))
	}
}
