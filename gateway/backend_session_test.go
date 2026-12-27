package gateway

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/ipfs/boxo/blockservice"
	"github.com/ipfs/boxo/blockstore"
	chunker "github.com/ipfs/boxo/chunker"
	"github.com/ipfs/boxo/exchange"
	"github.com/ipfs/boxo/exchange/offline"
	"github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/boxo/ipld/unixfs/importer"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"github.com/ipfs/go-datastore"
	dssync "github.com/ipfs/go-datastore/sync"
	"github.com/stretchr/testify/require"
)

// countingExchange serves the blocks of from, and counts its sessions and the
// requests that don't go through one.
type countingExchange struct {
	exchange.Interface
	sessions, outside atomic.Int64
}

func (e *countingExchange) NewSession(context.Context) exchange.Fetcher {
	e.sessions.Add(1)
	return e.Interface
}

func (e *countingExchange) GetBlock(ctx context.Context, c cid.Cid) (blocks.Block, error) {
	e.outside.Add(1)
	return e.Interface.GetBlock(ctx, c)
}

func (e *countingExchange) GetBlocks(ctx context.Context, cs []cid.Cid) (<-chan blocks.Block, error) {
	e.outside.Add(1)
	return e.Interface.GetBlocks(ctx, cs)
}

func newStore() blockstore.Blockstore {
	return blockstore.NewBlockstore(dssync.MutexWrap(datastore.NewMapDatastore()))
}

// A backend can be wrapped in one that doesn't pass on WithContextHint. A
// request's blocks still go through one session.
func TestOneSessionWithoutContextHint(t *testing.T) {
	remote := newStore()
	dag := merkledag.NewDAGService(blockservice.New(remote, offline.Exchange(remote)))
	data := bytes.Repeat([]byte("0123456789abcdef"), 32<<10)
	for i := 0; i < len(data); i += 1024 {
		data[i], data[i+1] = byte(i>>10), byte(i>>18)
	}
	root, err := importer.BuildDagFromReader(dag, chunker.NewSizeSplitter(bytes.NewReader(data), 1024))
	require.NoError(t, err)

	for name, request := range map[string]struct {
		method, query, byteRange string
	}{
		"file":  {method: http.MethodGet},
		"range": {method: http.MethodGet, byteRange: "bytes=200000-300000"},
		"head":  {method: http.MethodHead},
		"block": {method: http.MethodGet, query: "?format=raw"},
		"car":   {method: http.MethodGet, query: "?format=car"},
		"tar":   {method: http.MethodGet, query: "?format=tar"},
	} {
		t.Run(name, func(t *testing.T) {
			ex := &countingExchange{Interface: offline.Exchange(remote)}
			backend, err := NewBlocksBackend(blockservice.New(newStore(), ex))
			require.NoError(t, err)
			// Embedding the interface hides everything else the backend has.
			wrapped := struct{ IPFSBackend }{backend}
			server := httptest.NewServer(NewHandler(Config{DeserializedResponses: true}, wrapped))
			defer server.Close()

			req, err := http.NewRequest(request.method, server.URL+"/ipfs/"+root.Cid().String()+request.query, nil)
			require.NoError(t, err)
			if request.byteRange != "" {
				req.Header.Set("Range", request.byteRange)
			}
			res, err := server.Client().Do(req)
			require.NoError(t, err)
			defer res.Body.Close()
			body, err := io.ReadAll(res.Body)
			require.NoError(t, err)
			require.Less(t, res.StatusCode, 300, string(body))
			switch name {
			case "file":
				require.Equal(t, data, body)
			case "range":
				require.Equal(t, data[200000:300001], body)
			}
			require.Zero(t, ex.outside.Load(), "requests outside a session")
			require.EqualValues(t, 1, ex.sessions.Load(), "sessions")
		})
	}
}
