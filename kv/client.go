package kv

import (
	"context"
	"sync"
	"time"
)

// Transport is how a client reaches a server.
type Transport interface {
	Call(to int, method string, args any) (reply any, ok bool)
}

// Client talks to the cluster as one session. A request that gets no answer
// is sent again with the same sequence number, to the next server, and the
// servers run it once. A Client handles one operation at a time.
type Client struct {
	tr      Transport
	servers []int
	id      int64

	mu     sync.Mutex
	seq    int64
	leader int
}

// NewClient returns a client with a session ID that must be unique per client.
func NewClient(tr Transport, servers []int, id int64) *Client {
	return &Client{tr: tr, servers: servers, id: id}
}

func (c *Client) do(ctx context.Context, req Request) (*Response, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	req.ClientID, req.Seq = c.id, c.seq
	for {
		for i := 0; i < len(c.servers); i++ {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			k := (c.leader + i) % len(c.servers)
			r, ok := c.tr.Call(c.servers[k], "KV.Execute", &req)
			if !ok {
				continue
			}
			if resp := r.(*Response); resp.Err == "" {
				c.leader = k
				return resp, nil
			}
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}

// Get returns the value of key, or "" if it is absent.
func (c *Client) Get(ctx context.Context, key string) (string, error) {
	r, err := c.do(ctx, Request{Kind: OpGet, Key: key})
	if err != nil {
		return "", err
	}
	return r.Value, nil
}

// Put sets key to value.
func (c *Client) Put(ctx context.Context, key, value string) error {
	_, err := c.do(ctx, Request{Kind: OpPut, Key: key, Value: value})
	return err
}

// Append adds value to the end of key's current value.
func (c *Client) Append(ctx context.Context, key, value string) error {
	_, err := c.do(ctx, Request{Kind: OpAppend, Key: key, Value: value})
	return err
}

// CAS sets key to value only if it currently equals expect (a missing key
// counts as ""). It reports whether the swap happened.
func (c *Client) CAS(ctx context.Context, key, expect, value string) (bool, error) {
	r, err := c.do(ctx, Request{Kind: OpCAS, Key: key, Expect: expect, Value: value})
	if err != nil {
		return false, err
	}
	return r.OK, nil
}
