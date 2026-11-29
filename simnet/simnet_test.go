package simnet

import (
	"testing"
	"time"
)

func echo(method string, args any) (any, bool) { return args, true }

func TestPartitionAndHeal(t *testing.T) {
	n := New(1)
	for i := 0; i < 4; i++ {
		n.Register(i, echo)
	}
	n.Partition([]int{0, 1}, []int{2, 3})
	if _, ok := n.Endpoint(0).Call(1, "x", 1); !ok {
		t.Fatal("same side should connect")
	}
	if _, ok := n.Endpoint(0).Call(2, "x", 1); ok {
		t.Fatal("across the split should fail")
	}
	if _, ok := n.Endpoint(2).Call(0, "x", 1); ok {
		t.Fatal("across the split should fail both ways")
	}
	if _, ok := n.Endpoint(100).Call(2, "x", 1); !ok {
		t.Fatal("a client outside the groups reaches everyone")
	}
	n.Heal()
	if _, ok := n.Endpoint(0).Call(2, "x", 1); !ok {
		t.Fatal("heal should reconnect")
	}
}

func TestDisconnectAndUnregister(t *testing.T) {
	n := New(1)
	n.Register(0, echo)
	n.Register(1, echo)
	n.Disconnect(1)
	if _, ok := n.Endpoint(0).Call(1, "x", 1); ok {
		t.Fatal("disconnected node answered")
	}
	n.Connect(1)
	n.Unregister(1)
	if _, ok := n.Endpoint(0).Call(1, "x", 1); ok {
		t.Fatal("unregistered node answered")
	}
}

func TestDropRate(t *testing.T) {
	n := New(5)
	n.Register(0, echo)
	n.Register(1, echo)
	n.SetDropRate(0.5)
	ok := 0
	const calls = 4000
	for i := 0; i < calls; i++ {
		if _, o := n.Endpoint(0).Call(1, "x", i); o {
			ok++
		}
	}
	// A call needs the request and the reply to survive: about 25%.
	if ok < calls/6 || ok > calls*2/5 {
		t.Fatalf("%d of %d calls succeeded, want about a quarter", ok, calls)
	}
}

func TestDelay(t *testing.T) {
	n := New(1)
	n.Register(0, echo)
	n.Register(1, echo)
	n.SetDelay(10*time.Millisecond, 10*time.Millisecond)
	t0 := time.Now()
	if _, ok := n.Endpoint(0).Call(1, "x", 1); !ok {
		t.Fatal("call failed")
	}
	if d := time.Since(t0); d < 20*time.Millisecond {
		t.Fatalf("round trip took %v, want at least 20ms", d)
	}
}
