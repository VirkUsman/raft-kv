package raft_test

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/VirkUsman/raft-kv/raft"
)

func TestInitialElection(t *testing.T) {
	c := newCluster(t, 3, 0)
	l := c.waitLeader(c.all())
	term, _ := c.nodes[l].rf.Load().State()
	// With no failures the leader and term stay put.
	time.Sleep(600 * time.Millisecond)
	if l2 := c.leaderAmong(c.all()); l2 != l {
		t.Fatalf("leader moved from %d to %d with no failure", l, l2)
	}
	if term2, _ := c.nodes[l].rf.Load().State(); term2 != term {
		t.Fatalf("term moved from %d to %d with no failure", term, term2)
	}
}

func TestSingleNode(t *testing.T) {
	c := newCluster(t, 1, 0)
	c.waitLeader(c.all())
	c.submit("a", 1)
	c.submit("b", 1)
	if got := c.cmds(0); len(got) != 2 {
		t.Fatalf("got %v", got)
	}
}

// Knock out the leader again and again. The sampler in the harness fails the
// test if two nodes are ever leader in the same term.
func TestOneLeaderPerTermUnderChurn(t *testing.T) {
	c := newCluster(t, 5, 0)
	c.net.SetDropRate(0.05)
	c.net.SetDelay(0, 5*time.Millisecond)
	for round := 0; round < 6; round++ {
		l := c.waitLeader(c.all())
		c.net.Disconnect(l)
		rest := []int{}
		for _, i := range c.all() {
			if i != l {
				rest = append(rest, i)
			}
		}
		c.waitLeader(rest)
		c.net.Connect(l)
	}
	c.mu.Lock()
	terms := len(c.leaders)
	c.mu.Unlock()
	if terms < 6 {
		t.Fatalf("only %d distinct leader terms seen", terms)
	}
}

func TestBasicReplication(t *testing.T) {
	c := newCluster(t, 3, 0)
	c.waitLeader(c.all())
	for i := 0; i < 20; i++ {
		c.submit(cmdName("set", i), 3)
	}
	c.waitConverged()
	if got := c.cmds(0); len(got) != 20 {
		t.Fatalf("want 20 commands, got %d", len(got))
	}
}

func TestConcurrentProposals(t *testing.T) {
	c := newCluster(t, 3, 0)
	l := c.waitLeader(c.all())
	var wg sync.WaitGroup
	const total = 200
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < total/4; i++ {
				if _, _, ok := c.nodes[l].rf.Load().Start([]byte(fmt.Sprintf("g%d-%d", g, i))); !ok {
					t.Errorf("leader %d refused a proposal", l)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	c.waitFor(10*time.Second, "all proposals applied", func() bool {
		return len(c.cmds(0)) == total && len(c.cmds(1)) == total && len(c.cmds(2)) == total
	})
	c.waitConverged()
}

func TestLeaderCrashAndReelection(t *testing.T) {
	c := newCluster(t, 3, 0)
	l1 := c.waitLeader(c.all())
	c.submit("before-1", 3)
	c.submit("before-2", 3)

	c.crash(l1)
	rest := []int{}
	for _, i := range c.all() {
		if i != l1 {
			rest = append(rest, i)
		}
	}
	l2 := c.waitLeader(rest)
	if l2 == l1 {
		t.Fatal("crashed node is still leader")
	}
	c.submit("after-1", 2)
	c.submit("after-2", 2)

	// The old leader comes back from its store and catches up.
	c.start(l1)
	c.submit("after-3", 3)
	c.waitConverged()
	got := c.cmds(l1)
	want := []string{"before-1", "before-2", "after-1", "after-2", "after-3"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("restarted node has %v, want %v", got, want)
	}
}

func TestRestartAllNodes(t *testing.T) {
	c := newCluster(t, 3, 0)
	c.waitLeader(c.all())
	for i := 0; i < 5; i++ {
		c.submit(cmdName("x", i), 3)
	}
	for i := range c.nodes {
		c.crash(i)
	}
	for i := range c.nodes {
		c.start(i)
	}
	c.waitLeader(c.all())
	c.submit("y", 3)
	c.waitConverged()
	if got := c.cmds(0); len(got) != 6 || got[0] != "x-0" || got[5] != "y" {
		t.Fatalf("after full restart got %v", got)
	}
}

func TestMinorityPartitionCannotCommit(t *testing.T) {
	c := newCluster(t, 5, 0)
	old := c.waitLeader(c.all())
	c.submit("committed", 5)

	// Leader plus one follower on one side, the other three on the other.
	buddy := (old + 1) % 5
	minority := []int{old, buddy}
	majority := []int{}
	for _, i := range c.all() {
		if i != old && i != buddy {
			majority = append(majority, i)
		}
	}
	c.net.Partition(minority, majority)

	// The old leader still thinks it leads and accepts the proposal.
	if _, _, ok := c.nodes[old].rf.Load().Start([]byte("stranded")); !ok {
		t.Fatal("old leader should still accept proposals until it hears of a new term")
	}
	time.Sleep(1200 * time.Millisecond)
	for _, i := range minority {
		if c.has(i, "stranded") {
			t.Fatalf("minority node %d committed without a quorum", i)
		}
	}
	if ci := c.nodes[old].rf.Load().CommitIndex(); ci > 3 {
		t.Fatalf("minority leader advanced commit index to %d", ci)
	}

	// The majority side elects its own leader and keeps going.
	nl := c.waitLeader(majority)
	if nl == old || nl == buddy {
		t.Fatalf("new leader %d is on the minority side", nl)
	}
	c.submit("majority-1", 3)
	c.submit("majority-2", 3)
}

func TestPartitionHealConverges(t *testing.T) {
	c := newCluster(t, 5, 0)
	old := c.waitLeader(c.all())
	c.submit("one", 5)

	buddy := (old + 1) % 5
	majority := []int{}
	for _, i := range c.all() {
		if i != old && i != buddy {
			majority = append(majority, i)
		}
	}
	c.net.Partition([]int{old, buddy}, majority)
	c.nodes[old].rf.Load().Start([]byte("stranded-1"))
	c.nodes[old].rf.Load().Start([]byte("stranded-2"))
	c.waitLeader(majority)
	for i := 0; i < 5; i++ {
		c.submit(cmdName("maj", i), 3)
	}

	c.net.Heal()
	c.submit("after-heal", 5)
	c.waitConverged()
	got := c.cmds(old)
	for _, cmd := range got {
		if cmd == "stranded-1" || cmd == "stranded-2" {
			t.Fatalf("uncommitted entry %q survived the heal: %v", cmd, got)
		}
	}
	if len(got) != 7 {
		t.Fatalf("want 7 commands after heal, got %v", got)
	}
}

func TestSnapshotInstallForLaggingFollower(t *testing.T) {
	c := newCluster(t, 3, 10)
	l := c.waitLeader(c.all())
	lag := (l + 1) % 3
	c.net.Disconnect(lag)

	for i := 0; i < 80; i++ {
		c.submit(cmdName("k", i), 2)
	}
	// Compaction has cut the leader's log well below 80 entries.
	if size := c.nodes[l].rf.Load().LogSize(); size >= 40 {
		t.Fatalf("leader log holds %d entries, compaction did not run", size)
	}

	c.net.Connect(lag)
	c.waitConverged()
	c.nodes[lag].sm.Load().mu.Lock()
	seen := c.nodes[lag].sm.Load().snapsSeen
	c.nodes[lag].sm.Load().mu.Unlock()
	if seen == 0 {
		t.Fatal("lagging follower caught up without an InstallSnapshot")
	}
	if got := c.cmds(lag); len(got) != 80 {
		t.Fatalf("lagging follower has %d commands, want 80", len(got))
	}
}

func TestRestartFromSnapshot(t *testing.T) {
	c := newCluster(t, 3, 5)
	c.waitLeader(c.all())
	for i := 0; i < 30; i++ {
		c.submit(cmdName("s", i), 3)
	}
	c.waitConverged()
	for i := range c.nodes {
		c.crash(i)
	}
	for i := range c.nodes {
		c.start(i)
	}
	c.waitLeader(c.all())
	c.submit("post-restart", 3)
	c.waitConverged()
	if got := c.cmds(0); len(got) != 31 {
		t.Fatalf("got %d commands after restart, want 31", len(got))
	}
}

func TestUnreliableNetwork(t *testing.T) {
	c := newCluster(t, 5, 15)
	c.net.SetDropRate(0.15)
	c.net.SetDelay(1*time.Millisecond, 8*time.Millisecond)
	c.waitLeader(c.all())
	for i := 0; i < 40; i++ {
		c.submit(cmdName("u", i), 3)
	}
	c.net.SetDropRate(0)
	c.net.SetDelay(0, 0)
	c.waitConverged()
}

// Random crashes and partitions while proposals keep arriving. The harness
// checks that no index is ever committed with two different commands.
func TestChaos(t *testing.T) {
	c := newCluster(t, 5, 12)
	rng := rand.New(rand.NewSource(42))
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		n := 0
		for {
			select {
			case <-stop:
				return
			default:
			}
			for _, nd := range c.nodes {
				if nd.alive.Load() {
					nd.rf.Load().Start([]byte(cmdName("chaos", n)))
					n++
				}
			}
			time.Sleep(15 * time.Millisecond)
		}
	}()
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		switch rng.Intn(4) {
		case 0:
			i := rng.Intn(5)
			c.crash(i)
			time.Sleep(time.Duration(200+rng.Intn(400)) * time.Millisecond)
			c.start(i)
		case 1:
			perm := rng.Perm(5)
			c.net.Partition(perm[:2], perm[2:])
			time.Sleep(time.Duration(300+rng.Intn(500)) * time.Millisecond)
			c.net.Heal()
		case 2:
			c.net.Disconnect(rng.Intn(5))
			time.Sleep(300 * time.Millisecond)
			c.net.Heal()
		default:
			time.Sleep(200 * time.Millisecond)
		}
	}
	close(stop)
	wg.Wait()
	c.net.Heal()
	for i := range c.nodes {
		if !c.nodes[i].alive.Load() {
			c.start(i)
		}
	}
	c.waitLeader(c.all())
	c.submit("final", 5)
	c.waitConverged()
}

func TestFileStorageRoundTrip(t *testing.T) {
	dir := t.TempDir()
	fs, err := raft.OpenFileStorage(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	fs.SaveHardState(3, 1)
	fs.Append(1, []raft.Entry{{Index: 1, Term: 1, Command: []byte("a")}, {Index: 2, Term: 2}, {Index: 3, Term: 3, Command: []byte("c")}})
	fs.Append(3, []raft.Entry{{Index: 3, Term: 4, Command: []byte("c2")}})
	fs.Close()

	fs, err = raft.OpenFileStorage(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	p := fs.Load()
	if p.Term != 3 || p.VotedFor != 1 || len(p.Log) != 3 || p.Log[2].Term != 4 || string(p.Log[2].Command) != "c2" || p.Log[1].Command != nil {
		t.Fatalf("bad reload: %+v", p)
	}
	fs.SaveSnapshot(2, 2, []byte("snap"), p.Log[2:])
	fs.Append(4, []raft.Entry{{Index: 4, Term: 4, Command: []byte("d")}})
	fs.Close()

	fs, err = raft.OpenFileStorage(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Close()
	p = fs.Load()
	if p.SnapIndex != 2 || string(p.Snapshot) != "snap" || len(p.Log) != 2 || p.Log[1].Index != 4 || p.Term != 3 {
		t.Fatalf("bad reload after snapshot: %+v", p)
	}
}

func TestFileStorageDropsTornTail(t *testing.T) {
	dir := t.TempDir()
	fs, _ := raft.OpenFileStorage(dir, false)
	fs.SaveHardState(2, 0)
	fs.Append(1, []raft.Entry{{Index: 1, Term: 2, Command: []byte("kept")}})
	fs.Append(2, []raft.Entry{{Index: 2, Term: 2, Command: []byte("torn-away")}})
	fs.Close()

	path := dir + "/raft.wal"
	b := mustRead(t, path)
	mustWrite(t, path, b[:len(b)-4]) // cut the last record in half

	fs, err := raft.OpenFileStorage(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Close()
	p := fs.Load()
	if len(p.Log) != 1 || string(p.Log[0].Command) != "kept" {
		t.Fatalf("torn record not dropped: %+v", p.Log)
	}
	// And the file is writable again after the cut.
	fs.Append(2, []raft.Entry{{Index: 2, Term: 2, Command: []byte("again")}})
}
