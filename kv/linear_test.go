package kv_test

// A small linearizability checker for a single register, in the style of
// Wing and Gong with memoization. Each key is checked on its own, which is
// sound because operations on different keys do not interact.

type regOp struct {
	call, ret int64
	put       bool
	val       string // value written by a put, or observed by a get
}

type memoKey struct {
	mask uint64
	val  string
}

// linearizable reports whether ops (at most 64) have a sequential order that
// respects real time and in which every get returns the latest put, with ""
// as the initial value.
func linearizable(ops []regOp) bool {
	if len(ops) > 64 {
		panic("too many ops for one key")
	}
	full := uint64(1)<<len(ops) - 1
	if len(ops) == 64 {
		full = ^uint64(0)
	}
	failed := map[memoKey]bool{}
	var search func(mask uint64, cur string) bool
	search = func(mask uint64, cur string) bool {
		if mask == full {
			return true
		}
		k := memoKey{mask, cur}
		if failed[k] {
			return false
		}
		// An op can go next only if no unplaced op finished before it began.
		minRet := int64(1<<62 - 1)
		for i := range ops {
			if mask&(1<<i) == 0 && ops[i].ret < minRet {
				minRet = ops[i].ret
			}
		}
		for i := range ops {
			if mask&(1<<i) != 0 || ops[i].call > minRet {
				continue
			}
			next := cur
			if ops[i].put {
				next = ops[i].val
			} else if ops[i].val != cur {
				continue
			}
			if search(mask|1<<i, next) {
				return true
			}
		}
		failed[k] = true
		return false
	}
	return search(0, "")
}
