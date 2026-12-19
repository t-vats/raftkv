package kv_test

import "sort"

// histOp is one completed client operation on a single register.
type histOp struct {
	isWrite bool
	val     string // value written, or value observed by a read ("" + !found => absent)
	found   bool
	call    int64
	ret     int64
}

// linearizable implements the Wing & Gong search (with memoization on the
// set of linearized ops + register state) for a single read/write register.
// It reports whether some total order consistent with real-time precedence
// explains every observed read.
func linearizable(ops []histOp) bool {
	sort.Slice(ops, func(i, j int) bool { return ops[i].call < ops[j].call })
	n := len(ops)
	if n > 62 {
		panic("history too long for bitmask checker")
	}
	type key struct {
		mask  uint64
		val   string
		found bool
	}
	seen := map[key]bool{}
	var dfs func(mask uint64, val string, found bool) bool
	dfs = func(mask uint64, val string, found bool) bool {
		if mask == (1<<n)-1 {
			return true
		}
		k := key{mask, val, found}
		if seen[k] {
			return false
		}
		seen[k] = true
		// An op may be linearized next only if no unlinearized op returned
		// before it was called.
		minRet := int64(1<<62 - 1)
		for i := 0; i < n; i++ {
			if mask&(1<<i) == 0 && ops[i].ret < minRet {
				minRet = ops[i].ret
			}
		}
		for i := 0; i < n; i++ {
			if mask&(1<<i) != 0 || ops[i].call > minRet {
				continue
			}
			o := ops[i]
			if o.isWrite {
				if dfs(mask|1<<i, o.val, true) {
					return true
				}
			} else if o.found == found && (!found || o.val == val) {
				if dfs(mask|1<<i, val, found) {
					return true
				}
			}
		}
		return false
	}
	return dfs(0, "", false)
}
