package zenoh

import (
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/shabunin/tiny-zenoh-go/keyexpr"
)

// randomKeyExpr makes a short key expression over few chunks, so that many
// of them match each other.
func randomKeyExpr(r *rand.Rand) string {
	chunks := []string{"a", "b", "ab", "@v", "*", "**", "a$*", "$*b"}
	parts := make([]string, 1+r.IntN(4))
	for i := range parts {
		parts[i] = chunks[r.IntN(len(chunks))]
	}
	return keyexpr.Canonicalize(strings.Join(parts, "/"))
}

// checkKeyTree compares t with the map of the same entries: lookups, and that
// candidates and above miss nothing that intersects or includes probe.
func checkKeyTree(t *testing.T, tree *keyTree[int], want map[string]int, probe string) {
	t.Helper()
	collect := func(walk func(string, func(string, int) bool), key string) map[string]int {
		got := map[string]int{}
		walk(key, func(k string, v int) bool {
			if _, twice := got[k]; twice {
				t.Fatalf("%q visited twice for %q", k, key)
			}
			got[k] = v
			return true
		})
		return got
	}
	near, above, all := collect(tree.candidates, probe), collect(tree.above, probe), collect(tree.candidates, "")
	if len(all) != len(want) {
		t.Fatalf("%d entries, want %d", len(all), len(want))
	}
	for k, v := range want {
		if got, ok := tree.get(k); !ok || got != v {
			t.Fatalf("get(%q) = %d, %v, want %d", k, got, ok, v)
		}
		if got, ok := near[k]; keyexpr.Intersect(k, probe) && (!ok || got != v) {
			t.Fatalf("candidates(%q) misses %q", probe, k)
		}
		if got, ok := above[k]; keyexpr.Include(k, probe) && (!ok || got != v) {
			t.Fatalf("above(%q) misses %q", probe, k)
		}
	}
	if _, ok := want[probe]; !ok {
		if _, ok := tree.get(probe); ok {
			t.Fatalf("get(%q) finds what is not there", probe)
		}
	}
}

func TestKeyTree(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for range 200 {
		var tree keyTree[int]
		want := map[string]int{}
		for i := range 60 {
			k := randomKeyExpr(r)
			if r.IntN(20) == 0 {
				k = "" // every key
			}
			if r.IntN(3) == 0 {
				tree.del(k)
				delete(want, k)
			} else {
				tree.put(k, i)
				want[k] = i
			}
			checkKeyTree(t, &tree, want, randomKeyExpr(r))
		}
		for k := range want {
			tree.del(k)
		}
		if tree.root.kids != nil || tree.root.vals != nil {
			t.Fatal("nodes left in an emptied tree")
		}
	}
}

// Literal prefixes beyond keyTreeDepth share nodes and are still told apart.
func TestKeyTreeDeep(t *testing.T) {
	var tree keyTree[int]
	want := map[string]int{}
	deep := strings.Repeat("a/", keyTreeDepth)
	for i, k := range []string{deep + "x", deep + "y/z", deep + "**", deep + "y", strings.Repeat("a/", keyTreeDepth-1) + "a",
		strings.Repeat("a/", keyTreeDepth-2) + "**", strings.Repeat("/", 100000)} {
		tree.put(k, i)
		want[k] = i
		for probe := range want {
			checkKeyTree(t, &tree, want, probe)
		}
	}
	depth := 0
	for n := &tree.root; n != nil; n = n.kids[""] {
		depth++
	}
	if depth > keyTreeDepth+1 {
		t.Fatalf("%d levels of nodes", depth)
	}
}

// Key expressions come from the network: whatever they look like, the tree
// must find what keyexpr says matches.
func FuzzKeyTree(f *testing.F) {
	for _, s := range []string{"a/b/**", "**", "*/b", "a//b", "a/", "/", "/a", "a/$*b/@c", "@x/**", "a/***", "$*"} {
		f.Add(s, "a/b")
		f.Add("a/**/b", s)
	}
	f.Add("//**", "/") // an empty last chunk is a chunk
	f.Fuzz(func(t *testing.T, a, b string) {
		var tree keyTree[int]
		tree.put(a, 1)
		checkKeyTree(t, &tree, map[string]int{a: 1}, b)
		tree.del(b)
		if a != b {
			checkKeyTree(t, &tree, map[string]int{a: 1}, b)
		}
		tree.del(a)
		if tree.root.kids != nil || tree.root.vals != nil {
			t.Fatal("nodes left in an emptied tree")
		}
	})
}
