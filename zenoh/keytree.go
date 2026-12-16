package zenoh

import "strings"

// keyTree holds values by key expression, arranged so that those that may
// intersect a given one are found without going through them all. Each is
// kept at the node of its literal prefix, the chunks before the first with a
// wildcard: "fleet/d7/cmd/**" at fleet, d7, cmd. Every key an expression
// matches starts with its literal prefix, so two expressions intersect only
// if one's literal prefix starts with the other's: the candidates for an
// expression are on the way to its node and below it.
//
// The zero value is empty and ready to use.
type keyTree[V any] struct {
	root keyNode[V]
}

type keyNode[V any] struct {
	kids map[string]*keyNode[V]
	vals map[string]V // by whole key expression
}

// keyTreeDepth is how many chunks of a literal prefix count: entries with
// longer ones share a node, so that a key of nothing but slashes, which any
// node may declare, doesn't make one node of the tree for each.
const keyTreeDepth = 16

// literalAt returns the chunk of key that starts at i, its depth'th, and
// where the next one starts; ok is false where the literal prefix ends: past
// the last chunk, at one with a wildcard and at keyTreeDepth. Chunks are told apart as package keyexpr does,
// empty ones included: keys from the network are not validated.
func literalAt(key string, i, depth int) (chunk string, next int, ok bool) {
	if key == "" || i > len(key) || depth >= keyTreeDepth {
		return "", i, false
	}
	chunk, next = key[i:], len(key)+1
	if j := strings.IndexByte(chunk, '/'); j >= 0 {
		chunk, next = chunk[:j], i+j+1
	}
	return chunk, next, strings.IndexByte(chunk, '*') < 0
}

// get returns the value of exactly key.
func (t *keyTree[V]) get(key string) (v V, ok bool) {
	n := &t.root
	for i, depth := 0, 0; ; depth++ {
		chunk, next, lit := literalAt(key, i, depth)
		if !lit {
			v, ok = n.vals[key]
			return v, ok
		}
		if n = n.kids[chunk]; n == nil {
			return v, false
		}
		i = next
	}
}

// put sets the value of key.
func (t *keyTree[V]) put(key string, v V) {
	n := &t.root
	for i, depth := 0, 0; ; depth++ {
		chunk, next, lit := literalAt(key, i, depth)
		if !lit {
			break
		}
		kid := n.kids[chunk]
		if kid == nil {
			if n.kids == nil {
				n.kids = map[string]*keyNode[V]{}
			}
			kid = &keyNode[V]{}
			n.kids[chunk] = kid
		}
		n, i = kid, next
	}
	if n.vals == nil {
		n.vals = map[string]V{}
	}
	n.vals[key] = v
}

// del removes key, and the nodes nothing is left under.
func (t *keyTree[V]) del(key string) { t.root.del(key, 0, 0) }

func (n *keyNode[V]) del(key string, i, depth int) {
	chunk, next, lit := literalAt(key, i, depth)
	if !lit {
		delete(n.vals, key)
		if len(n.vals) == 0 {
			n.vals = nil
		}
		return
	}
	kid := n.kids[chunk]
	if kid == nil {
		return
	}
	kid.del(key, next, depth+1)
	if len(kid.vals) == 0 && len(kid.kids) == 0 {
		delete(n.kids, chunk)
		if len(n.kids) == 0 {
			n.kids = nil
		}
	}
}

// candidates calls fn, until it returns false, with every entry that may
// intersect key, which is for fn to check: all that do are among them. ""
// stands for every key, in the tree as well. fn must not change the tree.
func (t *keyTree[V]) candidates(key string, fn func(key string, v V) bool) {
	n := &t.root
	for i, depth := 0, 0; ; depth++ {
		chunk, next, lit := literalAt(key, i, depth)
		if !lit {
			n.walk(fn)
			return
		}
		for k, v := range n.vals {
			if !fn(k, v) {
				return
			}
		}
		if n = n.kids[chunk]; n == nil {
			return
		}
		i = next
	}
}

// above is candidates without what is below key's node: all entries that may
// include key are among them, as an expression with a longer literal prefix
// than key's can't match everything key does.
func (t *keyTree[V]) above(key string, fn func(key string, v V) bool) {
	n := &t.root
	for i, depth := 0, 0; n != nil; depth++ {
		for k, v := range n.vals {
			if !fn(k, v) {
				return
			}
		}
		chunk, next, lit := literalAt(key, i, depth)
		if !lit {
			return
		}
		n, i = n.kids[chunk], next
	}
}

func (n *keyNode[V]) walk(fn func(key string, v V) bool) bool {
	for k, v := range n.vals {
		if !fn(k, v) {
			return false
		}
	}
	for _, kid := range n.kids {
		if !kid.walk(fn) {
			return false
		}
	}
	return true
}
