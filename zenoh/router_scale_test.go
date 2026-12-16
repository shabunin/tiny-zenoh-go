package zenoh

import (
	"fmt"
	"testing"
	"time"

	"github.com/shabunin/tiny-zenoh-go/protocol"
)

// routerWithClients is a router session with n attached clients, each with a
// subscriber, a queryable and a token of its own and no interests; no network.
func routerWithClients(n int) (*Session, *face) {
	s := &Session{faces: map[string]*face{}, meshes: map[Region]*meshState{}}
	s.cfg.Mode = ModeRouter
	var last *face
	for i := range n {
		last = &face{s: s, live: true, whatami: protocol.Client, router: newRouterState(),
			region: Region{South: true, Mode: protocol.Client},
			subs:   map[uint32]string{1: fmt.Sprintf("fleet/d%d/desired/**", i)},
			qbls:   map[uint32]remoteQueryable{2: {key: fmt.Sprintf("fleet/d%d/cmd/**", i)}},
			tokens: map[uint32]string{3: fmt.Sprintf("fleet/d%d/alive", i)}}
		s.faces[fmt.Sprint(i)] = last
	}
	return s, last
}

// updateCost is the time one routerUpdateLocked takes: the best of a few
// rounds, each long enough for coarse clocks.
func updateCost(s *Session, k declKind, key string, src *face) time.Duration {
	best := time.Duration(1<<63 - 1)
	for range 5 {
		n, start, took := 0, time.Now(), time.Duration(0)
		for took < 2*time.Millisecond {
			s.routerUpdateLocked(k, key, src, outbox{})
			n++
			took = time.Since(start)
		}
		best = min(best, took/time.Duration(n))
	}
	return best
}

// A declaration or undeclaration nobody is interested in must cost a router
// time in proportion to its faces, not to their square: that made 1000
// clients take 52 s to join, with all other traffic waiting for Session.mu
// meanwhile. Compares two sizes, as absolute times depend on the machine:
// with 8 times the faces, linear work takes about 8 times as long (6 to 11
// measured), quadratic 64 (about 70 measured).
func TestRouterUpdateScales(t *testing.T) {
	const small, factor, limit = 100, 8, 30
	for _, c := range []struct {
		name string
		k    declKind
		key  string
	}{
		{"subscriber", kindSub, "fleet/d%d/desired/**"},
		{"queryable", kindQbl, "fleet/d%d/cmd/**"},
		{"token", kindToken, "fleet/d%d/alive"},
	} {
		for _, gone := range []bool{false, true} {
			name := c.name + " declared"
			if gone {
				name = c.name + " undeclared"
			}
			t.Run(name, func(t *testing.T) {
				cost := func(n int) time.Duration {
					s, src := routerWithClients(n)
					if gone {
						src.subs, src.qbls, src.tokens = nil, nil, nil
					}
					return updateCost(s, c.k, fmt.Sprintf(c.key, n-1), src)
				}
				a, b := cost(small), cost(small*factor)
				ratio := float64(b) / float64(a)
				t.Logf("%d faces: %v, %d faces: %v (%.1f times)", small, a, small*factor, b, ratio)
				if ratio > limit {
					t.Errorf("%d times the faces cost %.1f times as much (limit %d): is every face scanned for every face again?",
						factor, ratio, limit)
				}
			})
		}
	}
}
