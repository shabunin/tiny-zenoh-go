package zenoh

import (
	"fmt"
	"testing"
	"time"

	"github.com/shabunin/tiny-zenoh-go/protocol"
)

// fleetRouter is a router session with n attached clients, each with a
// subscriber, a queryable and a token of its own, and with the interest of a
// zenoh-pico publisher in subscribers to its telemetry; no network.
func fleetRouter(n int) (*Session, []*face) {
	s := &Session{faces: map[string]*face{}, meshes: map[Region]*meshState{}}
	s.cfg.Mode = ModeRouter
	faces := make([]*face, n)
	for i := range faces {
		faces[i] = fleetClient(s, fmt.Sprint(i))
		faces[i].subs[1] = fmt.Sprintf("fleet/d%d/desired/**", i)
		faces[i].qbls[2] = remoteQueryable{key: fmt.Sprintf("fleet/d%d/cmd/**", i)}
		faces[i].tokens[3] = fmt.Sprintf("fleet/d%d/alive", i)
		s.sourceAddLocked(kindSub, faces[i].subs[1], false, faces[i])
		s.sourceAddLocked(kindQbl, faces[i].qbls[2].key, false, faces[i])
		s.sourceAddLocked(kindToken, faces[i].tokens[3], false, faces[i])
		s.addInterestLocked(faces[i], 4, &remoteInterest{mode: protocol.InterestCurrentFuture,
			opts: protocol.InterestSubscribers, aggregate: true, key: fmt.Sprintf("fleet/d%d/telemetry", i)})
	}
	return s, faces
}

func fleetClient(s *Session, name string) *face {
	f := &face{s: s, whatami: protocol.Client, router: newRouterState(),
		region: Region{South: true, Mode: protocol.Client},
		subs:   map[uint32]string{}, qbls: map[uint32]remoteQueryable{}, tokens: map[uint32]string{}}
	s.faces[name] = f
	s.faceLiveLocked(f)
	return f
}

// timePer is the time one call of fn takes: the best of a few rounds, each
// long enough for coarse clocks.
func timePer(fn func()) time.Duration {
	best := time.Duration(1<<63 - 1)
	for range 5 {
		n, start, took := 0, time.Now(), time.Duration(0)
		for took < 2*time.Millisecond {
			fn()
			n++
			took = time.Since(start)
		}
		best = min(best, took/time.Duration(n))
	}
	return best
}

// How the cost of a declaration grows with the number of clients. It once
// grew with the square of it: 1000 clients took 52 s to join, with all other
// traffic waiting for Session.mu meanwhile. Compares two sizes, as absolute
// times depend on the machine; the limits are well above what the work at
// hand takes and well below the next worse growth.
func TestRouterUpdateScales(t *testing.T) {
	const small, factor = 100, 16
	compare := func(t *testing.T, limit float64, cost func(n int) time.Duration) {
		t.Helper()
		a, b := cost(small), cost(small*factor)
		ratio := float64(b) / float64(a)
		t.Logf("%d clients: %v, %d clients: %v (%.1f times)", small, a, small*factor, b, ratio)
		if ratio > limit {
			t.Errorf("%d times the clients cost %.1f times as much (limit %v)", factor, ratio, limit)
		}
	}

	// What concerns only its own client must not cost more in a larger
	// fleet; a look at every face for it takes 16 times as long.
	const constant = 6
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
				compare(t, constant, func(n int) time.Duration {
					s, faces := fleetRouter(n)
					src, key := faces[n-1], fmt.Sprintf(c.key, n-1)
					if gone {
						s.sourceDelLocked(c.k, key, false, src)
					}
					return timePer(func() { s.routerUpdateLocked(c.k, key, src, outbox{}) })
				})
			})
		}
	}
}
