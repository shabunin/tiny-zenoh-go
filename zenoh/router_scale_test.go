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

	// Nor must it when someone has an interest in the whole fleet, as a
	// zenoh-pico node that publishes to or queries all of it: whether there
	// is any subscriber is known without listing them all.
	for _, c := range []struct {
		name string
		k    declKind
		key  string
	}{
		{"subscriber and fleet publisher", kindSub, "fleet/d%d/desired/**"},
		{"queryable and fleet querier", kindQbl, "fleet/d%d/cmd/**"},
	} {
		t.Run(c.name, func(t *testing.T) {
			compare(t, constant, func(n int) time.Duration {
				s, faces := fleetRouter(n)
				wide := &remoteInterest{mode: protocol.InterestCurrentFuture, aggregate: true, key: "fleet/**",
					opts: protocol.InterestSubscribers | protocol.InterestQueryables}
				s.addInterestLocked(fleetClient(s, "wide"), 1, wide)
				key := fmt.Sprintf(c.key, n-1)
				cost := timePer(func() { s.routerUpdateLocked(c.k, key, faces[n-1], outbox{}) })
				if wide.agg[c.k] == nil {
					t.Fatal("the wide interest was not told")
				}
				return cost
			})
		})
	}

	// A subscriber to the telemetry of all: each publisher has to be told,
	// so 16 times the work for 16 times the clients. Listing all
	// subscribers for each publisher makes it 256 times; those of the mesh
	// (a second fleet, at another router) count as well.
	for _, remote := range []bool{false, true} {
		name := "dashboard"
		if remote {
			name = "dashboard in a mesh"
		}
		t.Run(name, func(t *testing.T) {
			const linear = 70
			compare(t, linear, func(n int) time.Duration {
				s, faces := fleetRouter(n)
				if remote {
					m := &meshState{}
					for k := range m.remote {
						m.remote[k] = map[string]map[string]qInfo{}
					}
					for i := range n {
						key := fmt.Sprintf("other/d%d/desired/**", i)
						m.remote[kindSub][key] = map[string]qInfo{"router": {}}
						m.remoteKeys[kindSub].put(key, struct{}{})
					}
					s.meshes[Region{}] = m
				}
				dash := fleetClient(s, "dashboard")
				return timePer(func() {
					s.sourceAddLocked(kindSub, "fleet/**", false, dash)
					for _, f := range faces {
						s.aggregateUpdateLocked(f, kindSub, "fleet/**", outbox{})
					}
					told := 0
					for _, f := range faces {
						if in := f.router.interests[4]; in.agg[kindSub] != nil {
							told++
							in.agg[kindSub] = nil
						}
						f.outQ = nil
					}
					if told != n {
						t.Fatalf("%d of %d publishers told", told, n)
					}
					s.sourceDelLocked(kindSub, "fleet/**", false, dash)
				})
			})
		})
	}
}

// Finding who wants a message, among all clients, costs the same on keys with
// verbatim chunks as without: no key expression is compiled for it. All of
// them once were: a router with 1000 clients took twice the memory.
func TestVerbatimKeysCostTheSame(t *testing.T) {
	for _, at := range []string{"", "@"} {
		_, faces := fleetRouter(200)
		for i, f := range faces {
			f.subs[1] = fmt.Sprintf("fleet/d%d/%sdesired/**", i, at)
			f.qbls[2] = remoteQueryable{key: fmt.Sprintf("fleet/d%d/%scmd/**", i, at)}
		}
		faces[7].subs[9] = "**/" + at + "desired/**"
		data, query := "fleet/d100/"+at+"desired/x", "fleet/d100/"+at+"cmd/on"
		var subs, qbls int
		per := testing.AllocsPerRun(10, func() {
			subs, qbls = 0, 0
			for _, f := range faces {
				if f.wantsDataLocked(data) {
					subs++
				}
				if f.wantsQueryLocked(query, TargetBestMatching) {
					qbls++
				}
			}
		})
		if subs != 2 || qbls != 1 {
			t.Errorf("%s: %d subscribers, want 2; %s: %d queryables, want 1", data, subs, query, qbls)
		}
		if per != 0 {
			t.Errorf("%s: %v allocations", data, per)
		}
	}
}
