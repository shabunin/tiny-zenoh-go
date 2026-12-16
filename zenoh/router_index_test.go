package zenoh

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/shabunin/tiny-zenoh-go/keyexpr"
	"github.com/shabunin/tiny-zenoh-go/protocol"
)

// The router finds whom to tell about a declaration, and who else made it,
// in indexes (Session.sources, wants, told, relays) that must follow every
// change of the faces. These tests put random changes through the real
// handlers, on faces without a network, and after each compare the indexes
// and what the faces were told with a plain look at all faces.

// indexFace adds a live face to s: a client or peer south of it, or a peer
// north of it.
func indexFace(s *Session, n int, whatami protocol.WhatAmI, south bool) *face {
	f := newFace(s)
	f.zid, _ = protocol.NewZID([]byte{byte(n), byte(n >> 8), 1})
	f.whatami = whatami
	if south {
		f.region = Region{South: true, Mode: whatami}
		f.router = newRouterState()
	} else {
		f.push, f.relay = true, newRelayState()
	}
	close(f.ready)
	s.mu.Lock()
	s.faces[string(f.zid.Bytes())] = f
	s.faceLiveLocked(f)
	s.mu.Unlock()
	return f
}

// scanSources is localSourcesLocked by a look at every face.
func scanSources(s *Session, k declKind, key string, dst *face) (present, complete bool) {
	if dst == nil || dst.relay == nil {
		switch k {
		case kindSub:
			for _, sub := range s.subs {
				present = present || sub.remote() && sub.key.String() == key
			}
		case kindQbl:
			for _, q := range s.queryables {
				if q.remote() && q.key.String() == key {
					present, complete = true, complete || q.complete
				}
			}
		case kindToken:
			for _, t := range s.localTokens {
				present = present || t.key == key
			}
		}
	}
	for _, f := range s.faces {
		if !s.sourceVisibleLocked(f, dst) && !echoesOwnLocked(k, f, dst) {
			continue
		}
		switch k {
		case kindSub:
			for _, fk := range f.subs {
				present = present || fk == key
			}
		case kindQbl:
			for _, q := range f.qbls {
				if q.key == key {
					present, complete = true, complete || q.complete
				}
			}
		case kindToken:
			for _, fk := range f.tokens {
				present = present || fk == key
			}
		}
	}
	return present, complete
}

// checkIndexes compares the indexes of s, and what its faces were told, with
// its faces, for all of keys.
func checkIndexes(t *testing.T, s *Session, keys []string) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()

	var sources [nKinds]map[string]map[*face]sourceRef
	for k := range sources {
		sources[k] = map[string]map[*face]sourceRef{}
	}
	count := func(k declKind, key string, complete bool, f *face) {
		if sources[k][key] == nil {
			sources[k][key] = map[*face]sourceRef{}
		}
		ref := sources[k][key][f]
		ref.n++
		if complete {
			ref.complete++
		}
		sources[k][key][f] = ref
	}
	wants := map[string]map[*face]int{}
	relays := 0
	for _, f := range s.faces {
		for _, key := range f.subs {
			count(kindSub, key, false, f)
		}
		for _, q := range f.qbls {
			count(kindQbl, q.key, q.complete, f)
		}
		for _, key := range f.tokens {
			count(kindToken, key, false, f)
		}
		if f.router != nil {
			for _, in := range f.router.interests {
				if wants[in.key] == nil {
					wants[in.key] = map[*face]int{}
				}
				wants[in.key][f]++
			}
		}
		if f.relay != nil {
			relays++
			if _, ok := s.relays[f]; !ok {
				t.Fatalf("north face %s not among the relays", f)
			}
		}
	}
	if len(s.relays) != relays {
		t.Fatalf("%d relays, want %d", len(s.relays), relays)
	}
	for k := range sources {
		n := 0
		s.sources[k].candidates("", func(key string, refs map[*face]sourceRef) bool {
			n++
			if fmt.Sprint(refs) != fmt.Sprint(sources[k][key]) {
				t.Fatalf("sources of kind %d %q: %v, want %v", k, key, refs, sources[k][key])
			}
			return true
		})
		if n != len(sources[k]) {
			t.Fatalf("sources of kind %d: %d keys, want %d", k, n, len(sources[k]))
		}
	}
	n := 0
	s.wants.candidates("", func(key string, faces map[*face]int) bool {
		n++
		if fmt.Sprint(faces) != fmt.Sprint(wants[key]) {
			t.Fatalf("interests in %q: %v, want %v", key, faces, wants[key])
		}
		return true
	})
	if n != len(wants) {
		t.Fatalf("interests in %d keys, want %d", n, len(wants))
	}

	for k := declKind(0); k < nKinds; k++ {
		for _, key := range keys {
			concerned := map[*face]bool{}
			for _, f := range s.concernedLocked(k, key) {
				if concerned[f] {
					t.Fatalf("face listed twice for %q", key)
				}
				concerned[f] = true
			}
			for _, f := range s.faces {
				rs, relay := f.router, false
				if rs == nil {
					rs, relay = f.relay, true
				}
				have := rs.declared[k][key]
				if _, told := s.told[k][key][f]; told != (have != nil) {
					t.Fatalf("kind %d %q: told index says %v, face has %v", k, key, told, have)
				}
				interested := relay || f.futureInterestLocked(k, key)
				aggregate := false
				for _, in := range rs.interests {
					aggregate = aggregate || in.matches(k, key)
				}
				if (have != nil || interested || aggregate) && !concerned[f] {
					t.Fatalf("kind %d %q: a face it concerns is left out", k, key)
				}
				present, complete := scanSources(s, k, key, f)
				if p, c := s.localSourcesLocked(k, key, f); p != present || c != complete {
					t.Fatalf("kind %d %q: sources %v %v, want %v %v", k, key, p, c, present, complete)
				}
				// What the face believes: told of it while it exists and
				// the face wants it, and with the right completeness.
				switch {
				case have != nil && !present:
					t.Fatalf("kind %d %q: gone, but still declared to %s", k, key, f)
				case have == nil && present && interested:
					t.Fatalf("kind %d %q: not declared to %s, which wants it", k, key, f)
				case have != nil && k == kindQbl && have.complete != complete:
					t.Fatalf("queryable %q declared complete=%v, is %v", key, have.complete, complete)
				}
			}
		}
		for _, f := range s.faces {
			if f.router == nil {
				continue
			}
			for _, in := range f.router.interests {
				if !in.aggregate || k == kindToken || in.opts&k.option() == 0 {
					continue
				}
				present, complete := false, false
				for _, key := range keys {
					if !keyexpr.Intersect(key, in.key) {
						continue
					}
					p, c := scanSources(s, k, key, f)
					present = present || p
					complete = complete || k == kindQbl && c && keyexpr.Include(key, in.key)
				}
				if got := in.agg[k]; (got != nil) != present || got != nil && got.complete != complete {
					t.Fatalf("aggregate interest in kind %d %q: declared %+v, want present=%v complete=%v", k, in.key, got, present, complete)
				}
			}
		}
	}
}

// checkMeshKeys checks that the tree of remote keys of each mesh of s has the
// keys of its table.
func checkMeshKeys(t *testing.T, s *Session) (n int) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, m := range s.meshes {
		for k := range m.remote {
			got := 0
			m.remoteKeys[k].candidates("", func(key string, _ struct{}) bool {
				got++
				if len(m.remote[k][key]) == 0 {
					t.Errorf("kind %d: %q left in the tree", k, key)
				}
				return true
			})
			if got != len(m.remote[k]) {
				t.Errorf("kind %d: %d remote keys in the tree, %d in the table", k, got, len(m.remote[k]))
			}
			n += got
		}
	}
	return n
}

// What another router declares, undeclares or loses is found by a zenoh-pico
// style aggregate interest, here through the tree of remote keys.
func TestRouterRemoteKeys(t *testing.T) {
	no := ScoutingConfig{Disable: true}
	a, err := Open(Config{Mode: ModeRouter, Listen: []string{"tcp/127.0.0.1:0"}, Scouting: no})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := Open(Config{Mode: ModeRouter, Listen: []string{}, Connect: a.Locators(), Scouting: no})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	f := indexFace(a, 1, protocol.Client, true)
	in := &remoteInterest{mode: protocol.InterestCurrentFuture, key: "f/d1/x", aggregate: true,
		opts: protocol.InterestSubscribers | protocol.InterestQueryables}
	a.mu.Lock()
	a.addInterestLocked(f, 1, in)
	a.mu.Unlock()
	declared := func(k declKind, complete bool) func() bool {
		return func() bool {
			a.mu.Lock()
			defer a.mu.Unlock()
			return in.agg[k] != nil && in.agg[k].complete == complete
		}
	}
	gone := func(k declKind) func() bool {
		return func() bool {
			a.mu.Lock()
			defer a.mu.Unlock()
			return in.agg[k] == nil
		}
	}
	sub, err := b.DeclareSubscriber("f/**", func(Sample) {})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "a remote subscriber", declared(kindSub, false))
	part, err := b.DeclareQueryable("f/d1/$*x", func(*Query) {}) // matches, not complete
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "a remote queryable", declared(kindQbl, false))
	whole, err := b.DeclareQueryable("f/*/x", func(*Query) {}, WithComplete(true))
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "a complete remote queryable", declared(kindQbl, true))
	if checkMeshKeys(t, a) < 3 {
		t.Error("remote keys missing")
	}
	_ = sub.Undeclare()
	waitFor(t, "the subscriber to go", gone(kindSub))
	_ = whole.Undeclare()
	waitFor(t, "only the incomplete queryable", declared(kindQbl, false))
	checkMeshKeys(t, a)
	_ = part // goes with its router
	_ = b.Close()
	waitFor(t, "the other router's queryable to go", gone(kindQbl))
	if n := checkMeshKeys(t, a); n != 0 {
		t.Errorf("%d remote keys left", n)
	}
	f.teardown()
}

func TestRouterIndexes(t *testing.T) {
	keys := []string{"f/d1/cmd/**", "f/d2/cmd/**", "f/d1/cmd/a", "f/d1/alive", "f/d2/alive", "f/**", "**", "f/*/alive", "g", "*/d1/**", "f/d1/@x"}
	for _, mode := range []Mode{ModeRouter, ModePeer} {
		for seed := range uint64(12) {
			t.Run(fmt.Sprintf("mode%d/%d", mode, seed), func(t *testing.T) {
				r := rand.New(rand.NewPCG(seed, 7))
				s, err := Open(Config{Mode: mode, Listen: []string{}, Scouting: ScoutingConfig{Disable: true}})
				if err != nil {
					t.Fatal(err)
				}
				defer s.Close()
				var faces []*face
				made := 0
				var local []interface{ Undeclare() error }
				pick := func() string { return keys[r.IntN(len(keys))] }
				for range 500 {
					if len(faces) == 0 || len(faces) < 7 && r.IntN(25) == 0 {
						made++
						switch {
						case mode == ModePeer && r.IntN(3) > 0:
							faces = append(faces, indexFace(s, made, protocol.Peer, false))
						case mode == ModeRouter && r.IntN(3) == 0:
							faces = append(faces, indexFace(s, made, protocol.Peer, true))
						default:
							faces = append(faces, indexFace(s, made, protocol.Client, true))
						}
						if f := faces[len(faces)-1]; f.relay != nil {
							s.mu.Lock()
							s.relayedLocked(f, nil) // as snapshotLocked does for it
							s.mu.Unlock()
						}
					}
					i := r.IntN(len(faces))
					f, id, we := faces[i], uint32(r.IntN(5)), protocol.WireExpr{Suffix: pick()}
					decl := func(b protocol.Declaration) { f.handleDeclare(&protocol.Declare{Body: b}) }
					switch r.IntN(12) {
					case 0, 1:
						decl(&protocol.DeclareSubscriber{ID: id, WireExpr: we})
					case 2, 3:
						decl(&protocol.DeclareQueryable{ID: id, WireExpr: we, Complete: r.IntN(2) == 0})
					case 4:
						decl(&protocol.DeclareToken{ID: id, WireExpr: we})
					case 5:
						decl(&protocol.UndeclareSubscriber{ID: id})
					case 6:
						decl(&protocol.UndeclareQueryable{ID: id})
					case 7:
						decl(&protocol.UndeclareToken{ID: id})
					case 8, 9:
						if f.router == nil {
							continue
						}
						in := &protocol.Interest{ID: id, Mode: protocol.InterestCurrentFuture, WireExpr: &we,
							Options: protocol.InterestSubscribers | protocol.InterestQueryables | protocol.InterestTokens}
						switch r.IntN(5) {
						case 0, 1:
							in.Options = protocol.InterestSubscribers | protocol.InterestQueryables | protocol.InterestAggregate
						case 2:
							in.WireExpr = nil // everything
						case 3:
							in.Mode = protocol.InterestFinal
						}
						s.routerInterest(f, in)
					case 10:
						if len(local) > 0 && r.IntN(2) == 0 {
							_ = local[0].Undeclare()
							local = local[1:]
						} else if q, err := s.DeclareQueryable(we.Suffix, func(*Query) {}, WithComplete(r.IntN(2) == 0)); err == nil {
							local = append(local, q)
						}
					case 11:
						if r.IntN(6) == 0 {
							f.teardown()
							faces = append(faces[:i], faces[i+1:]...)
							// Messages may still be handled while a face goes.
							decl(&protocol.DeclareSubscriber{ID: 99, WireExpr: we})
							decl(&protocol.UndeclareQueryable{ID: id})
							if f.router != nil {
								s.routerInterest(f, &protocol.Interest{ID: 98, Mode: protocol.InterestCurrentFuture, WireExpr: &we,
									Options: protocol.InterestSubscribers})
							}
						}
					}
					checkIndexes(t, s, keys)
				}
				for _, f := range faces {
					f.teardown()
				}
				checkIndexes(t, s, keys)
				s.mu.Lock()
				defer s.mu.Unlock()
				if s.wants.root.kids != nil || s.wants.root.vals != nil || len(s.relays) > 0 {
					t.Error("interests or relays left after every face went")
				}
				for k := range s.told {
					if len(s.told[k]) > 0 || s.sources[k].root.kids != nil || s.sources[k].root.vals != nil {
						t.Errorf("kind %d: entries left after every face went", k)
					}
				}
			})
		}
	}
}
