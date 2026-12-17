package keyexpr

import (
	"strings"
	"testing"
)

func TestMatch(t *testing.T) {
	cases := []struct {
		e, key string
		want   bool
	}{
		// single wildcard "*" — exactly one chunk
		{"a/*/c", "a/b/c", true},
		{"a/*/c", "a/xyz/c", true},
		{"a/*/c", "a/b/d/c", false},
		{"a/*/c", "a/c", false},
		// "**" — zero or more chunks
		{"a/**/c", "a/c", true},
		{"a/**/c", "a/b/c", true},
		{"a/**/c", "a/b/d/c", true},
		{"a/**/c", "a/c/d", false},
		{"**", "a/b/c", true},
		{"**", "x", true},
		// "$*" — sub-chunk wildcard
		{"a/b$*", "a/b", true},
		{"a/b$*", "a/because", true},
		{"a/b$*", "a/blue", true},
		{"a/b$*", "a/c", false},
		{"$*/x", "anything/x", true},
		{"a/x$*y", "a/xINNERy", true},
		{"a/x$*y", "a/xy", true},
		{"a/x$*y", "a/xyz", false},
		// exact
		{"a/b/c", "a/b/c", true},
		{"a/b/c", "a/b/d", false},
	}
	for _, c := range cases {
		if got := Match(c.e, c.key); got != c.want {
			t.Errorf("Match(%q, %q) = %v, want %v", c.e, c.key, got, c.want)
		}
	}
}

func TestIntersect(t *testing.T) {
	cases := []struct {
		a, b string
		want bool
	}{
		{"a/*/b", "a/c/b", true},
		{"a/*/b", "a/*/c", false},
		{"a/*/b", "b/*/a", false},
		{"a/**/b", "a/**/b/c", false}, // spec example
		{"a/**/b", "a/x/y/b", true},
		{"**", "any/thing", true},
		{"a/**", "a/b/c", true},
		{"a/**", "b/c", false},
		{"*/*/*", "a/b/c", true},
		{"*/*/*", "a/b", false},
		{"a/b$*", "a/$*c", true},  // "a/bc" matches both
		{"a/b$*", "a/x$*", false}, // chunk 2 must start with both b and x
		{"foo/bar", "foo/bar", true},
		{"foo/bar", "foo/baz", false},
		// intersection is symmetric
		{"a/**/b/c", "a/**/b", false},
	}
	for _, c := range cases {
		if got := Intersect(c.a, c.b); got != c.want {
			t.Errorf("Intersect(%q, %q) = %v, want %v", c.a, c.b, got, c.want)
		}
		if got := Intersect(c.b, c.a); got != c.want {
			t.Errorf("Intersect(%q, %q) [swapped] = %v, want %v", c.b, c.a, got, c.want)
		}
	}
}

func TestInclude(t *testing.T) {
	cases := []struct {
		a, b string
		want bool
	}{
		{"a/*", "a/b", true},
		{"a/b", "a/*", false},
		{"**", "a/b/c", true},
		{"**", "**", true},
		{"a/**/c", "a/x/c", true},
		{"a/**/c", "a/c", true},
		{"a/**", "a/b/c/d", true},
		{"*/**", "a/b/c", true},
		{"a/*", "a/*", true},
		{"a/*/c", "a/**/c", false}, // "*" cannot cover "**"
		{"a/b$*", "a/b", true},
		{"a/b$*", "a/because", true},
		{"a/b$*", "a/c", false},
		{"a/$*", "a/*", true}, // $* and * both match any single non-empty chunk
		{"a/*", "a/$*", true},
	}
	for _, c := range cases {
		if got := Include(c.a, c.b); got != c.want {
			t.Errorf("Include(%q, %q) = %v, want %v", c.a, c.b, got, c.want)
		}
	}
}

func TestIncludeImpliesIntersect(t *testing.T) {
	// If a includes b then a intersects b (b is non-empty language).
	pairs := [][2]string{
		{"a/*", "a/b"}, {"**", "x/y/z"}, {"a/**/c", "a/1/2/c"}, {"*/**", "p/q"},
	}
	for _, p := range pairs {
		if Include(p[0], p[1]) && !Intersect(p[0], p[1]) {
			t.Errorf("Include(%q,%q) but not Intersect", p[0], p[1])
		}
	}
}

func TestValidateAndCanon(t *testing.T) {
	valid := []string{"a", "a/b/c", "a/*/c", "a/**/c", "**", "a/b$*", "*/b", "a/%2A/b"}
	for _, s := range valid {
		if err := Validate(s); err != nil {
			t.Errorf("Validate(%q) = %v, want nil", s, err)
		}
	}
	// "$*/b" and "a/$*" are well-formed but NOT canonical: a lone "$*" chunk
	// must be written "*".
	invalid := []string{"", "/a", "a/", "a//b", "a/**/**", "a/**/*", "$*", "$*/b", "a/b*c", "a/*x"}
	for _, s := range invalid {
		if err := Validate(s); err == nil {
			t.Errorf("Validate(%q) = nil, want error", s)
		}
	}
	canon := map[string]string{
		"a/**/**":           "a/**",
		"a/**/*":            "a/*/**",
		"robot/sensor/**/*": "robot/sensor/*/**",
		"a/$*":              "a/*",
		"a//b":              "a/b",
		"a/**/**/**/b":      "a/**/b",
		"a/b/c":             "a/b/c",
	}
	for in, want := range canon {
		if got := Canonicalize(in); got != want {
			t.Errorf("Canonicalize(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestNewRejectsNonCanon(t *testing.T) {
	if _, err := New("a/**/**"); err == nil {
		t.Errorf("New(non-canonical) = nil error, want ErrNotCanon")
	}
	k, err := New("a/*/c")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if !k.Matches("a/b/c") {
		t.Errorf("Key.Matches failed")
	}
	o := MustNew("a/**/c")
	if !o.Includes(k) {
		t.Errorf("a/**/c should include a/*/c")
	}
}

// Chunks starting with '@' are verbatim: wildcards never cover them.
func TestVerbatim(t *testing.T) {
	for _, c := range []struct {
		a, b        string
		inter, incl bool
	}{
		{"demo/**", "demo/@adv/pub/1/2/_", false, false},
		{"**", "@/router/x", false, false},
		{"demo/*/x", "demo/@adv/x", false, false},
		{"demo/$*/x", "demo/@adv/x", false, false},
		{"demo/@adv/**", "demo/@adv/pub/1/2/_", true, true},
		{"demo/@adv/*/1/2/**", "demo/@adv/pub/1/2/_", true, true},
		{"demo/@adv/**", "demo/@adv/@x", false, false},
		{"@a/**", "@a/b", true, true},
		{"@a/**", "@b/c", false, false},
		{"a/**/@v", "a/b/c/@v", true, true},
		{"a/**", "a/b/**", true, true},
		{"a/**/b", "a/@x/b", false, false},
		// "**" stops at a verbatim chunk, and one before it can't help
		{"**/b", "a/@x/b", false, false},
		{"**/a/**/b", "a/@x/a/b", false, false},
		{"**/@x/**/b", "a/@x/@x/b", false, false},
		{"**/@x/@x/**", "@x/@x/@x/b", false, false},
		{"**/@x/**/b", "a/@x/a/b/b", true, true},
		{"a/**/@x/**", "a/@x", true, true},
		{"**/@x/**", "a/@y/@x/b", false, false},
		// two kinds of keys never overlap, unlike without the '@'
		{"**/@tele/**", "n/s1/d/17/@tele/ev/x", true, true},
		{"**/@ev/**", "n/s1/d/17/@tele/ev/x", false, false},
		// only a leading '@' makes a chunk verbatim, and it does so whatever
		// the pattern around it
		{"*", "a@x", true, true},
		{"**/$*@x", "a/b@x", true, true},
		{"$*x", "@x", false, false},
		{"$*", "@", false, false},
		{"*/@", "a/@", true, true},
	} {
		if got := Intersect(c.a, c.b); got != c.inter {
			t.Errorf("Intersect(%s, %s) = %v", c.a, c.b, got)
		}
		if got := Intersect(c.b, c.a); got != c.inter {
			t.Errorf("Intersect(%s, %s) = %v", c.b, c.a, got)
		}
		if got := Include(c.a, c.b); got != c.incl {
			t.Errorf("Include(%s, %s) = %v", c.a, c.b, got)
		}
	}
	if Match("demo/**", "demo/@adv/x") || !Match("demo/@adv/*", "demo/@adv/x") || Match("*", "@x") {
		t.Error("Match ignores verbatim chunks")
	}
}

// TestConcreteExhaustive compares the fast path for concrete keys with the
// general relations, for every pattern and key of up to 4 chunks.
func TestConcreteExhaustive(t *testing.T) {
	keysOf := func(chunks ...string) []string {
		all, last := []string{}, []string{""}
		for range 4 {
			var next []string
			for _, k := range last {
				for _, c := range chunks {
					next = append(next, strings.TrimPrefix(k+"/"+c, "/"))
				}
			}
			all, last = append(all, next...), next
		}
		return all
	}
	keys := keysOf("a", "b", "@a", "@b")
	split := make([][]string, len(keys))
	pcs := make([][]patChunk, len(keys))
	for i, k := range keys {
		split[i], pcs[i] = strings.Split(k, "/"), compile(k)
	}
	matches := 0
	for _, pat := range keysOf("a", "@a", "@b", "*", "**", "$*a") {
		pc := compile(pat)
		for i, k := range keys {
			want := matchChunks(pc, split[i])
			if want {
				matches++
			}
			if Match(pat, k) != want || Intersect(pat, k) != want || Intersect(k, pat) != want || Include(pat, k) != want {
				t.Fatalf("%q, %q: Match %v, Intersect %v and %v, Include %v, want %v", pat, k,
					Match(pat, k), Intersect(pat, k), Intersect(k, pat), Include(pat, k), want)
			}
			if g := intersectChunks(pc, pcs[i]); g != want {
				t.Fatalf("intersectChunks(%q, %q) = %v, want %v", pat, k, g, want)
			}
		}
	}
	if matches < 1000 {
		t.Errorf("only %d matches", matches)
	}
}

// TestConcreteNoAllocs: a router runs these for each message and declaration,
// so a concrete key must not be compiled, with verbatim chunks or without.
func TestConcreteNoAllocs(t *testing.T) {
	for _, c := range [][2]string{
		{"d/17/cmd/**", "d/17/cmd/on"},
		{"**/tele/**", "n/s1/d/17/tele/t"},
		{"d/17/@cmd/**", "d/17/@cmd/on"},
		{"d/18/@cmd/**", "d/17/@cmd/on"},
		{"**/@tele/**", "n/s1/d/17/@tele/t"},
		{"**/@ev/**", "n/s1/d/17/@tele/t"},
		{"d/$*7/@cmd/*", "d/17/@cmd/on"},
	} {
		for name, f := range map[string]func(){
			"Match":             func() { Match(c[0], c[1]) },
			"Intersect":         func() { Intersect(c[0], c[1]) },
			"Intersect swapped": func() { Intersect(c[1], c[0]) },
			"Include":           func() { Include(c[0], c[1]) },
		} {
			if n := testing.AllocsPerRun(100, f); n != 0 {
				t.Errorf("%s(%s, %s): %v allocations", name, c[0], c[1], n)
			}
		}
	}
}

func TestEmptyKeyAndDoubleWildInclude(t *testing.T) {
	for _, pat := range []string{"*", "**", "a", "$*"} {
		if Match(pat, "") || Match("", pat) || Match("", "") {
			t.Errorf("Match with empty string unexpectedly returned true for %q", pat)
		}
		if Intersect(pat, "") || Intersect("", pat) || Intersect("", "") {
			t.Errorf("Intersect with empty string unexpectedly returned true for %q", pat)
		}
		if Include(pat, "") || Include("", pat) || Include("", "") {
			t.Errorf("Include with empty string unexpectedly returned true for %q", pat)
		}
	}
	if MustNew("*").Matches("") || MustNew("**").Matches("") {
		t.Errorf("Key.Matches(\"\") unexpectedly returned true")
	}
	cases := []struct {
		a, b string
		want bool
	}{
		{"a/*/**", "a/**/b", true},
		{"*/**", "**/b", true},
		{"*/*/**", "**/a/**/b", true},
		{"*/**", "**/@b/c", false},
		{"a/*/**", "a/**", false},
		{"a/*/b", "a/**/b", false},
	}
	for _, c := range cases {
		if got := Include(c.a, c.b); got != c.want {
			t.Errorf("Include(%q, %q) = %v, want %v", c.a, c.b, got, c.want)
		}
	}
}
