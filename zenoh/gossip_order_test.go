package zenoh

import (
	"testing"

	"github.com/shabunin/tiny-zenoh-go/protocol"
)

// A gateway hears of a peer from the peer itself, with its links, and from
// the peer's neighbours, without them. Whichever of the two comes first, it
// must end up knowing the peer's other gateways: otherwise it takes itself
// for the only one and both forward the peer's traffic.
func TestSouthGossipRelayedFirst(t *testing.T) {
	zid := func(b byte) ZID { z, _ := protocol.NewZID([]byte{b}); return z }
	us, other, p1, p2 := zid(1), zid(2), zid(3), zid(4)
	for _, relayedFirst := range []bool{false, true} {
		n := newNetworkAs(us, protocol.Router)
		n.singlehop, n.gossip = true, true
		n.nodes[0].gateway = true
		f1, f2 := &face{zid: p1, whatami: protocol.Peer}, &face{zid: p2, whatami: protocol.Peer}
		n.addLink(f1)
		n.addLink(f2)
		own := []linkState{
			{psid: 0, zid: p1, sn: 3, whatami: protocol.Peer, hasWAI: true, hasLoc: true, locators: []string{"tcp/10.0.0.3:1"}, links: []uint64{1, 2}},
			{psid: 1, zid: us, sn: 1, whatami: protocol.Router, hasWAI: true, gateway: true},
			{psid: 2, zid: other, sn: 1, whatami: protocol.Router, hasWAI: true, gateway: true},
		}
		relayed := []linkState{{psid: 7, zid: p1, sn: 3, whatami: protocol.Peer, hasWAI: true, hasLoc: true, locators: []string{"tcp/10.0.0.3:1"}}}
		if relayedFirst {
			n.linkStates(relayed, f2)
			n.linkStates(own, f1)
		} else {
			n.linkStates(own, f1)
			n.linkStates(relayed, f2)
		}
		if got := n.gatewaysOf(p1); len(got) != 2 {
			t.Errorf("relayed first %v: gateways of the peer %v, want both", relayedFirst, got)
		}
	}
}
