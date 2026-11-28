package core

import (
	"slices"
	"sync"
	"sync/atomic"

	"github.com/pion/rtp"
)

//type Packet struct {
//	Payload     []byte
//	Timestamp   uint32 // PTS if DTS == 0 else DTS
//	Composition uint32 // CTS = PTS-DTS (for support B-frames)
//	Sequence    uint16
//}

type Packet = rtp.Packet

// HandlerFunc - process input packets (just like http.HandlerFunc)
type HandlerFunc func(packet *Packet)

// Filter - a decorator for any HandlerFunc
type Filter func(handler HandlerFunc) HandlerFunc

// Node - Receiver or Sender or Filter (transform)
//
// Locking: mu guards childs, snap, fwd, parent and closed of this node and is a
// leaf lock (no callback, no other node lock is taken while it is held, except
// the child's own mu for a moment when a list is handed over). childs is
// copy-on-write: a list that was published is never modified, so a packet that
// is being fanned out keeps a stable snapshot while the graph changes.
type Node struct {
	Codec  *Codec
	Input  HandlerFunc
	Output HandlerFunc

	id     uint32
	childs []*Node
	snap   atomic.Pointer[[]*Node] // lock-free view of childs for the fan-out
	parent *Node
	fwd    *Node // set once the node was retired: late children go to the successor
	closed bool  // Close was called: a migration does not hand this node over
	dead   bool  // terminal: the receiver itself was closed (Receiver.Close), not just left without children
	pinned bool  // a binding receiver (see NewBinding): only Receiver.End ends it, Node.Close never detaches it

	bind    *binding // set on the receiver that owns a group of readers
	relayTo *Node    // immutable destination of a binding attachment

	mu sync.Mutex
}

// Diagnostics expose the endpoints of a connection. Internal relay nodes are
// transparent, so a sender's parent is the physical receiver currently feeding it.
func (n *Node) physicalSource() *Node {
	for hops := 0; n != nil && hops < maxHops; hops++ {
		if n.bind == nil {
			return n
		}
		n.mu.Lock()
		att := n.bind.cur
		n.mu.Unlock()
		if att == nil {
			return nil // parked or ended
		}
		n = att.getParent()
	}
	return nil
}

func (n *Node) appendChildIDs(ids []uint32, seen map[*Node]bool) []uint32 {
	if seen[n] {
		return ids
	}
	seen[n] = true
	for _, child := range n.children() {
		if child.relayTo != nil {
			ids = child.relayTo.appendChildIDs(ids, seen)
		} else {
			ids = append(ids, child.id)
		}
	}
	return ids
}

// detach retires a relay without closing its parent. Marking it closed also
// prevents adopt/openOnly from republishing it during a concurrent migration.
func (n *Node) detach() {
	n.mu.Lock()
	n.closed = true
	parent := n.parent
	n.parent = nil
	n.mu.Unlock()
	if parent != nil {
		parent.removeChild(n)
	}
}

// setChildsLocked publishes a new child list (mu held).
func (n *Node) setChildsLocked(list []*Node) {
	n.childs = list
	if len(list) == 0 {
		n.snap.Store(nil)
	} else {
		n.snap.Store(&list)
	}
}

// children returns the stable snapshot of the children for the fan-out.
func (n *Node) children() []*Node {
	if list := n.snap.Load(); list != nil {
		return *list
	}
	return nil
}

// terminal reports whether the node a late bind to n would end on was closed
// for good (following the forwards of retired receivers). A chain that does not
// end within the bound cannot be resolved to a live endpoint: a bind to it fails
// explicitly (it is reported as terminal) instead of ending silently on a stale node.
func (n *Node) terminal() bool {
	for hops := 0; hops < maxHops; hops++ {
		n.mu.Lock()
		next, dead := n.fwd, n.dead
		n.mu.Unlock()
		if next == nil {
			return dead
		}
		n = next
	}
	return true
}

func (n *Node) getParent() *Node {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.parent
}

func (n *Node) setParent(parent *Node) {
	n.mu.Lock()
	n.parent = parent
	n.mu.Unlock()
}

func (n *Node) WithParent(parent *Node) *Node {
	parent.AppendChild(n)
	return n
}

// AppendChild binds a child. The child's parent is set before it becomes
// reachable from the list, so a migration (which re-parents after it moved the
// list) always has the last word. A retired node forwards the child to its
// successor (the chain is followed): a reader that bound to a receiver a
// reconnect had just replaced ends on the live one.
func (n *Node) AppendChild(child *Node) {
	for hops := 0; ; hops++ {
		child.setParent(n)

		n.mu.Lock()
		if next := n.fwd; next != nil && hops < maxHops {
			n.mu.Unlock()
			n = next
			continue
		}
		if n.fwd != nil || n.dead {
			// (a forward chain that does not end within the bound is a failed bind,
			// reported by Receiver.Terminal, not a bind to a stale node)
			// a terminally closed receiver takes no new binding (the caller sees it
			// with Receiver.Terminal); the child is not left pointing at it
			n.mu.Unlock()
			child.setParent(nil)
			return
		}
		n.setChildsLocked(append(slices.Clone(n.childs), child))
		n.mu.Unlock()
		return
	}
}

func (n *Node) RemoveChild(child *Node) {
	n.removeChild(child)
}

// removeChild removes a child and reports whether it was in the list and how
// many children are left.
func (n *Node) removeChild(child *Node) (found bool, left int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	i := slices.Index(n.childs, child)
	if i < 0 {
		return false, len(n.childs)
	}
	list := make([]*Node, 0, len(n.childs)-1)
	list = append(list, n.childs[:i]...)
	list = append(list, n.childs[i+1:]...)
	n.setChildsLocked(list)
	return true, len(list)
}

func (n *Node) Close() {
	n.mu.Lock()
	if n.pinned {
		n.mu.Unlock()
		return
	}
	n.closed = true
	parent := n.parent
	childs := slices.Clone(n.childs)
	n.mu.Unlock()

	if parent == nil {
		for _, child := range childs {
			child.Close()
		}
		return
	}

	// The parent can change while we remove: a migration moves the child and
	// re-parents it. Retry until the child was removed from its current parent
	// or it has none left to remove it from (never touch a live successor's
	// other children, only this child).
	for {
		found, left := parent.removeChild(n)
		if found {
			if left == 0 {
				parent.Close()
			}
			return
		}
		current := n.getParent()
		if current == parent {
			return // already removed
		}
		parent = current
		if parent == nil {
			return
		}
	}
}

// MoveNode hands the children of src over to dst. dst's own children are
// replaced, as always (generic Receiver.Replace, the FFmpeg `#audio=auto`
// handoff, relies on exactly this). A child that was closed meanwhile is not
// handed over.
func MoveNode(dst, src *Node) {
	src.mu.Lock()
	childs := src.childs
	src.setChildsLocked(nil)
	src.mu.Unlock()

	live := adopt(dst, childs)

	dst.mu.Lock()
	dst.setChildsLocked(openOnly(live))
	dst.mu.Unlock()
}

// openOnly drops the children that were closed since adopt looked at them. It
// runs under the destination's mutex right before the list is published: a
// Close that comes later finds the child in the list (and removes it), one that
// came earlier is seen here, so no closed child can stay in a list.
func openOnly(list []*Node) []*Node {
	out := make([]*Node, 0, len(list))
	for _, child := range list {
		child.mu.Lock()
		if !child.closed {
			out = append(out, child)
		}
		child.mu.Unlock()
	}
	return out
}

// adopt re-parents the children that are still open to dst and returns them.
func adopt(dst *Node, childs []*Node) []*Node {
	live := make([]*Node, 0, len(childs))
	for _, child := range childs {
		child.mu.Lock()
		if !child.closed {
			child.parent = dst
			live = append(live, child)
		}
		child.mu.Unlock()
	}
	return live
}

// retireMu serializes the publication of forward edges of ALL nodes (of every
// producer): choosing the edge and installing it is one step, so two retirements
// that borrow the same receivers in opposite order cannot publish A->B and B->A.
var retireMu sync.Mutex

// publishEdge makes dst the current node and installs src -> dst: dst's own
// forward is cleared first (it may have been retired earlier and be handed out
// again), so every chain ends at a node without a forward and no cycle can
// exist. It returns the children src still has.
func publishEdge(dst, src *Node) []*Node {
	retireMu.Lock()
	defer retireMu.Unlock()

	dst.mu.Lock()
	dst.fwd = nil
	dst.dead = false
	dst.mu.Unlock()

	src.mu.Lock()
	childs := src.childs
	src.setChildsLocked(nil)
	src.fwd = dst
	src.mu.Unlock()
	return childs
}

// deliver adds children to dst (merging with its own) and passes them on along
// the forwards if dst was retired meanwhile. The chain is followed with a bound.
func deliver(dst *Node, childs []*Node) {
	for hops := 0; hops <= maxHops; hops++ {
		live := adopt(dst, childs)

		dst.mu.Lock()
		if next := dst.fwd; next != nil {
			dst.mu.Unlock()
			if hops == maxHops {
				// the chain does not end within the bound: the readers cannot be
				// handed to a live endpoint, they end explicitly
				for _, child := range live {
					child.Close()
				}
				return
			}
			dst, childs = next, live
			continue
		}
		dst.setChildsLocked(append(slices.Clone(dst.childs), openOnly(live)...))
		dst.mu.Unlock()
		return
	}
}

// maxHops bounds every walk along forwards (a long-lived stream retires its
// receivers once per reconnect). Exceeding it never leaves a reader silently on a
// stale node: the bind fails (Receiver.Terminal) or the reader ends.
const maxHops = 4096

// moveNodeForward is MoveNode for a receiver that a reconnect retires: dst's
// own children stay (the successor may already have readers), src forwards every
// later AppendChild to dst, and a dst that was retired in the meantime passes the
// children on along the chain.
func moveNodeForward(dst, src *Node) {
	deliver(dst, publishEdge(dst, src))
}

// forwardAfterMove installs the forward of a receiver whose children were moved
// by MoveNode (Receiver.Replace): a bind that raced the move or comes later ends on
// the successor, and what raced it is delivered there (merged: the readers that
// were moved are not touched).
func forwardAfterMove(dst, src *Node) {
	deliver(dst, publishEdge(dst, src))
}
