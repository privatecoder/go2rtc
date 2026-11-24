package core

// StagedTrackConsumer can undo its most recent successful AddTrack. During
// stream admission its new senders queue input normally, but handlers start
// only once the source has been validated. Returning false discards the
// consumer (for example, a protocol operation already went out on the wire).
type StagedTrackConsumer interface {
	Consumer
	RollbackStagedTrack() bool
}

type senderAdmission struct {
	source *Receiver
	commit []func()
}

// StageSenders creates a view for one synchronous consumer AddTrack call.
// New senders bind to the actual source and use their usual bounded queues.
// A rejected admission never runs their handlers. Nothing remains on the
// packet path once AddTrack returns.
func (r *Receiver) StageSenders() (*Receiver, func()) {
	a := &senderAdmission{source: r}
	view := &Receiver{Node: Node{Codec: r.Codec}, Media: r.Media, ID: r.ID, admission: a}
	return view, func() {
		for _, f := range a.commit {
			f()
		}
	}
}

// RebindOnCommit keeps an existing sender on its negotiated input until its
// new admission succeeds. Direct callers bind immediately.
func (s *Sender) RebindOnCommit(parent *Receiver) {
	if a := parent.admission; a != nil {
		a.commit = append(a.commit, func() { s.WithParent(a.source) })
		return
	}
	s.WithParent(parent)
}

// RollbackLastSender removes the most recently admitted sender. Its owner is
// responsible for removing any protocol-specific state associated with it.
func (c *Connection) RollbackLastSender() {
	last := len(c.Senders) - 1
	s := c.Senders[last]
	s.Close()
	s.Wait()
	c.Senders[last] = nil
	c.Senders = c.Senders[:last]
}
