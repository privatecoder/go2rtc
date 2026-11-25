package bc

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/url"
	"sync"
)

// Shared TCP (source option sharedtcp=1): the main, sub and extern stream of
// one camera share one TCP connection, as the official client does, instead
// of one connection each. It helps cameras that allow few sessions. The
// price: a broken connection stops all of its streams at once (each
// reconnects, the first one dials, the others join). Streams of a camera
// only share with each other when all of them ask for it, have the same
// credentials, channel and encryption; a stream without the option keeps its
// own connection. UID (UDP) sources are not shared.

type sharedConn struct {
	key     string
	ready   chan struct{} // closed when client or err is set
	client  *Client
	remote  string
	err     error
	refs    int
	closing bool          // the last stream left, the connection is being closed
	gone    chan struct{} // closed once it is
}

var (
	sharedMu    sync.Mutex
	sharedConns = map[string]*sharedConn{}
)

// sharedRef is one stream's use of a shared connection. Close drops it, once.
type sharedRef struct {
	sc   *sharedConn
	once sync.Once
}

// The entry stays (closing) until the transport is closed: one camera never
// sees a second connection of the key while the first is still open.
func (r *sharedRef) Close() error {
	r.once.Do(func() {
		sc := r.sc
		sharedMu.Lock()
		sc.refs--
		last := sc.refs == 0
		if last {
			sc.closing = true
		}
		sharedMu.Unlock()
		if !last {
			return
		}
		_ = sc.client.Close()
		<-sc.client.transportClosed()
		sharedMu.Lock()
		if sharedConns[sc.key] == sc {
			delete(sharedConns, sc.key)
		}
		sharedMu.Unlock()
		close(sc.gone)
	})
	return nil
}

var _ io.Closer = (*sharedRef)(nil)

func sharedKey(u *url.URL, cfg Config) string {
	sum := sha256.Sum256([]byte(cfg.Password))
	return fmt.Sprintf("%s/%d\x00%s\x00%x\x00%d", hostKey(u), cfg.Channel, cfg.Username, sum[:8], cfg.Encryption)
}

// dialShared returns a producer on the camera's shared connection, dialing
// and logging in if there is none (or it died).
func dialShared(rawURL string, u *url.URL, kind StreamKind, cfg Config) (*Producer, error) {
	key := sharedKey(u, cfg)
	for {
		sharedMu.Lock()
		sc := sharedConns[key]
		if sc != nil {
			select {
			case <-sc.ready:
				if sc.closing {
					sharedMu.Unlock()
					<-sc.gone // wait for the old connection to be closed
					continue
				}
				if sc.err == nil && !clientDone(sc.client) {
					sc.refs++
					sharedMu.Unlock()
					return newProducer(sc.client, &sharedRef{sc: sc}, sc.remote, cfg, kind, rawURL)
				}
				sharedMu.Unlock()
				if sc.client != nil {
					<-sc.client.transportClosed() // dead: wait until it is really closed
				}
				sharedMu.Lock()
				if sharedConns[key] == sc {
					delete(sharedConns, key) // dial a new one
				}
				sharedMu.Unlock()
				continue
			default:
				sharedMu.Unlock()
				<-sc.ready // another stream is dialing it
				if sc.err != nil {
					return nil, sc.err
				}
				continue
			}
		}
		sc = &sharedConn{key: key, ready: make(chan struct{}), gone: make(chan struct{}), refs: 1}
		sharedConns[key] = sc
		sharedMu.Unlock()

		client, remote, err := dialClient(rawURL)
		sharedMu.Lock()
		sc.client, sc.remote, sc.err = client, remote, err
		if err != nil {
			sc.refs = 0
			if sharedConns[key] == sc {
				delete(sharedConns, key)
			}
		}
		close(sc.ready)
		sharedMu.Unlock()
		if err != nil {
			return nil, err
		}
		return newProducer(client, &sharedRef{sc: sc}, remote, cfg, kind, rawURL)
	}
}

// dialClient connects and logs in, without a stream. The client is made
// with the source's settings minus the per stream ones.
func dialClient(rawURL string) (*Client, string, error) {
	conn, cfg, _, protocol, done, err := connect(rawURL, nil)
	if err != nil {
		return nil, "", err
	}
	if protocol != "tcp" {
		done()
		_ = conn.Close()
		return nil, "", errors.New("bc: sharedtcp needs a TCP source")
	}
	cfg.PreRecord, cfg.resume, cfg.refetch = 0, nil, false
	client := NewClient(conn, cfg)
	_, err = client.Login()
	loginResult(cfg, err)
	done()
	if err != nil {
		_ = client.Close()
		return nil, "", err
	}
	return client, remoteOf(conn), nil
}

func clientDone(c *Client) bool {
	select {
	case <-c.Done():
		return true
	default:
		return false
	}
}

// isTCPSource reports whether a bc:// URL addresses the camera by IP or name
// (TCP), not by UID.
func isTCPSource(u *url.URL) bool {
	return u.Port() != "" || !reUID.MatchString(u.Hostname())
}
