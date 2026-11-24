package bc

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"sync"
	"time"
)

// ErrLoginCooldown is returned instead of dialing while a camera's recent login
// refusals are cooling down.
var ErrLoginCooldown = errors.New("bc: login cooldown")

// loginBackoff is how long a camera is left alone after consecutive refused
// logins. go2rtc retries a failed source every second at first; Reolink
// cameras lock the account for minutes after a few wrong passwords, which also
// locks out the app and every other client. Variable for tests.
var loginBackoff = []time.Duration{
	15 * time.Second, 30 * time.Second, time.Minute, 2 * time.Minute, 5 * time.Minute,
}

// The guard is per camera (host and port, or UID) and credentials: a corrected
// password in the config is tried at once, the other streams of the same
// camera with the same credentials share the state.
//
// Until credentials have logged in once in this process (or after they were
// refused), one connection attempt at a time may try them: the main and sub
// stream and PTZ starting together would otherwise send a burst of wrong
// passwords before the first refusal arrives, and so would every expiry of
// the cooldown. Credentials that worked are not serialized.
var (
	loginMu    sync.Mutex
	loginState = map[string]*loginEntry{}
)

type loginEntry struct {
	fails    int
	until    time.Time
	verified bool          // logged in since the last refusal
	trial    chan struct{} // closed when the attempt in flight has its result
}

// LoginCooldownError tells how long the camera is left alone.
type LoginCooldownError struct {
	Wait  time.Duration
	Fails int
}

func (e *LoginCooldownError) Error() string {
	return fmt.Sprintf("bc: the camera refused the login %d time(s), check username and password; retry in %s",
		e.Fails, e.Wait.Round(time.Second))
}

func (e *LoginCooldownError) Unwrap() error { return ErrLoginCooldown }

// hostKey is the camera part of the keys of a URL: the UID, or the host with
// its port when that is not the default.
func hostKey(u *url.URL) string {
	host := strings.ToLower(u.Hostname())
	if port := u.Port(); port != "" && port != DefaultPort {
		return net.JoinHostPort(host, port) // brackets an IPv6 literal
	}
	return host
}

func loginKey(cfg Config) string {
	host := cfg.camera
	if host == "" {
		host = strings.ToLower(cfg.Name)
	}
	sum := sha256.Sum256([]byte(cfg.Password))
	return host + "\x00" + cfg.Username + "\x00" + string(sum[:8])
}

func entryLocked(key string) *loginEntry {
	e := loginState[key]
	if e == nil {
		e = new(loginEntry)
		loginState[key] = e
	}
	return e
}

// loginAdmit is called before contacting the camera. It returns an error
// while the credentials cool down, waits while another attempt with
// unverified credentials is in flight, and otherwise admits the caller. done
// must be called once the login has its result (after loginResult, which
// already wakes the waiters) or the attempt failed before it.
func loginAdmit(cfg Config) (done func(), err error) {
	key := loginKey(cfg)
	for {
		loginMu.Lock()
		e := entryLocked(key)
		if wait := time.Until(e.until); wait > 0 {
			fails := e.fails
			loginMu.Unlock()
			return nil, &LoginCooldownError{Wait: wait, Fails: fails}
		}
		if e.verified {
			loginMu.Unlock()
			return func() {}, nil
		}
		if e.trial != nil {
			ch := e.trial
			loginMu.Unlock()
			<-ch
			continue
		}
		ch := make(chan struct{})
		e.trial = ch
		loginMu.Unlock()

		return func() {
			loginMu.Lock()
			e.endTrialLocked(ch)
			loginMu.Unlock()
		}, nil
	}
}

// endTrialLocked wakes the waiters of the attempt ch, once.
func (e *loginEntry) endTrialLocked(ch chan struct{}) {
	if ch != nil && e.trial == ch {
		e.trial = nil
		close(ch)
	}
}

// loginWait reports whether the credentials of cfg are cooling down.
func loginWait(cfg Config) error {
	loginMu.Lock()
	defer loginMu.Unlock()
	e := loginState[loginKey(cfg)]
	if e == nil {
		return nil
	}
	if wait := time.Until(e.until); wait > 0 {
		return &LoginCooldownError{Wait: wait, Fails: e.fails}
	}
	return nil
}

// loginResult records the outcome of a login: a refusal starts or extends the
// cooldown, a success clears it. Other errors (timeouts, lost connections)
// say nothing about the credentials and leave it alone.
func loginResult(cfg Config, err error) {
	key := loginKey(cfg)
	loginMu.Lock()
	defer loginMu.Unlock()
	switch {
	case err == nil:
		e := entryLocked(key)
		e.fails, e.until, e.verified = 0, time.Time{}, true
		e.endTrialLocked(e.trial) // the waiters need not wait for the stream to start
	case errors.Is(err, ErrLoginFailed):
		e := entryLocked(key)
		wait := loginBackoff[min(e.fails, len(loginBackoff)-1)]
		e.fails++
		e.until = time.Now().Add(wait)
		e.verified = false
		e.endTrialLocked(e.trial)
	}
}
