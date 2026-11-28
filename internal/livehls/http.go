package livehls

import (
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const allowedMethods = "GET, HEAD, OPTIONS"

type routeKind uint8

const (
	routePlaylist routeKind = iota + 1
	routeObject
)

type route struct {
	kind  routeKind
	alias *alias
	key   string // object key relative to /<alias>/ ("<token>-<gen>/init.mp4" ...)
}

var (
	decimalRe = regexp.MustCompile(`^(0|[1-9][0-9]*)$`)
	tokenRe   = regexp.MustCompile(`^[A-Za-z0-9]+$`)
)

// canonicalUint accepts only canonical unsigned decimals that fit uint64.
func canonicalUint(s string) bool {
	if !decimalRe.MatchString(s) {
		return false
	}
	_, err := strconv.ParseUint(s, 10, 64)
	return err == nil
}

// route matches the exact paths of the module on the raw request target:
// escapes, backslashes, dot segments, doubled or trailing slashes, extra
// components, queries and unconfigured aliases do not match (404, no redirect).
func (s *Service) route(r *http.Request) (route, bool) {
	raw := r.RequestURI
	if raw == "" || raw[0] != '/' || strings.ContainsAny(raw, "?#%\\") || strings.Contains(raw, "//") || strings.HasSuffix(raw, "/") {
		return route{}, false
	}
	parts := strings.Split(raw[1:], "/")
	for _, p := range parts {
		if p == "" || p == "." || p == ".." {
			return route{}, false
		}
	}

	switch len(parts) {
	case 1:
		name, ok := strings.CutSuffix(parts[0], ".m3u8")
		if !ok {
			return route{}, false
		}
		a := s.aliases[name]
		if a == nil {
			return route{}, false
		}
		return route{kind: routePlaylist, alias: a}, true

	case 3:
		a := s.aliases[parts[0]]
		if a == nil {
			return route{}, false
		}
		i := strings.LastIndexByte(parts[1], '-')
		if i <= 0 || !tokenRe.MatchString(parts[1][:i]) || !canonicalUint(parts[1][i+1:]) {
			return route{}, false
		}
		if parts[2] != "init.mp4" {
			msn, ok := strings.CutSuffix(parts[2], ".m4s")
			if !ok || !canonicalUint(msn) {
				return route{}, false
			}
		}
		return route{kind: routeObject, alias: a, key: parts[1] + "/" + parts[2]}, true
	}
	return route{}, false
}

func (s *Service) serve(w http.ResponseWriter, r *http.Request) {
	h := w.Header()
	h.Set("Access-Control-Allow-Origin", "*")

	// the socket peer is checked first, before route lookup, method handling or demand accounting
	if !s.cfg.peerAllowed(r.RemoteAddr) {
		s.fail(w, r, http.StatusForbidden)
		return
	}
	rt, ok := s.route(r)
	if !ok {
		s.fail(w, r, http.StatusNotFound)
		return
	}

	switch r.Method {
	case http.MethodOptions:
		h.Set("Allow", allowedMethods)
		h.Set("Access-Control-Allow-Methods", allowedMethods)
		if req := r.Header.Get("Access-Control-Request-Headers"); req != "" {
			h.Set("Access-Control-Allow-Headers", req)
		}
		h.Set("Access-Control-Max-Age", "600")
		w.WriteHeader(http.StatusNoContent)
		return
	case http.MethodGet, http.MethodHead:
	default:
		h.Set("Allow", allowedMethods)
		s.fail(w, r, http.StatusMethodNotAllowed)
		return
	}
	head := r.Method == http.MethodHead

	switch rt.kind {
	case routePlaylist:
		var data []byte
		var ok bool
		if head {
			data, ok = rt.alias.headPlaylist() // never starts a camera
		} else {
			data, ok = rt.alias.getPlaylist(r.Context(), s.deps.Clock.Now())
		}
		if !ok {
			s.fail(w, r, http.StatusServiceUnavailable)
			return
		}
		s.body(rt.alias, w, "application/vnd.apple.mpegurl", "no-store", data, head)

	case routeObject:
		data, ok := rt.alias.getObject(rt.key)
		if !ok {
			s.fail(w, r, http.StatusNotFound)
			return
		}
		s.body(rt.alias, w, "video/mp4", "private, max-age=60, immutable", data, head)
	}
}

// body writes an immutable byte slice. The slice was taken under the alias
// lock and is written without any lock; concurrent response bodies are bounded
// per alias and each write has a deadline.
func (s *Service) body(a *alias, w http.ResponseWriter, ctype, cache string, data []byte, head bool) {
	h := w.Header()
	h.Set("Content-Type", ctype)
	h.Set("Cache-Control", cache)
	h.Set("Content-Length", strconv.Itoa(len(data)))

	if head {
		w.WriteHeader(http.StatusOK)
		return
	}
	select {
	case a.writers <- struct{}{}:
		defer func() { <-a.writers }()
	default:
		s.fail(w, nil, http.StatusServiceUnavailable) // saturated
		return
	}
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(s.writeTime))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

var errorBodies = map[int]string{
	http.StatusForbidden:          "forbidden\n",
	http.StatusNotFound:           "not found\n",
	http.StatusMethodNotAllowed:   "method not allowed\n",
	http.StatusServiceUnavailable: "unavailable\n",
}

// fail writes a short generic error: no-store, correct length, CORS already
// set, Retry-After on 503. HEAD gets the same headers without a body.
func (s *Service) fail(w http.ResponseWriter, r *http.Request, code int) {
	h := w.Header()
	h.Set("Cache-Control", "no-store")
	h.Set("Content-Type", "text/plain; charset=utf-8")
	h.Del("Content-Disposition")
	body := errorBodies[code]
	h.Set("Content-Length", strconv.Itoa(len(body)))
	if code == http.StatusServiceUnavailable {
		h.Set("Retry-After", "1")
	}
	w.WriteHeader(code)
	if r == nil || r.Method != http.MethodHead {
		_, _ = w.Write([]byte(body))
	}
}
