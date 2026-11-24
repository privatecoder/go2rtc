package bc

import (
	"fmt"
	"strings"
	"sync"
	"time"
)

// VersionInfo is the camera's reply to msg 80. The serial number is left out
// on purpose, it is not needed for diagnostics. On an NVR channel the reply
// may describe the recorder rather than the camera behind it.
type VersionInfo struct {
	Name            string `xml:"name,omitempty" json:"name,omitempty"`
	Model           string `xml:"type,omitempty" json:"model,omitempty"`
	ItemNo          string `xml:"itemNo,omitempty" json:"-"` // the model on some firmwares
	BuildDay        string `xml:"buildDay,omitempty" json:"build_day,omitempty"`
	HardwareVersion string `xml:"hardwareVersion,omitempty" json:"hardware,omitempty"`
	CfgVersion      string `xml:"cfgVersion,omitempty" json:"-"`
	FirmwareVersion string `xml:"firmwareVersion,omitempty" json:"firmware,omitempty"`
}

// normalize fills the model from itemNo where type is missing.
func (v *VersionInfo) normalize() *VersionInfo {
	if v != nil && v.Model == "" {
		v.Model = v.ItemNo
	}
	return v
}

func (v *VersionInfo) empty() bool {
	return v == nil || v.Model == "" && v.FirmwareVersion == "" && v.HardwareVersion == ""
}

func (v *VersionInfo) describe() string {
	var parts []string
	if v.Model != "" {
		parts = append(parts, "model "+v.Model)
	}
	if v.FirmwareVersion != "" {
		parts = append(parts, "firmware "+v.FirmwareVersion)
	}
	if v.HardwareVersion != "" {
		parts = append(parts, "hardware "+v.HardwareVersion)
	}
	return strings.Join(parts, ", ")
}

// versionTimeout bounds the version query, it runs next to the talk probe
// and must not delay a camera that ignores it for long. Variable for tests.
var versionTimeout = 2 * time.Second

// GetVersion asks for the model and firmware (msg 80).
func (c *Client) GetVersion() (*VersionInfo, error) { return c.getVersion(c.cfg.ReplyTimeout) }

func (c *Client) getVersion(timeout time.Duration) (*VersionInfo, error) {
	sb, err := c.subscribeNew(MsgVersion)
	if err != nil {
		return nil, err
	}
	defer sb.close()

	err = c.send(&Message{MsgID: MsgVersion, ChannelID: c.cfg.Channel, MsgNum: sb.num, Class: ClassModern24})
	if err != nil {
		return nil, err
	}
	r, err := sb.recv(timeout)
	if err != nil {
		return nil, err
	}
	if r.ResponseCode != 200 || r.Body == nil || r.Body.VersionInfo == nil {
		return nil, fmt.Errorf("bc: no VersionInfo in reply (code %d)", r.ResponseCode)
	}
	return r.Body.VersionInfo.normalize(), nil
}

// The version is asked once per camera and process: it does not change while
// connected, and every reconnect would pay a round trip for it otherwise. One
// query per camera is in flight at a time, streams starting together wait for
// it. A camera that refuses or ignores it is remembered too (an empty entry);
// a failed connection is not, the next connect asks again.
var (
	versionsMu sync.Mutex
	versions   = map[string]*versionEntry{}
)

type versionEntry struct {
	done chan struct{} // closed when v is set
	v    *VersionInfo  // empty if the camera did not tell
}

// startVersion starts the version query unless the camera's version is known
// or being asked. The returned function waits for the result and returns the
// version, nil if unknown.
func startVersion(c *Client, key string) func() *VersionInfo {
	if key == "" {
		return func() *VersionInfo { return nil }
	}
	versionsMu.Lock()
	e := versions[key]
	if e != nil {
		versionsMu.Unlock()
		return func() *VersionInfo {
			select {
			case <-e.done:
			case <-time.After(versionTimeout + time.Second):
				return nil // the other query is stuck, do not hold this stream
			}
			if e.v.empty() {
				return nil
			}
			return e.v
		}
	}
	e = &versionEntry{done: make(chan struct{})}
	versions[key] = e
	versionsMu.Unlock()

	ch := make(chan *VersionInfo, 1)
	go func() {
		v, err := c.getVersion(versionTimeout)
		if err != nil {
			c.cfg.Log.Debugf("no version info: %v", err)
			v = nil
		}
		ch <- v
	}()
	return func() *VersionInfo {
		v := <-ch
		versionsMu.Lock()
		if v == nil && c.Err() != nil {
			// the connection failed: forget the attempt, ask again next time
			delete(versions, key)
			e.v = &VersionInfo{}
		} else if v == nil {
			e.v = &VersionInfo{}
		} else {
			e.v = v
		}
		versionsMu.Unlock()
		close(e.done)
		if e.v.empty() {
			return nil
		}
		c.cfg.Log.Infof("camera: %s", e.v.describe())
		return e.v
	}
}
