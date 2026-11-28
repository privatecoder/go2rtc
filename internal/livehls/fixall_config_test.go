package livehls

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func decodeLiveHLS(doc string) (Config, error) {
	root := struct {
		LiveHLS Config `yaml:"livehls"`
	}{LiveHLS: defaultConfig()}
	err := yaml.Unmarshal([]byte(doc), &root)
	return root.LiveHLS, err
}

// Fix-all item 5: a null that only exists after alias or merge resolution is
// rejected like a literal one, for every defaulted field.
func TestEffectiveNullIsRejectedForDefaultedFields(t *testing.T) {
	for _, field := range []string{"target", "idle", "startup_wait", "outage_grace"} {
		docs := map[string]string{
			"literal": "livehls:\n  " + field + ": null\n",
			"alias":   "x: &n null\nlivehls:\n  " + field + ": *n\n",
			"merge":   "base: &b\n  " + field + ": null\nlivehls:\n  <<: *b\n",
			"nested":  "a: &a\n  " + field + ": ~\nb: &b\n  <<: *a\nlivehls:\n  <<: *b\n",
			"list":    "a: &a\n  " + field + ": null\nlivehls:\n  <<: [*a]\n",
		}
		for name, doc := range docs {
			_, err := decodeLiveHLS(doc)
			require.Error(t, err, "%s/%s", field, name)
			require.Contains(t, safeConfigReason(err), field, "%s/%s", field, name)
		}
	}
}

func TestExplicitValueOverridesInheritedNullAndOmissionKeepsDefaults(t *testing.T) {
	c, err := decodeLiveHLS("base: &b\n  target: null\n  idle: null\nlivehls:\n  <<: *b\n  target: 3\n  idle: 40s\n")
	require.NoError(t, err)
	require.Equal(t, Seconds(3), c.Target)
	require.Equal(t, 40*time.Second, c.Idle)

	// the first applicable merge wins over a later one
	c, err = decodeLiveHLS("a: &a\n  target: 4\nb: &b\n  target: null\nlivehls:\n  <<: [*a, *b]\n")
	require.NoError(t, err)
	require.Equal(t, Seconds(4), c.Target)

	d := defaultConfig()
	c, err = decodeLiveHLS("livehls:\n  listen: \":8580\"\n")
	require.NoError(t, err)
	require.Equal(t, d.Target, c.Target)
	require.Equal(t, d.Idle, c.Idle)
	require.Equal(t, d.StartupWait, c.StartupWait)
	require.Equal(t, d.OutageGrace, c.OutageGrace)
}

func TestNullDetectionWorksAcrossConfigLayersAndStaysRedacted(t *testing.T) {
	root := struct {
		LiveHLS Config `yaml:"livehls"`
	}{LiveHLS: defaultConfig()}
	require.NoError(t, yaml.Unmarshal([]byte("livehls:\n  target: 5\n"), &root))
	require.Equal(t, Seconds(5), root.LiveHLS.Target)
	// a later layer omitting target keeps the earlier layer's value
	require.NoError(t, yaml.Unmarshal([]byte("livehls:\n  idle: 20s\n"), &root))
	require.Equal(t, Seconds(5), root.LiveHLS.Target)
	require.Equal(t, 20*time.Second, root.LiveHLS.Idle)
	// a later layer with an aliased null is rejected
	err := yaml.Unmarshal([]byte("n: &n null\nlivehls:\n  target: *n\n"), &root)
	require.Error(t, err)

	// a bad value is never echoed
	_, err = decodeLiveHLS("livehls:\n  startup_wait: SENTINEL-secret-9\n")
	require.Error(t, err)
	require.NotContains(t, safeConfigReason(err), "SENTINEL")
}
