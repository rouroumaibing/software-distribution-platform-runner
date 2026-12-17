package execmode

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestEmbeddedCRDsMatchManifestSource guards against drift between the CRDs
// baked into the exec container and the generated manifests in
// config/crd/bases (controller-gen output). If this test fails after a
// `make manifests`, re-copy the bases into internal/execmode/crds/.
func TestEmbeddedCRDsMatchManifestSource(t *testing.T) {
	srcDir := filepath.Join("..", "..", "config", "crd", "bases")
	entries, err := os.ReadDir(srcDir)
	require.NoError(t, err)

	var manifests []string
	for _, e := range entries {
		if filepath.Ext(e.Name()) != ".yaml" {
			continue // e.g. .gitkeep placeholders
		}
		manifests = append(manifests, e.Name())
	}
	require.NotEmpty(t, manifests)

	for _, name := range manifests {
		want, err := os.ReadFile(filepath.Join(srcDir, name))
		require.NoError(t, err, name)
		got, err := crdFS.ReadFile("crds/" + name)
		require.NoError(t, err, "embedded copy missing: %s", name)
		require.Equal(t, string(want), string(got), "embedded CRD drifted from manifest source: %s", name)
	}

	embedded, err := crdFS.ReadDir("crds")
	require.NoError(t, err)
	require.Len(t, embedded, len(manifests), "embedded crds/ has files not present in config/crd/bases")
}
