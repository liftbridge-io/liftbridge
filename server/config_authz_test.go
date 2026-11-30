package server

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func writeTestConfig(t *testing.T, contents string) string {
	path := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte(contents), 0600))
	return path
}

// tls.client.authz.enabled is read from its own key, not client.auth.enabled.
func TestConfigAuthzEnabledKey(t *testing.T) {
	config, err := NewConfig(writeTestConfig(t, `
tls:
  client.auth.enabled: false
  client.authz.enabled: true
`))
	require.NoError(t, err)
	require.True(t, config.TLSClientAuthz)

	config, err = NewConfig(writeTestConfig(t, `
tls:
  client.auth.enabled: true
  client.authz.enabled: false
`))
	require.NoError(t, err)
	require.False(t, config.TLSClientAuthz)

	// Earlier versions enforced authorization with this configuration (they
	// read the wrong key): refuse it rather than stop enforcing on upgrade.
	_, err = NewConfig(writeTestConfig(t, `
tls:
  client.auth.enabled: true
  client.authz.enabled: false
  client.authz.model: model.conf
  client.authz.policy: policy.csv
`))
	require.Error(t, err)
	require.Contains(t, err.Error(), "earlier versions enforced authorization")

	// Unrecognized booleans are errors, not false.
	_, err = NewConfig(writeTestConfig(t, `
tls:
  client.authz.enabled: "yes"
`))
	require.Error(t, err)
	_, err = NewConfig(writeTestConfig(t, `
tls:
  client.auth.enabled: "on"
`))
	require.Error(t, err)
}

// Authorization without TLS, client certificates, a model and a policy fails
// startup instead of denying every call or silently not applying.
func TestValidateAuthz(t *testing.T) {
	config := NewDefaultConfig()
	require.NoError(t, config.validateAuthz())

	config.TLSClientAuthz = true
	err := config.validateAuthz()
	require.Error(t, err)
	for _, key := range []string{"tls.key", "tls.client.auth.enabled", "tls.client.auth.ca",
		"tls.client.authz.model", "tls.client.authz.policy"} {
		require.Contains(t, err.Error(), key)
	}

	config.TLSKey, config.TLSCert = "key.pem", "cert.pem"
	config.TLSClientAuth = true
	config.TLSClientAuthzModel, config.TLSClientAuthzPolicy = "model.conf", "policy.csv"
	require.Error(t, config.validateAuthz()) // Still no client CA.
	config.TLSClientAuthCA = "ca.pem"
	require.NoError(t, config.validateAuthz())

	config.TLSClientAuth = false
	config.DataDir = t.TempDir()
	_, err = RunServerWithConfig(config)
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid authorization configuration")
}
