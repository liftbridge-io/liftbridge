package server

import (
	"net/url"
	"os"
	"path/filepath"
	"strings"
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
}

// Authorization without TLS, client certificates, a model and a policy fails
// startup instead of denying every call or silently not applying.
func TestValidateAuthz(t *testing.T) {
	config := NewDefaultConfig()
	require.NoError(t, config.validateAuthz())

	config.TLSClientAuthz = true
	err := config.validateAuthz()
	require.Error(t, err)
	for _, key := range []string{"tls.key", "tls.client.auth.enabled",
		"tls.client.authz.model", "tls.client.authz.policy"} {
		require.Contains(t, err.Error(), key)
	}

	config.TLSKey, config.TLSCert = "key.pem", "cert.pem"
	config.TLSClientAuth = true
	config.TLSClientAuthzModel, config.TLSClientAuthzPolicy = "model.conf", "policy.csv"
	require.NoError(t, config.validateAuthz())

	config.TLSClientAuth = false
	config.DataDir = t.TempDir()
	_, err = RunServerWithConfig(config)
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid authorization configuration")
}

func TestRedactNATSURL(t *testing.T) {
	for _, tc := range []struct{ in, out string }{
		{"nats://127.0.0.1:4222", "nats://127.0.0.1:4222"},
		{"nats://user:secret@host:4222", "nats://redacted@host:4222"},
		{"nats://s3cr3tt0ken@host:4222", "nats://redacted@host:4222"},
		{"user:secret@host:4222", "nats://redacted@host:4222"},
		{"tls://user:secret@[::1]:4222", "tls://redacted@[::1]:4222"},
		{"host:4222", "nats://host:4222"},
		{"nats://user:secret@host 4222", "<redacted>"},
		{"nats://host:4222/p@th", "<redacted>"},
	} {
		got := redactNATSURL(tc.in)
		require.Equal(t, tc.out, got, tc.in)
		require.NotContains(t, got, "secret", tc.in)
		require.NotContains(t, got, "t0ken", tc.in)
	}

	// Config files and environment values aren't split on commas.
	got := redactNATSURLs([]string{"nats://u:secret1@h1:4222,nats://u2:secret2@h2:4222", "nats://h3:4222"})
	require.Equal(t, "nats://redacted@h1:4222, nats://redacted@h2:4222, nats://h3:4222", got)

	config := NewDefaultConfig()
	config.NATS.Servers = []string{"nats://user:secret@host:4222"}
	require.Equal(t, "[nats://redacted@host:4222]", config.NATSServersString())
}

// A URL that fails to parse at connect time comes back as a *url.Error quoting
// the raw string; the credentials must not survive.
func TestRedactNATSConnectError(t *testing.T) {
	_, parseErr := url.Parse("nats://user:secret@host 4222")
	require.Error(t, parseErr)
	require.True(t, strings.Contains(parseErr.Error(), "secret"))

	redacted := redactNATSConnectError(parseErr)
	require.NotContains(t, redacted.Error(), "secret")
}
