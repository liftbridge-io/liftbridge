package server

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const authzTestModel = "./configs/authz/model.conf"

func writePolicy(t *testing.T, content string) string {
	path := filepath.Join(t.TempDir(), "policy.csv")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	return path
}

func requirePolicy(t *testing.T, e *authzEnforcer, sub, obj, act string, allowed bool) {
	t.Helper()
	e.authzLock.RLock()
	defer e.authzLock.RUnlock()
	ok, err := e.enforcer.Enforce(sub, obj, act)
	require.NoError(t, err)
	require.Equal(t, allowed, ok, "%s %s %s", sub, obj, act)
}

// Malformed policy rows must be reported with their line number rather than
// crashing the server (issue #528). The empty first field used to panic inside
// casbin's file adapter.
var malformedPolicyRows = []struct {
	name string
	row  string
	line int
}{
	{"empty first field", ", client1, foo, Publish", 3},
	{"blank first field", "   , client1, foo, Publish", 3},
	{"quoted empty first field", `"", client1, foo, Publish`, 3},
	{"unknown rule type", "x, client1, foo, Publish", 3},
	{"too few fields", "p, client1, foo", 3},
	{"too many fields", "p, client1, foo, Publish, extra", 3},
	{"unterminated quote", `p, client1, "foo, Publish`, 3},
}

func malformedPolicy(row string) string {
	return "p, client1, foo, Subscribe\n# a comment\n" + row + "\np, client2, foo, Publish\n"
}

func TestNewAuthzEnforcerMalformedPolicyRow(t *testing.T) {
	for _, tc := range malformedPolicyRows {
		t.Run(tc.name, func(t *testing.T) {
			path := writePolicy(t, malformedPolicy(tc.row))
			require.NotPanics(t, func() {
				e, err := newAuthzEnforcer(authzTestModel, path)
				require.Error(t, err)
				require.Nil(t, e)
				require.Contains(t, err.Error(), path+":3")
			})
		})
	}
}

func TestAuthzEnforcerReloadMalformedPolicyRowKeepsPolicy(t *testing.T) {
	for _, tc := range malformedPolicyRows {
		t.Run(tc.name, func(t *testing.T) {
			path := writePolicy(t, "p, client3, foo, Publish\n")
			e, err := newAuthzEnforcer(authzTestModel, path)
			require.NoError(t, err)
			requirePolicy(t, e, "client3", "foo", "Publish", true)
			requirePolicy(t, e, "client1", "foo", "Subscribe", false)
			requirePolicy(t, e, "client2", "foo", "Publish", false)

			require.NoError(t, os.WriteFile(path, []byte(malformedPolicy(tc.row)), 0o600))
			require.NotPanics(t, func() {
				err = e.reload()
			})
			require.Error(t, err)
			require.Contains(t, err.Error(), path+":3")

			// The previous policy is still in force, none of the rows before
			// the bad one were loaded, and the lock was released.
			requirePolicy(t, e, "client3", "foo", "Publish", true)
			requirePolicy(t, e, "client1", "foo", "Subscribe", false)
			requirePolicy(t, e, "client2", "foo", "Publish", false)

			// A corrected file reloads.
			require.NoError(t, os.WriteFile(path, []byte("p, client2, foo, Publish\n"), 0o600))
			require.NoError(t, e.reload())
			requirePolicy(t, e, "client3", "foo", "Publish", false)
			requirePolicy(t, e, "client2", "foo", "Publish", true)
		})
	}
}

// A line too long to read is reported with its line number too.
func TestNewAuthzEnforcerPolicyLineTooLong(t *testing.T) {
	path := writePolicy(t, "p, client1, foo, Subscribe\n# "+strings.Repeat("x", 128*1024)+"\n")
	e, err := newAuthzEnforcer(authzTestModel, path)
	require.Error(t, err)
	require.Nil(t, e)
	require.Contains(t, err.Error(), path+":2")
}

// Ensure a server refuses to start, with an error naming the bad line, when
// its authorization policy has a malformed row.
func TestStartMalformedAuthzPolicyRow(t *testing.T) {
	defer cleanupStorage(t)
	config := authzTestConfig(t)
	config.TLSClientAuthzPolicy = writePolicy(t, malformedPolicy(", client1, foo, Publish"))

	s := New(config)
	var err error
	require.NotPanics(t, func() {
		err = s.Start()
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), config.TLSClientAuthzPolicy+":3")
	require.False(t, s.IsRunning())
}
