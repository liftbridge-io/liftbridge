package server

import (
	"bufio"
	"encoding/csv"
	"fmt"
	"os"
	"strings"
	"sync"

	"github.com/casbin/casbin/v2"
	"github.com/casbin/casbin/v2/model"
	"github.com/casbin/casbin/v2/persist"
	fileadapter "github.com/casbin/casbin/v2/persist/file-adapter"
	"github.com/pkg/errors"
)

// authzEnforcer contains a casbin enforcer and a lock, which is used to reload permissions safely
type authzEnforcer struct {
	enforcer  *casbin.Enforcer
	authzLock sync.RWMutex
}

// newAuthzEnforcer creates the enforcer for the given casbin model and policy
// files and loads the policy. It returns an error naming the offending line if
// the policy file has a malformed row.
func newAuthzEnforcer(modelPath, policyPath string) (*authzEnforcer, error) {
	enforcer, err := casbin.NewEnforcer(modelPath, newPolicyFileAdapter(policyPath))
	if err != nil {
		return nil, errors.Wrap(err, "failed to initialize authorization policy enforcer")
	}
	return &authzEnforcer{enforcer: enforcer}, nil
}

// reload re-reads the policy from storage. If the policy can't be loaded, for
// example because of a malformed row, the previous policy stays in force and
// an error is returned.
func (a *authzEnforcer) reload() error {
	a.authzLock.Lock()
	defer a.authzLock.Unlock()
	return a.enforcer.LoadPolicy()
}

// policyFileAdapter is casbin's file adapter with a policy loader that
// reports a malformed row, by line number, as an error. casbin's own loader
// panics on a row with an empty first field, and doesn't say which line is at
// fault for the other malformed rows.
type policyFileAdapter struct {
	*fileadapter.Adapter
	path string
}

func newPolicyFileAdapter(path string) *policyFileAdapter {
	return &policyFileAdapter{Adapter: fileadapter.NewAdapter(path), path: path}
}

// LoadPolicy loads the policy file into m. Rows are loaded as casbin does:
// blank lines and lines starting with '#' are skipped.
func (a *policyFileAdapter) LoadPolicy(m model.Model) error {
	f, err := os.Open(a.path)
	if err != nil {
		return err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	line := 0
	for scanner.Scan() {
		line++
		if err := loadPolicyRow(strings.TrimSpace(scanner.Text()), m); err != nil {
			return fmt.Errorf("%s:%d: %w", a.path, line, err)
		}
	}
	if err := scanner.Err(); err != nil {
		// The line being read when the scan failed, such as one too long to
		// buffer, is the one after the last that was loaded.
		return fmt.Errorf("%s:%d: %w", a.path, line+1, err)
	}
	return nil
}

func loadPolicyRow(row string, m model.Model) (err error) {
	if row == "" || strings.HasPrefix(row, "#") {
		return nil
	}

	r := csv.NewReader(strings.NewReader(row))
	r.Comma = ','
	r.Comment = '#'
	r.TrimLeadingSpace = true
	fields, err := r.Read()
	if err != nil {
		return errors.Wrap(err, "malformed policy row")
	}
	// casbin takes the section from the first character of the first field.
	if fields[0] == "" {
		return errors.New("malformed policy row: empty rule type")
	}

	// Guard against any other malformed input casbin doesn't expect.
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("malformed policy row: %v", p)
		}
	}()
	return persist.LoadPolicyArray(fields, m)
}
