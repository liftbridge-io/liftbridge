package server

import (
	"os"
	"os/signal"
	"syscall"
)

// handleSignals sets up handlers for SIGINT and SIGTERM, which shut the
// server down gracefully and exit the process, and SIGHUP, which reloads
// authorization permissions. A second SIGINT or SIGTERM while shutting down
// exits immediately. Disabled by Config.DisableSignalHandling.
func (s *Server) handleSignals() {
	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	// Use a naked goroutine instead of startGoroutine because this stops the
	// server which would cause a deadlock.
	go func() {
		stopping := false
		for sig := range c {
			switch sig {
			case os.Interrupt, syscall.SIGTERM:
				if stopping {
					s.logger.Errorf("Received %s while shutting down, exiting immediately", sig)
					os.Exit(1)
				}
				stopping = true
				s.logger.Infof("Received %s, shutting down gracefully", sig)
				// Stop in its own goroutine so this loop keeps handling
				// signals (a second one forces an exit, SIGHUP still works).
				go func() {
					if err := s.Stop(); err != nil {
						s.logger.Errorf("Error occurred shutting down server: %v", err)
						os.Exit(1)
					}
					os.Exit(0)
				}()

			case syscall.SIGHUP:
				// Authorization is only set up with TLS client authorization,
				// and not yet while the server is still starting.
				enforcer := s.getAuthzEnforcer()
				if enforcer == nil {
					s.logger.Warn("Received SIGHUP but authorization is not enabled, nothing to reload")
					continue
				}
				// Reload authz permissions from storage
				enforcer.authzLock.Lock()
				// LoadPolicy, if fails, will likely throw panic
				// Casbin raise a panic if it fails to load the policy, i.e: policy file is corrupted,
				// Refer to issue: https://github.com/casbin/casbin/issues/640
				if err := enforcer.enforcer.LoadPolicy(); err != nil {
					s.logger.Errorf("Error occurred while reloading authorization permissions from storage: %v", err)
					enforcer.authzLock.Unlock()
					continue
				}
				enforcer.authzLock.Unlock()
				s.logger.Info("Reloaded authorization permissions successfully")
			}
		}
	}()
}
