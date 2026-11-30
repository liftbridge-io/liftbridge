package logger

import (
	"io"
	"sync"

	gnatsd "github.com/nats-io/nats-server/v2/server"
	log "github.com/sirupsen/logrus"
)

// Logger interface is used to allow tests to inject custom loggers.
type Logger interface {
	Fatalf(string, ...interface{})
	Debugf(string, ...interface{})
	Errorf(string, ...interface{})
	Infof(string, ...interface{})
	Warnf(string, ...interface{})
	Debug(...interface{})
	Warn(...interface{})
	Info(...interface{})
	Fatal(...interface{})
	Silent(bool)
	Quiet(bool)
	Prefix(string)
}

type logger struct {
	*log.Logger
	oldOut     io.Writer
	prefix     string
	quieted    bool
	quietLevel log.Level // Level to restore when quieting ends
	mu         sync.RWMutex
}

// NewLogger returns a new Logger instance backed by Logrus.
func NewLogger(level uint32) Logger {
	l := log.New()
	l.SetLevel(log.Level(level))
	logFormatter := &log.TextFormatter{
		FullTimestamp:   true,
		TimestampFormat: "2006-01-02 15:04:05",
	}
	l.Formatter = logFormatter
	return &logger{Logger: l}
}

// Fatalf logs a fatal error.
func (l *logger) Fatalf(format string, v ...interface{}) {
	l.Logger.Fatalf(l.prefixFormat(format), v...)
}

// Debugf logs a debug statement.
func (l *logger) Debugf(format string, v ...interface{}) {
	l.Logger.Debugf(l.prefixFormat(format), v...)
}

// Errorf logs an error statement.
func (l *logger) Errorf(format string, v ...interface{}) {
	l.Logger.Errorf(l.prefixFormat(format), v...)
}

// Infof logs an info statement.
func (l *logger) Infof(format string, v ...interface{}) {
	l.Logger.Infof(l.prefixFormat(format), v...)
}

// Warnf logs an warn statement.
func (l *logger) Warnf(format string, v ...interface{}) {
	l.Logger.Warnf(l.prefixFormat(format), v...)
}

// Debug logs a debug statement.
func (l *logger) Debug(v ...interface{}) {
	l.Logger.Debug(l.prefixVars(v)...)
}

// Warn logs a warn statement.
func (l *logger) Warn(v ...interface{}) {
	l.Logger.Warn(l.prefixVars(v)...)
}

// Info logs an info statement.
func (l *logger) Info(v ...interface{}) {
	l.Logger.Info(l.prefixVars(v)...)
}

// Fatal logs a fatal error.
func (l *logger) Fatal(v ...interface{}) {
	l.Logger.Fatal(l.prefixVars(v)...)
}

// Silent is used to enable and disable log silencing. Silent must be called
// with true before it can be called with false.
func (l *logger) Silent(enable bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if enable {
		l.oldOut = l.Out
		l.SetOutput(io.Discard)
	} else {
		oldOut := l.oldOut
		if oldOut == nil {
			panic("Must enable logger.Silent before disabling")
		}
		l.SetOutput(oldOut)
	}
}

// Quiet enables and disables quiet mode, which drops debug and info output
// (warnings and errors still get through). Ending it restores the previous
// level. Repeated calls with the same value do nothing.
func (l *logger) Quiet(enable bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if enable == l.quieted {
		return
	}
	l.quieted = enable
	if enable {
		l.quietLevel = l.GetLevel()
		if l.quietLevel > log.WarnLevel {
			l.SetLevel(log.WarnLevel)
		}
		return
	}
	l.SetLevel(l.quietLevel)
}

// Prefix all log output with the given string. Pass an empty string to clear
// any previously set prefix.
func (l *logger) Prefix(prefix string) {
	l.mu.Lock()
	l.prefix = prefix
	l.mu.Unlock()
}

func (l *logger) prefixFormat(format string) string {
	l.mu.RLock()
	format = l.prefix + format
	l.mu.RUnlock()
	return format
}

func (l *logger) prefixVars(v []interface{}) []interface{} {
	l.mu.RLock()
	prefix := l.prefix
	l.mu.RUnlock()
	if prefix == "" {
		return v
	}
	return append([]interface{}{prefix}, v...)
}

// natsLogger implements the NATS server logger interface by writing log
// messages to a Liftbridge logger.
type natsLogger struct {
	logger Logger
}

// NewNATSLogger creates a NATS logger that writes log messages to the given
// Logger.
func NewNATSLogger(logger Logger, enabled bool) gnatsd.Logger {
	if enabled {
		return &natsLogger{logger}
	}
	return &noopNATSLogger{logger}
}

// Noticef logs a notice statement.
func (n *natsLogger) Noticef(format string, v ...interface{}) {
	n.logger.Infof("nats: "+format, v...)
}

// Warnf logs a warning statement.
func (n *natsLogger) Warnf(format string, v ...interface{}) {
	n.logger.Warnf("nats: "+format, v...)
}

// Fatalf logs an error. The embedded NATS server reports conditions such as a
// route listener that can't bind through Fatalf; Liftbridge surfaces them as
// startup errors (ReadyForConnections fails) instead of exiting the process.
func (n *natsLogger) Fatalf(format string, v ...interface{}) {
	n.logger.Errorf("nats: "+format, v...)
}

// Errorf logs an error.
func (n *natsLogger) Errorf(format string, v ...interface{}) {
	n.logger.Errorf("nats: "+format, v...)
}

// Debugf logs a debug statement.
func (n *natsLogger) Debugf(format string, v ...interface{}) {
	n.logger.Debugf("nats: "+format, v...)
}

// Tracef logs a trace statement.
func (n *natsLogger) Tracef(format string, v ...interface{}) {
	n.logger.Debugf("nats: "+format, v...)
}

// noopNATSLogger implements the NATS server logger interface for when NATS
// logging is off: it drops notices, debug and trace output, but always
// forwards warnings and errors (route TLS, authentication or connection
// failures would otherwise be invisible).
type noopNATSLogger struct {
	logger Logger
}

// Noticef is a no-op.
func (n *noopNATSLogger) Noticef(format string, v ...interface{}) {
	// No-op
}

// Warnf logs a warning statement.
func (n *noopNATSLogger) Warnf(format string, v ...interface{}) {
	n.logger.Warnf("nats: "+format, v...)
}

// Fatalf logs an error (see natsLogger.Fatalf).
func (n *noopNATSLogger) Fatalf(format string, v ...interface{}) {
	n.logger.Errorf("nats: "+format, v...)
}

// Errorf logs an error.
func (n *noopNATSLogger) Errorf(format string, v ...interface{}) {
	n.logger.Errorf("nats: "+format, v...)
}

// Debugf is a no-op.
func (n *noopNATSLogger) Debugf(format string, v ...interface{}) {
	// No-op
}

// Tracef is a no-op.
func (n *noopNATSLogger) Tracef(format string, v ...interface{}) {
	// No-op
}
