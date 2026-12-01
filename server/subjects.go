package server

import (
	"encoding/base32"
	"errors"
	"fmt"
	"strings"
	"unicode"

	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

// Stream subjects are internal: clients identify streams by name only, and
// every NATS subject for a stream is derived here from the cluster namespace
// and the stream name, never stored or chosen by a client.

// streamTokenEncoding encodes stream names as a single NATS subject token:
// lowercase base32 (a-z, 2-7) without padding, so any name maps to exactly one
// token, which has no dots or wildcards and can't be all digits.
var streamTokenEncoding = base32.NewEncoding("abcdefghijklmnopqrstuvwxyz234567").
	WithPadding(base32.NoPadding)

// maxStreamNameLen bounds stream names (in bytes): they are directory names,
// and their encoded token goes into NATS subjects.
const maxStreamNameLen = 249

// streamToken returns the subject token for a stream name.
func streamToken(stream string) string {
	return streamTokenEncoding.EncodeToString([]byte(stream))
}

// storedSubject is the subject recorded in a new stream's metadata. Nothing
// publishes or subscribes on it: subjects are derived at runtime. It differs
// from the live subjects so that a pre-v3 node, which subscribes to the stored
// subject, never receives a v3 node's publishes (it would store them garbled)
// if versions are mixed in one cluster, which isn't supported.
func (s *Server) storedSubject(stream string) string {
	return fmt.Sprintf("%s.unused.%s", s.config.Clustering.Namespace, streamToken(stream))
}

// partitionSubject returns the NATS subject a stream partition receives
// published messages on.
func (s *Server) partitionSubject(stream string, partition int32) string {
	subject := fmt.Sprintf("%s.stream.%s", s.config.Clustering.Namespace, streamToken(stream))
	if partition == 0 {
		return subject
	}
	return fmt.Sprintf("%s.%d", subject, partition)
}

// replicationRequestSubject returns the NATS subject a partition leader
// receives replication requests on.
func (s *Server) replicationRequestSubject(stream string, partition int32) string {
	return fmt.Sprintf("%s.repl.%s.%d", s.config.Clustering.Namespace, streamToken(stream), partition)
}

// leaderOffsetRequestSubject returns the NATS subject a partition leader
// receives leader epoch offset requests on.
func (s *Server) leaderOffsetRequestSubject(stream string, partition int32) string {
	return fmt.Sprintf("%s.offset.%s.%d", s.config.Clustering.Namespace, streamToken(stream), partition)
}

// windowsReservedNames can't be file or directory names on Windows, with or
// without an extension.
var windowsReservedNames = map[string]bool{
	"con": true, "prn": true, "aux": true, "nul": true,
	"com1": true, "com2": true, "com3": true, "com4": true, "com5": true,
	"com6": true, "com7": true, "com8": true, "com9": true,
	"lpt1": true, "lpt2": true, "lpt3": true, "lpt4": true, "lpt5": true,
	"lpt6": true, "lpt7": true, "lpt8": true, "lpt9": true,
}

// validateStreamName checks a new stream's name: it names a directory on
// every replica (streams/<name>/<partition>), on any filesystem, and is part
// of cursor keys ("<cursor>,<stream>,<partition>"). Names that only differ by
// case or Unicode normalization are rejected separately, against existing
// streams (see foldStreamName). Only the server a client calls validates the
// name; a request it forwards to the metadata leader isn't checked again.
func validateStreamName(name string) error {
	switch {
	case name == "":
		return errors.New("name cannot be empty")
	case len(name) > maxStreamNameLen:
		return fmt.Errorf("name is longer than %d bytes", maxStreamNameLen)
	case name == "." || name == "..":
		return errors.New("name cannot be . or ..")
	case strings.ContainsAny(name, `/\,<>:"|?*`):
		return errors.New(`name cannot contain / \ , < > : " | ? or *`)
	case strings.TrimSpace(name) != name:
		return errors.New("name cannot start or end with whitespace")
	case strings.HasSuffix(name, "."):
		return errors.New("name cannot end with .")
	}
	base := strings.ToLower(name)
	if i := strings.IndexByte(base, '.'); i >= 0 {
		base = base[:i]
	}
	if windowsReservedNames[strings.TrimSpace(base)] {
		return fmt.Errorf("name cannot be a reserved device name (%s)", strings.ToUpper(base))
	}
	for _, r := range name {
		if r == unicode.ReplacementChar || !unicode.IsPrint(r) {
			return errors.New("name can only contain printable characters")
		}
	}
	return nil
}

// foldStreamName maps names that a case- or normalization-insensitive
// filesystem (macOS, Windows) would treat as the same directory to one key.
func foldStreamName(name string) string {
	return norm.NFC.String(cases.Fold().String(norm.NFD.String(name)))
}
