package liftbridge

import (
	"crypto/rand"
	"encoding/hex"
	"strconv"
	"sync/atomic"
)

var (
	// idPrefix is random per process; with idCounter it makes IDs unique
	// without a random read per ID.
	idPrefix  = newIDPrefix()
	idCounter atomic.Uint64
)

func newIDPrefix() string {
	b := make([]byte, 12)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

// newID returns an identifier unique to this process run, for correlation
// IDs and consumer IDs.
func newID() string {
	return idPrefix + strconv.FormatUint(idCounter.Add(1), 36)
}
