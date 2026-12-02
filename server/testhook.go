package server

import "sync/atomic"

// testHook holds a function unit tests set (and clear) while servers run, so
// it's read and written atomically.
type testHook[F any] struct {
	f atomic.Pointer[F]
}

func (h *testHook[F]) set(f F) {
	h.f.Store(&f)
}

func (h *testHook[F]) get() F {
	var zero F
	if p := h.f.Load(); p != nil {
		return *p
	}
	return zero
}
