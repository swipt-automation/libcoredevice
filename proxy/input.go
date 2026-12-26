package proxy

import (
	"context"
	"sync"
)

type inputState struct {
	once   sync.Once
	access chan struct{}
	owner  uint64
	held   map[*Call]struct{}
}

func (s *Server) Input(ctx context.Context, owner *Call, fn func() error) error {
	return s.HID(ctx, owner, func() (bool, error) {
		return false, fn()
	})
}

func (s *Server) HID(ctx context.Context, owner *Call, fn func() (bool, error)) error {
	state := &s.input
	state.once.Do(func() {
		state.access = make(chan struct{}, 1)
		state.held = make(map[*Call]struct{})
	})
	select {
	case state.access <- struct{}{}:
		defer func() { <-state.access }()
	case <-ctx.Done():
		return context.Cause(ctx)
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if len(state.held) != 0 && state.owner != owner.ClientID {
		return ErrBusy
	}
	held, err := fn()
	if held {
		state.owner = owner.ClientID
		state.held[owner] = struct{}{}
	} else {
		delete(state.held, owner)
	}
	return err
}
