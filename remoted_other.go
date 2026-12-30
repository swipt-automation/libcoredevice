//go:build !darwin || !cgo

package coredevice

import (
	"context"

	E "github.com/sagernet/sing/common/exceptions"
)

func HasRemotedEntitlement() bool {
	return false
}

func DialRemoted(ctx context.Context, options RemotedOptions) (*Transport, error) {
	return nil, E.New("remoted is only supported on Darwin with cgo")
}
