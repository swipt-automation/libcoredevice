package pasteboard

import (
	"context"

	"github.com/swipt-automation/libcoredevice"
	"github.com/swipt-automation/libcoredevice/proxy"
)

func init() {
	proxy.RegisterError("pasteboard.refused", ErrRefused)
}

type readRequest struct {
	Selection *Selection
	Resolve   bool
}

type readResponse struct {
	Items  []Item
	Change change
	Source source
}

type writeRequest struct {
	Items  []Item
	Source source
}

func RegisterProxy(server *proxy.Server, device *coredevice.Device) {
	board := New(server.Context(), device, device.Logger())
	writing := make(chan struct{}, 1)
	server.Handle("pasteboard.read", service, func(ctx context.Context, call *proxy.Call) error {
		var req readRequest
		if err := call.Decode(&req); err != nil {
			return err
		}
		snapshot, err := board.pull(ctx, req.Selection, req.Resolve)
		if err != nil {
			return err
		}
		return call.Accept(readResponse{Items: snapshot.Items, Change: snapshot.change, Source: snapshot.source})
	})
	server.Handle("pasteboard.write", service, func(ctx context.Context, call *proxy.Call) error {
		var req writeRequest
		if err := call.Decode(&req); err != nil {
			return err
		}
		select {
		case writing <- struct{}{}:
			defer func() { <-writing }()
		case <-ctx.Done():
			return context.Cause(ctx)
		}
		writer := New(ctx, device, device.Logger())
		done := make(chan error, 1)
		if err := writer.write(ctx, req.Items, req.Source, func(err error) { done <- err }); err != nil {
			return err
		}
		if err := call.Accept(nil); err != nil {
			return err
		}
		return proxy.WriteError(call.Conn, <-done)
	})
}
