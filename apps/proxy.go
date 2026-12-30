package apps

import (
	"context"
	"sync"
	"syscall"

	"github.com/swipt-automation/libcoredevice"
	"github.com/swipt-automation/libcoredevice/proxy"
)

func init() {
	proxy.RegisterError("untrusted", ErrUntrusted)
}

type signalRequest struct {
	PID    uint64
	Signal syscall.Signal
}

func RegisterProxy(server *proxy.Server, device *coredevice.Device) {
	server.Handle("apps.list", Service, func(ctx context.Context, call *proxy.Call) error {
		list, err := List(ctx, device)
		if err != nil {
			return err
		}
		return call.Accept(list)
	})
	server.Handle("apps.processes", Service, func(ctx context.Context, call *proxy.Call) error {
		list, err := Processes(ctx, device)
		if err != nil {
			return err
		}
		return call.Accept(list)
	})
	server.Handle("apps.launch", Service, func(ctx context.Context, call *proxy.Call) error {
		var options LaunchOptions
		if err := call.Decode(&options); err != nil {
			return err
		}
		pid, err := Launch(ctx, device, options)
		if err != nil {
			return err
		}
		return call.Accept(pid)
	})
	server.Handle("apps.signal", Service, func(ctx context.Context, call *proxy.Call) error {
		var request signalRequest
		if err := call.Decode(&request); err != nil {
			return err
		}
		running, err := Signal(ctx, device, request.PID, request.Signal)
		if err != nil {
			return err
		}
		return call.Accept(running)
	})
}

var operations = coredevice.ServiceState[*sync.Map]{New: func() *sync.Map { return new(sync.Map) }}

type operationKey struct {
	bundleID string
	pid      uint64
}

func (key operationKey) begin(ctx context.Context, device *coredevice.Device) (func(), error) {
	active := operations.For(device)
	done := make(chan struct{})
	for {
		pending, loaded := active.LoadOrStore(key, done)
		if !loaded {
			return func() {
				active.Delete(key)
				close(done)
			}, nil
		}
		select {
		case <-pending.(chan struct{}):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func Change(ctx context.Context, device *coredevice.Device, bundleID string, apply func() error) error {
	end, err := (operationKey{bundleID: bundleID}).begin(ctx, device)
	if err != nil {
		return err
	}
	defer end()
	return apply()
}
