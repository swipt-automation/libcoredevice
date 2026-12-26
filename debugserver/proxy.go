package debugserver

import (
	"context"
	"sync"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice"
	"github.com/swipt-automation/libcoredevice/proxy"
)

const (
	enableJIT = "debugserver.enableJIT"
	attachJIT = "debugserver.attachJIT"
)

type jitRequest struct {
	PID    uint64
	Memory []MemoryRange
}

type debugger struct {
	access sync.Mutex
	active map[uint64]*enableQueue
}

type enableQueue struct {
	users  int
	access chan struct{}
}

var debuggers = coredevice.ServiceState[*debugger]{New: func() *debugger {
	return &debugger{active: make(map[uint64]*enableQueue)}
}}

func RegisterProxy(server *proxy.Server, device *coredevice.Device) {
	server.Handle(enableJIT, Service, func(ctx context.Context, call *proxy.Call) error {
		var request jitRequest
		if err := call.Decode(&request); err != nil {
			return err
		}
		if err := EnableJIT(ctx, device, request.PID, request.Memory); err != nil {
			return err
		}
		return call.Accept(nil)
	})
	server.Handle(attachJIT, Service, func(ctx context.Context, call *proxy.Call) error {
		return attach(ctx, device, call)
	})
}

func (d *debugger) beginEnable(ctx context.Context, pid uint64) (func(), error) {
	d.access.Lock()
	queue, busy := d.active[pid]
	if !busy {
		queue = &enableQueue{access: make(chan struct{}, 1)}
		d.active[pid] = queue
	} else if queue == nil {
		d.access.Unlock()
		return nil, proxy.ErrBusy
	}
	queue.users++
	d.access.Unlock()
	drop := func() {
		d.access.Lock()
		queue.users--
		if queue.users == 0 {
			delete(d.active, pid)
		}
		d.access.Unlock()
	}
	select {
	case queue.access <- struct{}{}:
	case <-ctx.Done():
		drop()
		return nil, context.Cause(ctx)
	}
	if err := context.Cause(ctx); err != nil {
		<-queue.access
		drop()
		return nil, err
	}
	return func() {
		<-queue.access
		drop()
	}, nil
}

func (d *debugger) beginAttach(pid uint64) (func(), error) {
	d.access.Lock()
	if _, busy := d.active[pid]; busy {
		d.access.Unlock()
		return nil, proxy.ErrBusy
	}
	d.active[pid] = nil
	d.access.Unlock()
	return sync.OnceFunc(func() {
		d.access.Lock()
		delete(d.active, pid)
		d.access.Unlock()
	}), nil
}

func attach(ctx context.Context, device *coredevice.Device, call *proxy.Call) error {
	var pid uint64
	if err := call.Decode(&pid); err != nil {
		return err
	}
	release, err := debuggers.For(device).beginAttach(pid)
	if err != nil {
		return err
	}
	defer release()
	c, err := startJIT(ctx, device, pid)
	if err != nil {
		return err
	}
	if err = call.Accept(nil); err != nil {
		return E.Errors(err, c.detach(device, pid))
	}
	err = c.runJIT(ctx, device, pid)
	release()
	return proxy.WriteError(call.Conn, err)
}
