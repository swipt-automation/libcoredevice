package instruments

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/swipt-automation/libcoredevice"
	"github.com/swipt-automation/libcoredevice/internal/dtx"
	"github.com/swipt-automation/libcoredevice/proxy"
)

const locationService = "com.apple.instruments.server.services.LocationSimulation"

// pymobiledevice3 sends simulateLocationWithLatitude:longitude: asking for a
// reply and stopLocationSimulation without one, and keeps the connection that
// set a location open for as long as the location is to be simulated
// (pymobiledevice3 cae0191,
// pymobiledevice3/services/dvt/instruments/location_simulation.py:7-14,
// pymobiledevice3/cli/developer/dvt/simulate_location.py:36-38).
type Location struct {
	conn   *dtx.Conn
	client *proxy.Client
	owner  context.Context
	cancel context.CancelCauseFunc
	access sync.Mutex
	remote *remoteSession
}

func DialLocation(ctx, owner context.Context, device *coredevice.Device) (*Location, error) {
	if client := device.Proxy(); client != nil {
		if err := context.Cause(ctx); err != nil {
			return nil, err
		}
		session, cancel := context.WithCancelCause(owner)
		return &Location{client: client, owner: session, cancel: cancel}, nil
	}
	conn, err := dial(ctx, owner, device, locationService, nil)
	if err != nil {
		return nil, err
	}
	return &Location{conn: conn}, nil
}

func (l *Location) Set(ctx context.Context, latitude, longitude float64) error {
	if l.client != nil {
		l.access.Lock()
		defer l.access.Unlock()
		if err := context.Cause(l.owner); err != nil {
			return err
		}
		point := coordinates{latitude, longitude}
		if l.remote != nil {
			return l.remote.request(ctx, point, nil)
		}
		conn, err := l.client.Open(ctx, locationService, point, nil)
		if err != nil {
			return err
		}
		l.remote = newRemoteSession(l.owner, conn)
		return context.Cause(l.owner)
	}
	_, err := l.conn.Invoke(ctx, serviceChannel, "simulateLocationWithLatitude:longitude:", latitude, longitude)
	return err
}

func (l *Location) Clear(ctx context.Context) error {
	if l.client != nil {
		l.access.Lock()
		defer l.access.Unlock()
		if err := context.Cause(l.owner); err != nil {
			return err
		}
		if l.remote == nil {
			return l.client.Call(ctx, locationService, nil, nil)
		}
		err := l.remote.request(ctx, nil, nil)
		l.remote.Close()
		l.remote = nil
		return err
	}
	return l.conn.Notify(ctx, serviceChannel, "stopLocationSimulation")
}

func (l *Location) Close() error {
	if l.client != nil {
		l.cancel(net.ErrClosed)
		return nil
	}
	return l.conn.Close()
}

func (l *Location) Err() error {
	if l.client != nil {
		l.access.Lock()
		defer l.access.Unlock()
		if l.remote != nil {
			return context.Cause(l.remote.ctx)
		}
		return context.Cause(l.owner)
	}
	return l.conn.Err()
}

type coordinates struct {
	Latitude, Longitude float64
}

type locationProxy struct {
	device *coredevice.Device
	busy   atomic.Bool
}

func (p *locationProxy) serve(ctx context.Context, call *proxy.Call) error {
	var point *coordinates
	if err := call.Decode(&point); err != nil {
		return err
	}
	if point == nil {
		if p.busy.Load() {
			return proxy.ErrBusy
		}
		return call.Accept(nil)
	}
	if !p.busy.CompareAndSwap(false, true) {
		return proxy.ErrBusy
	}
	conn, err := dial(ctx, ctx, p.device, locationService, nil)
	if err != nil {
		p.busy.Store(false)
		return err
	}
	location := &Location{conn: conn}
	release := sync.OnceFunc(func() {
		conn.Close()
		p.busy.Store(false)
	})
	defer release()
	if err = location.Set(ctx, point.Latitude, point.Longitude); err != nil {
		return err
	}
	if err = call.Accept(nil); err != nil {
		return err
	}
	go func() {
		select {
		case <-conn.Done():
			_ = call.Conn.SetReadDeadline(time.Now())
		case <-ctx.Done():
		}
	}()
	for {
		if err = proxy.Read(call.Conn, &point); err != nil {
			return err
		}
		if point == nil {
			err = location.Clear(ctx)
			release()
			return proxy.WriteError(call.Conn, err)
		}
		if err = location.Set(ctx, point.Latitude, point.Longitude); err != nil {
			return proxy.WriteError(call.Conn, err)
		}
		if err = proxy.WriteError(call.Conn, nil); err != nil {
			return err
		}
	}
}
