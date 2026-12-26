package instruments

import (
	"context"
	"net"
	"sync"

	"github.com/swipt-automation/libcoredevice"
	"github.com/swipt-automation/libcoredevice/internal/dtx"
	"github.com/swipt-automation/libcoredevice/proxy"
)

func RegisterProxy(server *proxy.Server, device *coredevice.Device) {
	location := &locationProxy{device: device}
	server.Handle(locationService, serviceName, location.serve)
	server.Handle(deviceInfoService, serviceName, func(ctx context.Context, call *proxy.Call) error {
		conn, err := dial(ctx, ctx, device, deviceInfoService, nil)
		if err != nil {
			return err
		}
		defer conn.Close()
		info := &DeviceInfo{conn: conn}
		if err = call.Accept(nil); err != nil {
			return err
		}
		for {
			var pid *uint64
			if err = proxy.Read(call.Conn, &pid); err != nil {
				return err
			}
			var result any
			if pid == nil {
				result, err = info.RunningProcesses(ctx)
			} else {
				result, err = info.Foreground(ctx, *pid)
			}
			if err != nil {
				return proxy.WriteError(call.Conn, err)
			}
			if err = proxy.WriteError(call.Conn, nil); err != nil {
				return err
			}
			if err = proxy.Write(call.Conn, result); err != nil {
				return err
			}
		}
	})
	for _, service := range []string{appStatesService, activityService, sysmonService} {
		server.Handle(service, serviceName, func(ctx context.Context, call *proxy.Call) error {
			var options streamOptions
			if err := call.Decode(&options); err != nil {
				return err
			}
			conn, err := options.start(ctx, ctx, device, service, func(dtx.Event) (any, bool) { return nil, false })
			if err != nil {
				return err
			}
			defer conn.Close()
			if err = call.Accept(nil); err != nil {
				return err
			}
			for {
				event, err := conn.Receive(ctx)
				if err != nil {
					return err
				}
				var message streamMessage
				switch value := event.Payload.(type) {
				case []byte:
					message.Data = value
				case map[string]any:
					message.Notice, err = dtx.MarshalArchive(value)
				case string:
					if value != "applicationStateNotification:" {
						continue
					}
					message.State, err = dtx.MarshalArchive(event.Arguments)
				default:
					continue
				}
				if err != nil {
					return err
				}
				if err = proxy.Write(call.Conn, message); err != nil {
					return err
				}
			}
		})
	}
}

type remoteSession struct {
	conn   net.Conn
	ctx    context.Context
	cancel context.CancelCauseFunc
	access sync.Mutex
}

func newRemoteSession(owner context.Context, conn net.Conn) *remoteSession {
	ctx, cancel := context.WithCancelCause(owner)
	context.AfterFunc(ctx, func() { conn.Close() })
	return &remoteSession{conn: conn, ctx: ctx, cancel: cancel}
}

func (s *remoteSession) request(ctx context.Context, request, response any) error {
	s.access.Lock()
	defer s.access.Unlock()
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if err := context.Cause(s.ctx); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { s.cancel(context.Cause(ctx)) })
	err := proxy.Write(s.conn, request)
	if err == nil {
		err = proxy.ReadError(s.conn)
	}
	if err == nil && response != nil {
		err = proxy.Read(s.conn, response)
	}
	if !stop() {
		err = context.Cause(ctx)
	}
	if err != nil {
		s.cancel(err)
		return context.Cause(s.ctx)
	}
	return nil
}

func (s *remoteSession) Close() error {
	s.cancel(net.ErrClosed)
	return nil
}
