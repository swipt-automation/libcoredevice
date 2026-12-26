package instruments

import (
	"context"
	"net"
	"time"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice"
	"github.com/swipt-automation/libcoredevice/internal/dtx"
	"github.com/swipt-automation/libcoredevice/proxy"
)

type streamOptions struct {
	Log               LogOptions
	Interval          time.Duration
	ProcessAttributes []string
	SystemAttributes  []string
}

func (o streamOptions) start(ctx, owner context.Context, device *coredevice.Device, service string, handler dtx.Handler) (*dtx.Conn, error) {
	conn, err := dial(ctx, owner, device, service, handler)
	if err != nil {
		return nil, err
	}
	if service == appStatesService {
		_, err = conn.Invoke(ctx, serviceChannel, "setApplicationStateNotificationsEnabled:", true)
	} else {
		var config map[string]any
		if service == activityService {
			config = activityConfig(o.Log)
		} else {
			config = map[string]any{
				"ur": sysmonDelivery.Milliseconds(), "nohb": true, "bm": int64(0),
				"procAttrs": requested(o.ProcessAttributes, "pid"), "sysAttrs": requested(o.SystemAttributes, "physMemSize"),
				"cpuUsage": true, "sampleInterval": o.Interval.Nanoseconds(),
			}
		}
		if err = conn.Notify(ctx, serviceChannel, "setConfig:", config); err == nil {
			err = conn.Notify(ctx, serviceChannel, "start")
		}
	}
	if err != nil {
		conn.Close()
		return nil, E.Cause(err, "instruments: start ", service)
	}
	return conn, nil
}

type streamMessage struct {
	Data   []byte
	Notice []byte
	State  []byte
}

type eventStream struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
}

func (s *eventStream) open(ctx, owner context.Context, device *coredevice.Device, service string, options streamOptions, handler dtx.Handler) error {
	s.ctx, s.cancel = context.WithCancelCause(owner)
	if client := device.Proxy(); client != nil {
		conn, err := client.Open(ctx, service, options, nil)
		if err != nil {
			s.cancel(err)
			return err
		}
		context.AfterFunc(s.ctx, func() { conn.Close() })
		go s.read(conn, handler)
		return nil
	}
	conn, err := options.start(ctx, s.ctx, device, service, handler)
	if err != nil {
		s.cancel(err)
		return err
	}
	go func() {
		<-conn.Done()
		s.cancel(conn.Err())
	}()
	return nil
}

func (s *eventStream) read(conn net.Conn, handler dtx.Handler) {
	for {
		var message streamMessage
		if err := proxy.Read(conn, &message); err != nil {
			s.cancel(err)
			return
		}
		var event dtx.Event
		var err error
		switch {
		case message.State != nil:
			var args any
			args, err = dtx.UnmarshalArchive(message.State)
			event.Selector = "applicationStateNotification:"
			event.Arguments, _ = args.([]any)
		case message.Notice != nil:
			event.Payload, err = dtx.UnmarshalArchive(message.Notice)
		default:
			event.Payload = message.Data
		}
		if err != nil {
			s.cancel(err)
			return
		}
		handler(event)
	}
}

func (s *eventStream) Done() <-chan struct{} {
	return s.ctx.Done()
}

func (s *eventStream) Err() error {
	return context.Cause(s.ctx)
}

func (s *eventStream) Close() error {
	s.cancel(net.ErrClosed)
	return nil
}
