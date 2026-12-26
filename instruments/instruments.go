package instruments

import (
	"context"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice"
	"github.com/swipt-automation/libcoredevice/internal/dtx"
)

const (
	serviceName = "com.apple.instruments.dtservicehub"
	// pymobiledevice3 requests channels with codes counting up from 1
	// (pymobiledevice3 cae0191, pymobiledevice3/dtx/connection.py:84, 274-285).
	serviceChannel = 1
)

func dial(ctx, owner context.Context, device *coredevice.Device, service string, handler dtx.Handler) (*dtx.Conn, error) {
	raw, err := device.DialService(ctx, serviceName)
	if err != nil {
		return nil, E.Cause(err, "instruments: connect")
	}
	conn, err := dtx.NewConn(owner, raw, handler)
	if err != nil {
		return nil, E.Cause(err, "instruments: initialize DTX")
	}
	// pymobiledevice3 announces these capabilities without asking for a reply
	// (pymobiledevice3 cae0191, pymobiledevice3/dtx/connection.py:59-62,
	// pymobiledevice3/dtx/service.py:530-532).
	err = conn.Notify(ctx, 0, "_notifyOfPublishedCapabilities:", map[string]any{
		"com.apple.private.DTXBlockCompression": int64(0), "com.apple.private.DTXConnection": int64(1),
	})
	if err != nil {
		conn.Close()
		return nil, E.Cause(err, "instruments: announce capabilities")
	}
	_, err = conn.Invoke(ctx, 0, "_requestChannelWithCode:identifier:", dtx.Int32(serviceChannel), service)
	if err != nil {
		conn.Close()
		return nil, E.Cause(err, "instruments: open ", service)
	}
	return conn, nil
}

func unsigned(value any) (uint64, bool) {
	switch value := value.(type) {
	case uint64:
		return value, true
	case int64:
		return uint64(value), value >= 0
	}
	return 0, false
}
