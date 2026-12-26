package display

import (
	"context"
	"sync"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice"
	"github.com/swipt-automation/libcoredevice/internal/tunnel"
	"github.com/swipt-automation/libcoredevice/proxy"
)

const startStream = "display.start"

type streamRequest struct {
	Type StreamType
	StreamOptions
}

type streamSource struct {
	kind      StreamType
	displayID int
}

func RegisterProxy(server *proxy.Server, device *coredevice.Device) {
	client := New(server.Context(), device, device.Logger())
	var access sync.Mutex
	active := make(map[streamSource]uint32)
	server.Handle(startStream, Service, func(ctx context.Context, call *proxy.Call) error {
		var request streamRequest
		if err := call.Decode(&request); err != nil {
			return err
		}
		source := streamSource{kind: request.Type}
		var start func(context.Context, StreamOptions) (*Stream, error)
		switch request.Type {
		case Video:
			source.displayID = request.DisplayID
			if source.displayID == 0 {
				source.displayID = defaultDisplayID
			}
			start = client.StartVideo
		case Audio:
			start = client.StartAudio
		default:
			return E.New("unknown stream type: ", request.Type)
		}
		access.Lock()
		for other, ssrc := range active {
			if source == other || request.SSRC == ssrc {
				access.Unlock()
				return proxy.ErrBusy
			}
		}
		active[source] = request.SSRC
		access.Unlock()
		stream, err := start(ctx, request.StreamOptions)
		var stopErr error
		if err == nil {
			err = call.Accept(stream.Info())
			if err == nil {
				err = tunnel.RelayUDP(ctx, call.Conn, stream.conn, stream.deviceIP, func(packet []byte, port uint16) error {
					if port != stream.info.DeviceAddress.Port() || !isRTCP(packet) {
						return E.New("invalid RTCP packet or destination")
					}
					return stream.WriteRTCP(packet)
				})
			}
			_ = stream.Close()
			stopErr = stream.WaitStopped()
		}
		access.Lock()
		delete(active, source)
		access.Unlock()
		if err != nil {
			return E.Errors(err, stopErr)
		}
		if err := tunnel.FinishUDP(call.Conn); err != nil {
			return err
		}
		return proxy.WriteError(call.Conn, stopErr)
	})
}
