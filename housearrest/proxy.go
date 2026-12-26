package housearrest

import (
	"bufio"
	"context"
	"errors"
	"net"
	"time"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice"
	"github.com/swipt-automation/libcoredevice/internal/plistconn"
	"github.com/swipt-automation/libcoredevice/proxy"
)

// lockdownd limits mobile_house_arrest to five instances until it hands
// the connection to the service (24C5037i lockdownd services.plist:250;
// 24D5036l accepted eight active AFC sessions with their starts staggered).
const startupLimit = 5

var startups = coredevice.ServiceState[chan struct{}]{New: func() chan struct{} { return make(chan struct{}, startupLimit) }}

type vendRequest struct {
	Command    string
	Identifier string
}

type startingConn struct {
	net.Conn
	reader *bufio.Reader
	ready  chan struct{}
}

func (c *startingConn) Read(p []byte) (int, error) {
	<-c.ready
	return c.reader.Read(p)
}

func (r vendRequest) open(ctx context.Context, device *coredevice.Device) (net.Conn, error) {
	if client := device.Proxy(); client != nil {
		return client.Open(ctx, "houseArrest", r, nil)
	}
	slots := startups.For(device)
	select {
	case slots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	for wait := 10 * time.Millisecond; ; wait *= 2 {
		conn, err := device.DialLockdownService(ctx, Service)
		if err == nil {
			err = plistconn.New(conn).Send(ctx, map[string]any{"Command": r.Command, "Identifier": r.Identifier})
			if err != nil {
				conn.Close()
				<-slots
				return nil, err
			}
			c := &startingConn{Conn: conn, reader: bufio.NewReader(conn), ready: make(chan struct{})}
			go func() {
				_, _ = c.reader.Peek(1)
				<-slots
				close(c.ready)
			}()
			return c, nil
		}
		if !errors.Is(err, coredevice.ErrServiceLimit) || wait > 160*time.Millisecond {
			<-slots
			return nil, err
		}
		select {
		case <-ctx.Done():
			<-slots
			return nil, ctx.Err()
		case <-time.After(wait):
		}
	}
}

func RegisterProxy(server *proxy.Server, device *coredevice.Device) {
	server.Handle("houseArrest", Service+".shim.remote", func(ctx context.Context, call *proxy.Call) error {
		var request vendRequest
		if err := call.Decode(&request); err != nil {
			return err
		}
		if request.Command != "VendContainer" && request.Command != "VendDocuments" {
			return E.New("house_arrest: unknown command")
		}
		conn, err := request.open(ctx, device)
		if err != nil {
			return err
		}
		defer conn.Close()
		if err = call.Accept(nil); err != nil {
			return err
		}
		return coredevice.RelayService(ctx, call.Conn, conn)
	})
}
