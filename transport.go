package coredevice

import (
	"context"
	"net"
	"time"

	"github.com/sagernet/sing/common/bufio"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	N "github.com/sagernet/sing/common/network"
	"github.com/swipt-automation/libcoredevice/internal/tunnel"

	"github.com/google/uuid"
)

// The device leaves a TLS record of more than about 8 KB of data unprocessed
// until a smaller record arrives (iOS 27.3 24C5037i, CoreDeviceProxy over
// USB).
const maxRecord = 8192

type Transport struct {
	net.Conn
	session    controlSession
	mtu        int
	clientName string
	identity   uuid.UUID
	logger     logger.ContextLogger
}

func (t *Transport) Write(data []byte) (int, error) {
	var written int
	for written < len(data) {
		n, err := t.Conn.Write(data[written:min(len(data), written+maxRecord)])
		written += n
		if err != nil {
			return written, err
		}
	}
	return written, nil
}

func (t *Transport) Close() error {
	return E.Errors(t.Conn.Close(), t.session.Close())
}

func (t *Transport) Relay(ctx context.Context, client net.Conn, serviceUsed func(name string)) error {
	stop := context.AfterFunc(ctx, func() {
		t.Close()
		client.Close()
	})
	defer stop()
	defer t.Close()
	go func() {
		_ = t.session.Wait()
		t.Close()
	}()
	return bufio.CopyConn(ctx, &observedConn{relayedConn{client}, tunnel.NewObserver(serviceUsed, t.logger)}, t)
}

func RelayService(ctx context.Context, client, service net.Conn) error {
	return bufio.CopyConn(ctx, &serviceClientConn{relayedConn{client}}, service)
}

// os_trace_relay writes to all of its clients from one serial queue, so a
// client that stops reading holds up the others.
const stallTimeout = 5 * time.Second

type relayedConn struct {
	net.Conn
}

func (c *relayedConn) Write(data []byte) (int, error) {
	err := c.SetWriteDeadline(time.Now().Add(stallTimeout))
	if err != nil {
		return 0, err
	}
	return c.Conn.Write(data)
}

type observedConn struct {
	relayedConn
	observer *tunnel.Observer
}

func (c *observedConn) Read(data []byte) (int, error) {
	n, err := c.relayedConn.Read(data)
	c.observer.Sent(data[:n])
	return n, err
}

func (c *observedConn) Write(data []byte) (int, error) {
	c.observer.Received(data)
	return c.relayedConn.Write(data)
}

type serviceClientConn struct {
	relayedConn
}

func (c *serviceClientConn) CloseWrite() error {
	return N.CloseWrite(c.Conn)
}
