package coredevice

import (
	"cmp"
	"context"
	"net"
	"net/netip"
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

type directTransport struct {
	address netip.Addr
	rsdPort uint16
}

type Transport struct {
	net.Conn
	direct     *directTransport
	session    controlSession
	mtu        int
	clientName string
	identity   uuid.UUID
	logger     logger.ContextLogger
}

type TransportOptions struct {
	ClientName string
	MTU        int
	Logger     logger.ContextLogger
}

func NewTransport(conn net.Conn, options TransportOptions) *Transport {
	return &Transport{
		Conn:       conn,
		mtu:        cmp.Or(options.MTU, tunnel.DefaultMTU),
		clientName: options.ClientName,
		identity:   handshakeIdentity(options.ClientName, ""),
		logger:     options.Logger,
	}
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
	var connErr, sessionErr error
	if t.Conn != nil {
		connErr = t.Conn.Close()
	}
	if t.session != nil {
		sessionErr = t.session.Close()
	}
	return E.Errors(connErr, sessionErr)
}

func RelayService(ctx context.Context, client, service net.Conn) error {
	return bufio.CopyConn(ctx, &serviceClientConn{client}, service)
}

// os_trace_relay writes to all of its clients from one serial queue, so a
// client that stops reading holds up the others.
const stallTimeout = 5 * time.Second

type serviceClientConn struct {
	net.Conn
}

func (c *serviceClientConn) Write(data []byte) (int, error) {
	err := c.SetWriteDeadline(time.Now().Add(stallTimeout))
	if err != nil {
		return 0, err
	}
	return c.Conn.Write(data)
}

func (c *serviceClientConn) CloseWrite() error {
	return N.CloseWrite(c.Conn)
}
