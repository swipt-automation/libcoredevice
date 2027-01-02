// The lockdownd session follows go-ios (ios/lockdown.go,
// ios/startsession.go; MIT, Copyright (c) 2019 danielpaulus).

package lockdown

import (
	"context"
	"crypto/tls"
	"fmt"
	"maps"
	"net"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	"github.com/swipt-automation/libcoredevice/internal/plistconn"
)

const Port = 62078

// pymobiledevice3 reaches remotepairingdeviced's RPPairing control channel
// through this lockdownd service, where pair-setup needs no consent on the
// device (pymobiledevice3 9c33842,
// pymobiledevice3/remote/tunnel_service.py:1370-1393).
const RemotePairing = "com.apple.dt.remotepairingdeviced.lockdown"

var (
	ErrInvalidService = E.New("InvalidService")
	ErrInvalidHostID  = E.New("InvalidHostID")
)

type Options struct {
	ClientName string
	Dial       func(ctx context.Context, port uint16) (net.Conn, error)
	Record     *PairRecord
	USBMux     bool
	Logger     logger.ContextLogger
}

type Client struct {
	options Options
	logger  logger.ContextLogger
}

func NewClient(options Options) *Client {
	return &Client{options: options, logger: options.Logger}
}

func (c *Client) Probe(ctx context.Context) error {
	conn, err := c.options.Dial(ctx, Port)
	if err != nil {
		return E.Cause(err, "connect to lockdown")
	}
	defer conn.Close()
	reply, err := c.request(ctx, plistconn.New(conn), "QueryType", nil)
	if err != nil {
		return err
	}
	if reply["Type"] != "com.apple.mobile.lockdown" {
		return E.New("lockdown QueryType: unexpected type ", fmt.Sprint(reply["Type"]))
	}
	return nil
}

func (c *Client) GetValue(ctx context.Context, key string) (any, error) {
	conn, err := c.options.Dial(ctx, Port)
	if err != nil {
		return nil, E.Cause(err, "connect to lockdown")
	}
	defer conn.Close()
	reply, err := c.request(ctx, plistconn.New(conn), "GetValue", map[string]any{"Key": key})
	if err != nil {
		return nil, E.Cause(err, key)
	}
	return reply["Value"], nil
}

func (c *Client) SetValue(ctx context.Context, domain, key string, value any) error {
	conn, err := c.options.Dial(ctx, Port)
	if err != nil {
		return E.Cause(err, "connect to lockdown")
	}
	defer conn.Close()
	session, err := c.startSession(ctx, conn)
	if err != nil {
		return err
	}
	_, err = c.request(ctx, session, "SetValue", map[string]any{
		"ProtocolVersion": "2",
		"Domain":          domain,
		"Key":             key,
		"Value":           value,
	})
	if err != nil {
		return E.Cause(err, key)
	}
	return nil
}

func (c *Client) DialService(ctx context.Context, service string) (net.Conn, error) {
	conn, err := c.options.Dial(ctx, Port)
	if err != nil {
		return nil, E.Cause(err, "connect to lockdown")
	}
	defer conn.Close()
	session, err := c.startSession(ctx, conn)
	if err != nil {
		return nil, err
	}
	reply, err := c.request(ctx, session, "StartService", map[string]any{
		"ProtocolVersion": "2",
		"Service":         service,
	})
	if err != nil {
		return nil, E.Cause(err, service)
	}
	port, _ := reply["Port"].(uint64)
	if port == 0 || port > 65535 {
		return nil, E.New("lockdown StartService ", service, ": no port in ", fmt.Sprint(reply))
	}
	c.logger.Debug("started lockdown service ", service, " on port ", port)
	serviceConn, err := c.options.Dial(ctx, uint16(port))
	if err != nil {
		return nil, E.Cause(err, "connect to ", service)
	}
	if reply["EnableServiceSSL"] == true {
		tlsConn := tls.Client(serviceConn, c.tlsConfig())
		err = tlsConn.HandshakeContext(ctx)
		if err != nil {
			serviceConn.Close()
			return nil, E.Cause(err, service, " TLS")
		}
		return tlsConn, nil
	}
	return serviceConn, nil
}

func (c *Client) startSession(ctx context.Context, conn net.Conn) (*plistconn.Conn, error) {
	session := plistconn.New(conn)
	reply, err := c.request(ctx, session, "StartSession", map[string]any{
		"ProtocolVersion": "2",
		"HostID":          c.options.Record.HostID,
		"SystemBUID":      c.options.Record.SystemBUID,
	})
	if err != nil {
		return nil, err
	}
	if reply["EnableSessionSSL"] == true {
		tlsConn := tls.Client(conn, c.tlsConfig())
		err = tlsConn.HandshakeContext(ctx)
		if err != nil {
			return nil, E.Cause(err, "lockdown TLS")
		}
		session = plistconn.New(tlsConn)
	}
	return session, nil
}

func (c *Client) request(ctx context.Context, conn *plistconn.Conn, request string, arguments map[string]any) (map[string]any, error) {
	message := map[string]any{
		"Label":   c.options.ClientName,
		"Request": request,
	}
	maps.Copy(message, arguments)
	var reply map[string]any
	err := conn.Request(ctx, message, &reply)
	if err != nil {
		return nil, E.Cause(err, "lockdown ", request)
	}
	if failure, failed := reply["Error"]; failed {
		switch failure {
		case "InvalidService":
			return nil, E.Cause(ErrInvalidService, "lockdown ", request)
		case "InvalidHostID":
			return nil, E.Cause(ErrInvalidHostID, "lockdown ", request)
		}
		return nil, E.New("lockdown ", request, ": ", fmt.Sprint(failure))
	}
	return reply, nil
}

func (c *Client) tlsConfig() *tls.Config {
	return &tls.Config{
		Certificates:       []tls.Certificate{c.options.Record.Certificate},
		InsecureSkipVerify: true,
	}
}
