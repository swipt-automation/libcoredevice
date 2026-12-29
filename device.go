package coredevice

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"sync"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	"github.com/swipt-automation/libcoredevice/internal/plistconn"
	"github.com/swipt-automation/libcoredevice/internal/rsd"
	"github.com/swipt-automation/libcoredevice/internal/tunnel"
	"github.com/swipt-automation/libcoredevice/internal/xpc"
	"github.com/swipt-automation/libcoredevice/proxy"

	"github.com/google/uuid"
)

var (
	ErrLocked          = rsd.ErrLocked
	ErrServiceLimit    = rsd.ErrServiceLimit
	ErrNoReply         = E.New("the service closed the connection without a reply")
	ErrServiceNotFound = E.New("the device does not offer the service")
	ErrServicesChanged = E.New("the device reset its service list")
)

type DeviceInfo struct {
	UDID         string
	ProductType  string
	OSVersion    string
	BuildVersion string
	DeviceClass  string
	ECID         uint64
	Properties   map[string]any
}

type Device struct {
	tunnel        *tunnel.Tunnel
	proxy         *proxy.Client
	remoteAddress netip.Addr
	localAddress  netip.Addr
	state         sync.Map
	session       controlSession
	clientName    string
	rsdConn       *xpc.Conn
	services      map[string]uint16
	queried       sync.Map
	info          DeviceInfo
	logger        logger.ContextLogger
	done          chan struct{}
	closeOnce     sync.Once
	err           error
}

type controlSession interface {
	io.Closer
	Wait() error
}

func Connect(ctx context.Context, transport *Transport) (*Device, error) {
	var (
		tun *tunnel.Tunnel
		err error
	)
	if transport.direct != nil {
		tun = tunnel.OpenDirect(transport.direct.address, transport.direct.rsdPort, transport.session, transport.logger)
	} else {
		tun, err = tunnel.Open(ctx, transport, transport.mtu, transport.logger)
		if err != nil {
			return nil, err
		}
	}
	d := &Device{
		tunnel:     tun,
		session:    transport.session,
		clientName: transport.clientName,
		logger:     transport.logger,
		done:       make(chan struct{}),
	}
	err = d.handshake(ctx, transport.identity)
	if err != nil {
		d.fail(err)
		return nil, err
	}
	go d.watch()
	return d, nil
}

func (d *Device) handshake(ctx context.Context, identity uuid.UUID) error {
	port := d.tunnel.Parameters().ServerRSDPort
	if port == 0 {
		port = rsd.Port
	}
	conn, err := d.tunnel.DialTCP(ctx, port)
	if err != nil {
		return E.Cause(err, "connect to RSD")
	}
	d.rsdConn, err = xpc.NewConn(ctx, conn, d.logger)
	if err != nil {
		return E.Cause(err, "connect to RSD")
	}
	peer, err := rsd.Handshake(ctx, d.rsdConn, identity)
	if err != nil {
		return err
	}
	d.services = peer.Services
	properties := peer.Properties
	d.setProperties(properties)
	d.logger.Debug("connected to device ", d.info.UDID, ": ", d.info.ProductType, " ", d.info.OSVersion,
		", protocol version ", peer.MessagingProtocolVersion, ", ", len(d.services), " services")
	return nil
}

func (d *Device) setProperties(properties map[string]any) {
	d.info = DeviceInfo{Properties: properties}
	d.info.UDID, _ = properties["UniqueDeviceID"].(string)
	d.info.ProductType, _ = properties["ProductType"].(string)
	d.info.OSVersion, _ = properties["OSVersion"].(string)
	d.info.BuildVersion, _ = properties["BuildVersion"].(string)
	d.info.DeviceClass, _ = properties["DeviceClass"].(string)
	switch ecid := properties["UniqueChipID"].(type) {
	case uint64:
		d.info.ECID = ecid
	case int64:
		d.info.ECID = uint64(ecid)
	}
}

func (d *Device) watch() {
	if d.session != nil {
		go func() {
			err := d.session.Wait()
			d.fail(E.Cause(err, "device control connection closed"))
		}()
	}
	go func() {
		for {
			message, err := d.rsdConn.ReceiveMessage(context.Background())
			if err != nil {
				d.fail(E.Cause(err, "RSD connection closed"))
				return
			}
			switch message.Body["MessageType"] {
			case "StartTls":
				if message.Body["YesNo"] == true {
					d.logger.Warn("the device asks for TLS on the RSD connection, which is not supported: ", fmt.Sprint(message.Body))
					continue
				}
				err = rsd.DeclineTLS(d.rsdConn)
				if err != nil {
					d.fail(err)
					return
				}
			// remoted requests a Reset when the Developer Disk Image changes.
			// It waits for Result=Ok before sending ResetGoahead and expecting
			// a new handshake (iOS 17.3.1 21D61, 0x10000ae28..0x10000aee8,
			// 0x10000c398..0x10000c6b8).
			case "Reset":
				if message.Flags&xpc.FlagWantingReply != 0 {
					if err = d.rsdConn.Reply(message.ID, map[string]any{"Result": "Ok"}); err != nil {
						d.fail(E.Cause(err, "acknowledge RSD reset"))
						return
					}
					continue
				}
				fallthrough
			case "ResetGoahead":
				d.fail(ErrServicesChanged)
				return
			default:
				d.logger.Debug("RSD message, flags ", message.Flags, ": ", fmt.Sprint(message.Body))
			}
		}
	}()
	select {
	case <-d.tunnel.Done():
		d.fail(E.Cause(d.tunnel.Err(), "tunnel closed"))
	case <-d.done:
	}
}

func (d *Device) fail(err error) {
	d.closeOnce.Do(func() {
		d.logger.Debug("device connection closed: ", err)
		d.err = err
		close(d.done)
		if d.rsdConn != nil {
			d.rsdConn.Close()
		}
		if d.proxy != nil {
			d.proxy.Close()
		} else {
			d.tunnel.Close()
		}
	})
}

func (d *Device) Address() netip.Addr {
	if d.proxy != nil {
		return d.remoteAddress
	}
	return d.tunnel.Parameters().ServerAddress
}

func (d *Device) LocalAddress() netip.Addr {
	if d.proxy != nil {
		return d.localAddress
	}
	return d.tunnel.Parameters().ClientAddress
}

func (d *Device) TransportAddr() (local netip.AddrPort, remote netip.AddrPort) {
	if d.proxy != nil {
		return
	}
	return d.tunnel.LocalAddr(), d.tunnel.RemoteAddr()
}

func (d *Device) ClientName() string {
	return d.clientName
}

func (d *Device) Info() DeviceInfo {
	return d.info
}

func (d *Device) HasService(name string) bool {
	_, found := d.services[name]
	return found
}

func (d *Device) DialService(ctx context.Context, name string) (net.Conn, error) {
	port, found := d.services[name]
	if !found {
		return nil, E.Extend(ErrServiceNotFound, name)
	}
	if d.proxy != nil {
		return d.proxy.Open(ctx, "service", name, nil)
	}
	conn, err := d.tunnel.DialTCP(ctx, port)
	if err != nil {
		return nil, E.Cause(err, "connect to ", name)
	}
	return conn, nil
}

func (d *Device) DialShim(ctx context.Context, name string) (*plistconn.Conn, error) {
	conn, err := d.dialShim(ctx, name)
	if err != nil {
		return nil, err
	}
	return plistconn.New(conn), nil
}

type queriedService struct {
	access chan struct{}
	conn   *plistconn.Conn
}

func (d *Device) Query(ctx context.Context, name string, message map[string]any, reply any) error {
	if d.proxy != nil {
		return d.proxyQuery(ctx, name, message, reply)
	}
	loaded, _ := d.queried.LoadOrStore(name, &queriedService{access: make(chan struct{}, 1)})
	service := loaded.(*queriedService)
	select {
	case service.access <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-service.access }()
	for {
		reused := service.conn != nil
		if !reused {
			conn, err := d.DialShim(ctx, name)
			if err != nil {
				return err
			}
			service.conn = conn
		}
		err := service.conn.Request(ctx, message, reply)
		if err == nil {
			return nil
		}
		service.conn.Close()
		service.conn = nil
		if ctx.Err() != nil || d.Closed() {
			return err
		}
		if !reused {
			if errors.Is(err, io.EOF) {
				return ErrNoReply
			}
			return err
		}
	}
}

// pymobiledevice3 reaches a lockdown service in a tunnel through NAME.shim.remote
// (pymobiledevice3 9537c0a, pymobiledevice3/services/installation_proxy.py:78,
// pymobiledevice3/services/afc.py:336).
func (d *Device) DialLockdownService(ctx context.Context, name string) (net.Conn, error) {
	if d.proxy != nil {
		switch name {
		case "com.apple.mobile.installation_proxy":
			return d.proxy.Open(ctx, "installationProxy", nil, nil)
		}
	}
	return d.dialShim(ctx, name+".shim.remote")
}

func (d *Device) dialShim(ctx context.Context, name string) (net.Conn, error) {
	conn, err := d.DialService(ctx, name)
	if err != nil {
		return nil, err
	}
	err = rsd.Checkin(ctx, conn, d.clientName)
	if err != nil {
		conn.Close()
		return nil, E.Cause(err, "connect to ", name)
	}
	return conn, nil
}

func (d *Device) Logger() logger.ContextLogger { return d.logger }

type ServiceState[T any] struct {
	New func() T
}

func (s *ServiceState[T]) For(device *Device) T {
	if value, loaded := device.state.Load(s); loaded {
		return value.(T)
	}
	actual, _ := device.state.LoadOrStore(s, s.New())
	return actual.(T)
}

func (d *Device) Close() error {
	d.fail(net.ErrClosed)
	return nil
}

func (d *Device) Done() <-chan struct{} {
	return d.done
}

func (d *Device) Closed() bool {
	if d.proxy != nil {
		return d.Err() != nil
	}
	select {
	case <-d.done:
		return true
	case <-d.tunnel.Done():
		return true
	default:
		return false
	}
}

func (d *Device) Err() error {
	select {
	case <-d.done:
		return d.err
	default:
		return nil
	}
}
