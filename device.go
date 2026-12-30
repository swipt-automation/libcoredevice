package coredevice

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/netip"
	"slices"
	"sync"
	"time"

	"github.com/sagernet/sing/common"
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
)

type ServiceDetail = rsd.ServiceDetail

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
	peer          *rsd.Peer
	queried       sync.Map
	info          DeviceInfo
	logger        logger.ContextLogger
	done          chan struct{}
	closeOnce     sync.Once
	err           error

	identity   uuid.UUID
	ctx        context.Context
	cancel     context.CancelFunc
	rsdMu      sync.Mutex
	servicesMu sync.RWMutex
	resetGen   uint64
	resetCh    chan struct{}
}

const rsdReconnectTimeout = 10 * time.Second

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
	deviceCtx, cancel := context.WithCancel(context.Background())
	d := &Device{
		tunnel:     tun,
		session:    transport.session,
		clientName: transport.clientName,
		logger:     transport.logger,
		done:       make(chan struct{}),
		identity:   transport.identity,
		ctx:        deviceCtx,
		cancel:     cancel,
	}
	err = d.handshake(ctx, transport.identity)
	if err != nil {
		d.fail(err)
		return nil, err
	}
	go d.watch()
	return d, nil
}

func (d *Device) dialRSD(ctx context.Context, identity uuid.UUID) (*xpc.Conn, *rsd.Peer, error) {
	port := d.tunnel.Parameters().ServerRSDPort
	if port == 0 {
		port = rsd.Port
	}
	conn, err := d.tunnel.DialTCP(ctx, port)
	if err != nil {
		return nil, nil, E.Cause(err, "connect to RSD")
	}
	rsdConn, err := xpc.NewConn(ctx, conn, d.logger)
	if err != nil {
		return nil, nil, E.Cause(err, "connect to RSD")
	}
	peer, err := rsd.Handshake(ctx, rsdConn, identity)
	if err != nil {
		rsdConn.Close()
		return nil, nil, err
	}
	return rsdConn, peer, nil
}

func (d *Device) handshake(ctx context.Context, identity uuid.UUID) error {
	rsdConn, peer, err := d.dialRSD(ctx, identity)
	if err != nil {
		return err
	}
	d.rsdConn = rsdConn
	d.setPeer(peer, 0)
	d.logger.Debug("connected to device ", d.info.UDID, ": ", d.info.ProductType, " ", d.info.OSVersion,
		", protocol version ", peer.MessagingProtocolVersion, ", ", len(peer.Services), " services")
	return nil
}

func (d *Device) setPeer(peer *rsd.Peer, gen uint64) {
	properties := peer.Properties
	info := DeviceInfo{Properties: properties}
	info.UDID, _ = properties["UniqueDeviceID"].(string)
	info.ProductType, _ = properties["ProductType"].(string)
	info.OSVersion, _ = properties["OSVersion"].(string)
	info.BuildVersion, _ = properties["BuildVersion"].(string)
	info.DeviceClass, _ = properties["DeviceClass"].(string)
	switch ecid := properties["UniqueChipID"].(type) {
	case uint64:
		info.ECID = ecid
	case int64:
		info.ECID = uint64(ecid)
	}
	d.servicesMu.Lock()
	d.peer = peer
	d.info = info
	d.resetGen = gen
	if d.resetCh != nil {
		close(d.resetCh)
	}
	d.resetCh = make(chan struct{})
	d.servicesMu.Unlock()
}

const (
	rsdKeepaliveInterval = 20 * time.Second
	rsdKeepaliveTimeout  = 10 * time.Second
)

func (d *Device) watch() {
	if d.session != nil {
		go func() {
			err := d.session.Wait()
			d.fail(E.Cause(err, "device control connection closed"))
		}()
	}
	if !d.tunnel.Direct() {
		go func() {
			ticker := time.NewTicker(rsdKeepaliveInterval)
			defer ticker.Stop()
			for {
				select {
				case <-d.done:
					return
				case <-ticker.C:
				}
				conn := d.rsdConnection()
				if conn == nil {
					continue
				}
				pingCtx, cancel := context.WithTimeout(d.ctx, rsdKeepaliveTimeout)
				err := conn.Ping(pingCtx)
				cancel()
				if err != nil {
					d.logger.Debug(E.Cause(err, "RSD keepalive failed"))
					conn.Close()
				}
			}
		}()
	}
	go func() {
		conn := d.rsdConnection()
		if conn == nil {
			return
		}
		var resetPending bool
		for {
			message, err := conn.ReceiveMessage(d.ctx)
			if err != nil {
				if d.ctx.Err() != nil {
					return
				}
				if !resetPending {
					d.fail(E.Cause(err, "RSD connection closed"))
					return
				}
				conn, err = d.reconnectRSD()
				if err != nil {
					d.fail(E.Cause(err, "reconnect RSD after reset"))
					return
				}
				resetPending = false
				continue
			}
			switch message.Body["MessageType"] {
			case "StartTls":
				if message.Body["YesNo"] == true {
					d.logger.Warn("the device asks for TLS on the RSD connection, which is not supported: ", fmt.Sprint(message.Body))
					continue
				}
				err = rsd.DeclineTLS(conn)
				if err != nil {
					d.fail(err)
					return
				}
			// remoted requests a Reset when the Developer Disk Image changes.
			// It waits for Result=Ok before sending ResetGoahead, after which
			// the listener on ServerRSDPort accepts a new RSD handshake on the
			// same tunnel while existing service sockets stay open (iOS 17.3.1
			// 21D61, 0x100007f3c, 0x10000ae28..0x10000aee8, 0x10000c398..0x10000c6b8;
			// iOS 27.3 24C5037i, 0x100007f3c, 0x10000a684..0x10000a72c).
			case "Reset":
				if message.Flags&xpc.FlagWantingReply != 0 {
					if err = conn.Reply(message.ID, map[string]any{"Result": "Ok"}); err != nil {
						d.fail(E.Cause(err, "acknowledge RSD reset"))
						return
					}
					resetPending = true
					continue
				}
				fallthrough
			case "ResetGoahead":
				conn, err = d.reconnectRSD()
				if err != nil {
					d.fail(E.Cause(err, "reconnect RSD after reset"))
					return
				}
				resetPending = false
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

func (d *Device) reconnectRSD() (*xpc.Conn, error) {
	d.rsdMu.Lock()
	old := d.rsdConn
	d.rsdConn = nil
	d.rsdMu.Unlock()
	if old != nil {
		old.Close()
	}
	ctx, cancel := context.WithTimeout(d.ctx, rsdReconnectTimeout)
	defer cancel()
	rsdConn, peer, err := d.dialRSD(ctx, d.identity)
	if err != nil {
		return nil, err
	}
	d.rsdMu.Lock()
	select {
	case <-d.done:
		d.rsdMu.Unlock()
		rsdConn.Close()
		return nil, d.err
	default:
		d.rsdConn = rsdConn
		d.rsdMu.Unlock()
	}
	gen := d.ResetGen() + 1
	d.setPeer(peer, gen)
	d.invalidateQueried(gen)
	info := d.Info()
	d.logger.Debug("reconnected RSD to device ", info.UDID, ": ", info.ProductType, " ", info.OSVersion,
		", protocol version ", peer.MessagingProtocolVersion, ", ", len(peer.Services), " services (reset ", gen, ")")
	return rsdConn, nil
}

func (d *Device) invalidateQueried(gen uint64) {
	d.queried.Range(func(_, value any) bool {
		service := value.(*queriedService)
		select {
		case service.access <- struct{}{}:
			if service.conn != nil && service.gen < gen {
				service.conn.Close()
				service.conn = nil
			}
			<-service.access
		default:
		}
		return true
	})
}

func (d *Device) fail(err error) {
	d.closeOnce.Do(func() {
		d.logger.Debug("device connection closed: ", err)
		d.err = err
		close(d.done)
		if d.cancel != nil {
			d.cancel()
		}
		d.rsdMu.Lock()
		rsdConn := d.rsdConn
		d.rsdConn = nil
		d.rsdMu.Unlock()
		if rsdConn != nil {
			rsdConn.Close()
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
	d.servicesMu.RLock()
	info := d.info
	d.servicesMu.RUnlock()
	return info
}

func (d *Device) HasService(name string) bool {
	peer, _ := d.snapshot()
	_, found := peer.Services[name]
	return found
}

func (d *Device) Services() map[string]uint16 {
	peer, _ := d.snapshot()
	return maps.Clone(peer.Services)
}

func (d *Device) ServiceDetails() map[string]ServiceDetail {
	peer, _ := d.snapshot()
	details := make(map[string]ServiceDetail, len(peer.ServiceDetails))
	for name, detail := range peer.ServiceDetails {
		detail.Features = slices.Clone(detail.Features)
		if detail.UsesRemoteXPC != nil {
			detail.UsesRemoteXPC = new(*detail.UsesRemoteXPC)
		}
		if detail.EncryptSocketData != nil {
			detail.EncryptSocketData = new(*detail.EncryptSocketData)
		}
		detail.EntitlementOverride = cloneProperty(detail.EntitlementOverride)
		detail.Properties = cloneProperty(detail.Properties).(map[string]any)
		details[name] = detail
	}
	return details
}

func cloneProperty(value any) any {
	switch value := value.(type) {
	case map[string]any:
		properties := maps.Clone(value)
		for key, v := range value {
			properties[key] = cloneProperty(v)
		}
		return properties
	case []any:
		return common.Map(value, cloneProperty)
	case []byte:
		return slices.Clone(value)
	case []string:
		return slices.Clone(value)
	default:
		return value
	}
}

func (d *Device) DialService(ctx context.Context, name string) (net.Conn, error) {
	if d.proxy != nil {
		return d.proxy.Open(ctx, "service", name, nil)
	}
	peer, _ := d.snapshot()
	port, found := peer.Services[name]
	if !found {
		return nil, E.Extend(ErrServiceNotFound, name)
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
	gen    uint64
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
		gen := d.ResetGen()
		if service.conn != nil && service.gen != gen {
			service.conn.Close()
			service.conn = nil
		}
		reused := service.conn != nil
		if !reused {
			conn, err := d.DialShim(ctx, name)
			if err != nil {
				if ctx.Err() == nil && !d.Closed() && d.ResetGen() != gen {
					continue
				}
				return err
			}
			service.conn = conn
			service.gen = gen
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
		if !reused && d.ResetGen() == gen {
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

func (d *Device) rsdConnection() *xpc.Conn {
	d.rsdMu.Lock()
	defer d.rsdMu.Unlock()
	return d.rsdConn
}

func (d *Device) Ping(ctx context.Context) error {
	if d.Closed() {
		return cmp.Or(d.Err(), net.ErrClosed)
	}
	if conn := d.rsdConnection(); conn != nil {
		return conn.Ping(ctx)
	}
	return nil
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

func (d *Device) ResetGen() uint64 {
	d.servicesMu.RLock()
	gen := d.resetGen
	d.servicesMu.RUnlock()
	return gen
}

func (d *Device) WaitReset(ctx context.Context, since uint64) (uint64, error) {
	for {
		d.servicesMu.RLock()
		gen := d.resetGen
		ch := d.resetCh
		d.servicesMu.RUnlock()
		if gen > since {
			return gen, nil
		}
		select {
		case <-ch:
		case <-d.done:
			return gen, d.err
		case <-ctx.Done():
			return gen, ctx.Err()
		}
	}
}

func (d *Device) snapshot() (*rsd.Peer, uint64) {
	d.servicesMu.RLock()
	defer d.servicesMu.RUnlock()
	return d.peer, d.resetGen
}
