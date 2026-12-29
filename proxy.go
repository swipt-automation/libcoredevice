package coredevice

import (
	"cmp"
	"context"
	"net"
	"net/netip"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	"github.com/swipt-automation/libcoredevice/internal/xpc"
	"github.com/swipt-automation/libcoredevice/proxy"

	"howett.net/plist"
)

func init() {
	proxy.RegisterError("noReply", ErrNoReply)
	proxy.RegisterError("serviceNotFound", ErrServiceNotFound)
	proxy.RegisterError("locked", ErrLocked)
	proxy.RegisterError("serviceLimit", ErrServiceLimit)
}

type deviceDescription struct {
	Properties   []byte
	Services     map[string]uint16
	Address      netip.Addr
	LocalAddress netip.Addr
}

func (d *Device) Proxy() *proxy.Client { return d.proxy }

func ConnectProxy(ctx context.Context, conn net.Conn, options TransportOptions) (*Device, error) {
	client, err := proxy.NewClient(conn)
	if err != nil {
		return nil, err
	}
	var desc deviceDescription
	err = client.Call(ctx, "device", nil, &desc)
	if err != nil {
		client.Close()
		return nil, E.Cause(err, "open the device")
	}
	properties, _, err := xpc.Unmarshal(desc.Properties)
	if err != nil {
		client.Close()
		return nil, E.Cause(err, "decode device properties")
	}
	d := &Device{
		proxy: client, clientName: options.ClientName, logger: cmp.Or(options.Logger, logger.NOP()),
		done: make(chan struct{}), services: desc.Services,
		remoteAddress: desc.Address, localAddress: desc.LocalAddress,
		resetCh: make(chan struct{}),
	}
	d.setProperties(properties.Body)
	go func() {
		<-client.Done()
		d.fail(E.New("the device proxy closed the connection"))
	}()
	return d, nil
}

type serviceQuery struct {
	Service string
	Message map[string]any
}

func (d *Device) proxyQuery(ctx context.Context, name string, message map[string]any, reply any) error {
	var data []byte
	err := d.proxy.Call(ctx, "query", serviceQuery{name, message}, &data)
	if err != nil {
		return err
	}
	_, err = plist.Unmarshal(data, reply)
	return err
}

const (
	diagnosticsService = "com.apple.mobile.diagnostics_relay.shim.remote"
	springboardService = "com.apple.springboardservices.shim.remote"
)

func RegisterDevice(server *proxy.Server, d *Device) {
	server.Manage(remoteLockdownService, diagnosticsService, springboardService)
	server.Handle("device", "", func(ctx context.Context, call *proxy.Call) error {
		properties, services := d.snapshot()
		props, err := xpc.Marshal(xpc.Message{Body: properties})
		if err != nil {
			return err
		}
		return call.Accept(deviceDescription{props, services, d.Address(), d.LocalAddress()})
	})
	server.Handle("service", "", func(ctx context.Context, call *proxy.Call) error {
		var name string
		if err := call.Decode(&name); err != nil {
			return err
		}
		if !server.CanOpen(name) {
			return E.Extend(ErrServiceNotFound, name)
		}
		service, err := d.DialService(ctx, name)
		if err != nil {
			return err
		}
		defer service.Close()
		call.Used(name)
		if err = call.Accept(nil); err != nil {
			return err
		}
		return RelayService(ctx, call.Conn, service)
	})
	server.Handle("query", "", func(ctx context.Context, call *proxy.Call) error {
		var q serviceQuery
		if err := call.Decode(&q); err != nil {
			return err
		}
		switch q.Service {
		case remoteLockdownService:
			if q.Message["Request"] != "GetValue" {
				return ErrServiceNotFound
			}
		case diagnosticsService:
			if q.Message["Request"] != "IORegistry" {
				return ErrServiceNotFound
			}
		case springboardService:
			if q.Message["command"] != "getIconPNGData" && q.Message["command"] != "getIconState" {
				return ErrServiceNotFound
			}
		default:
			return ErrServiceNotFound
		}
		call.Used(q.Service)
		var reply any
		if err := d.Query(ctx, q.Service, q.Message, &reply); err != nil {
			return err
		}
		data, err := plist.Marshal(reply, plist.BinaryFormat)
		if err != nil {
			return err
		}
		return call.Accept(data)
	})
}
