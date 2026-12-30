package coredevice

import (
	"cmp"
	"context"
	"net"
	"net/netip"

	"github.com/sagernet/sing/common"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	"github.com/swipt-automation/libcoredevice/internal/rsd"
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
	Properties     []byte
	Services       map[string]uint16
	ServiceDetails map[string]serviceDescription
	ResetGen       *uint64
	Address        netip.Addr
	LocalAddress   netip.Addr
}

type serviceDescription struct {
	ServiceDetail
	Properties []byte `json:",omitempty"`
}

func (d *Device) Proxy() *proxy.Client { return d.proxy }

func ConnectProxy(ctx context.Context, conn net.Conn, options TransportOptions) (*Device, error) {
	client, err := proxy.NewClient(conn)
	if err != nil {
		return nil, err
	}
	d := &Device{
		proxy: client, clientName: options.ClientName, logger: cmp.Or(options.Logger, logger.NOP()),
		done: make(chan struct{}),
	}
	desc, err := d.readDescription(ctx, nil)
	if err != nil {
		client.Close()
		return nil, E.Cause(err, "open the device")
	}
	d.remoteAddress = desc.Address
	d.localAddress = desc.LocalAddress
	go func(since *uint64) {
		for since != nil {
			next, err := d.readDescription(context.Background(), since)
			if err != nil {
				d.fail(E.Cause(err, "refresh device services"))
				return
			}
			since = next.ResetGen
		}
		<-client.Done()
		d.fail(E.New("the device proxy closed the connection"))
	}(desc.ResetGen)
	return d, nil
}

func (d *Device) readDescription(ctx context.Context, since *uint64) (*deviceDescription, error) {
	var desc deviceDescription
	if err := d.proxy.Call(ctx, "device", since, &desc); err != nil {
		return nil, err
	}
	properties, _, err := xpc.Unmarshal(desc.Properties)
	if err != nil {
		return nil, E.Cause(err, "decode device properties")
	}
	peer := &rsd.Peer{
		Properties: properties.Body, Services: desc.Services,
		ServiceDetails: make(map[string]ServiceDetail, len(desc.Services)),
	}
	for name, port := range desc.Services {
		service := desc.ServiceDetails[name]
		detail := service.ServiceDetail
		detail.Port = port
		if len(service.Properties) != 0 {
			props, _, err := xpc.Unmarshal(service.Properties)
			if err != nil {
				return nil, E.Cause(err, "decode properties of ", name)
			}
			detail.Properties = props.Body
		}
		peer.ServiceDetails[name] = detail
	}
	d.setPeer(peer, common.PtrValueOrDefault(desc.ResetGen))
	return &desc, nil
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

func RegisterDevice(server *proxy.Server, d *Device) {
	server.Handle("device", "", func(ctx context.Context, call *proxy.Call) error {
		var since *uint64
		if err := call.Decode(&since); err != nil {
			return err
		}
		if since != nil {
			if _, err := d.WaitReset(ctx, *since); err != nil {
				return err
			}
		}
		peer, gen := d.snapshot()
		props, err := xpc.Marshal(xpc.Message{Body: peer.Properties})
		if err != nil {
			return err
		}
		desc := deviceDescription{
			Properties: props, Services: peer.Services, ResetGen: &gen,
			ServiceDetails: make(map[string]serviceDescription, len(peer.ServiceDetails)),
			Address:        d.Address(), LocalAddress: d.LocalAddress(),
		}
		for name, detail := range peer.ServiceDetails {
			service := serviceDescription{ServiceDetail: detail}
			if detail.Properties != nil {
				service.Properties, err = xpc.Marshal(xpc.Message{Body: detail.Properties})
				if err != nil {
					return E.Cause(err, "encode properties of ", name)
				}
			}
			desc.ServiceDetails[name] = service
		}
		return call.Accept(desc)
	})
	server.Handle("service", "", func(ctx context.Context, call *proxy.Call) error {
		var name string
		if err := call.Decode(&name); err != nil {
			return err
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
		if !d.HasService(q.Service) {
			return E.Extend(ErrServiceNotFound, q.Service)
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
