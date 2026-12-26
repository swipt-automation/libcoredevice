package coredevice

import (
	"context"
	"errors"
	"syscall"

	E "github.com/sagernet/sing/common/exceptions"
	N "github.com/sagernet/sing/common/network"
	"github.com/swipt-automation/libcoredevice/internal/tunnel"
	"github.com/swipt-automation/libcoredevice/proxy"
)

type (
	UDPConn  = tunnel.UDPConn
	Datagram = tunnel.Datagram
)

const bindUDP = "udp.bind"

func (d *Device) ListenUDP(ctx context.Context, port uint16, options N.ReadWaitOptions) (*UDPConn, error) {
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	if client := d.Proxy(); client != nil {
		var bound uint16
		conn, err := client.Open(ctx, bindUDP, port, &bound)
		if err != nil {
			return nil, err
		}
		udp := tunnel.NewRemoteUDP(conn, bound, d.Address(), options)
		go tunnel.ReceiveUDP(udp, nil)
		return udp, nil
	}
	udp, err := d.tunnel.ListenUDP(port, options)
	if port != 0 && errors.Is(err, syscall.EADDRINUSE) {
		return nil, E.Errors(err, proxy.ErrBusy)
	}
	return udp, err
}

func RegisterUDP(server *proxy.Server, device *Device) {
	server.Handle(bindUDP, bindUDP, func(ctx context.Context, call *proxy.Call) error {
		var port uint16
		if err := call.Decode(&port); err != nil {
			return err
		}
		udp, err := device.ListenUDP(ctx, port, N.ReadWaitOptions{})
		if err != nil {
			return err
		}
		defer udp.Close()
		if err := call.Accept(udp.Port()); err != nil {
			return err
		}
		return udp.Relay(ctx, call.Conn)
	})
}
