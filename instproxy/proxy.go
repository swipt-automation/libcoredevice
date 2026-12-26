package instproxy

import (
	"context"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice"
	"github.com/swipt-automation/libcoredevice/apps"
	"github.com/swipt-automation/libcoredevice/internal/plistconn"
	"github.com/swipt-automation/libcoredevice/proxy"
)

func RegisterProxy(server *proxy.Server, device *coredevice.Device) {
	server.Handle("installationProxy", Service+".shim.remote", func(ctx context.Context, call *proxy.Call) error {
		conn, err := device.DialLockdownService(ctx, Service)
		if err != nil {
			return err
		}
		defer conn.Close()
		if err = call.Accept(nil); err != nil {
			return err
		}
		client := plistconn.New(call.Conn)
		var command map[string]any
		if err = client.Receive(ctx, &command); err != nil {
			return err
		}
		service := plistconn.New(conn)
		apply := func() error {
			if err := service.Send(ctx, command); err != nil {
				return err
			}
			for {
				var reply map[string]any
				if err := service.Receive(ctx, &reply); err != nil {
					return err
				}
				if err := client.Send(ctx, reply); err != nil {
					return err
				}
				if reply["Error"] != nil || reply["Status"] == statusComplete {
					return nil
				}
			}
		}
		var bundleID string
		switch command["Command"] {
		case "Browse":
			return apply()
		case "Install":
			options, _ := command["ClientOptions"].(map[string]any)
			bundleID, _ = options["CFBundleIdentifier"].(string)
		case "Uninstall":
			bundleID, _ = command["ApplicationIdentifier"].(string)
		default:
			return E.New("instproxy: unsupported command")
		}
		if bundleID == "" {
			return E.New("instproxy: missing application identifier")
		}
		return apps.Change(ctx, device, bundleID, apply)
	})
}
