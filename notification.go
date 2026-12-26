package coredevice

import (
	"context"

	E "github.com/sagernet/sing/common/exceptions"
)

// The remote notification proxy relays any Darwin notification it is asked to
// observe (iOS 27.2 24B115). pymobiledevice3 uses this service and sends
// ObserveNotification (pymobiledevice3 1146717,
// pymobiledevice3/services/notification_proxy.py:25,76).
const notificationProxyService = "com.apple.mobile.notification_proxy.shim.remote"

func (d *Device) ObserveNotifications(ctx context.Context, names []string, ready func(), notify func(name string)) error {
	conn, err := d.DialShim(ctx, notificationProxyService)
	if err != nil {
		return err
	}
	defer conn.Close()
	for _, name := range names {
		err = conn.Send(ctx, map[string]any{"Command": "ObserveNotification", "Name": name})
		if err != nil {
			return E.Cause(err, "observe ", name)
		}
	}
	ready()
	for {
		var message struct {
			Command string
			Name    string
		}
		err = conn.Receive(ctx, &message)
		if err != nil {
			return err
		}
		switch message.Command {
		case "RelayNotification":
			notify(message.Name)
		case "ProxyDeath":
			return E.New("the notification proxy stopped")
		}
	}
}
