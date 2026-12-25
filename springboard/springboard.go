package springboard

import (
	"context"
	"fmt"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice"
	"github.com/swipt-automation/libcoredevice/internal/plistconn"
)

// pymobiledevice3 reaches this service over RSD through its shim and reads the
// icon from pngData of the getIconPNGData reply (pymobiledevice3 9537c0a,
// pymobiledevice3/services/springboard.py:25, 51-61). An unknown or
// empty bundle ID gets the generic app icon instead of an error (iOS 27.2
// 24B115).
const serviceName = "com.apple.springboardservices"

func IconPNG(ctx context.Context, device *coredevice.Device, bundleID string) ([]byte, error) {
	conn, err := device.DialLockdownService(ctx, serviceName)
	if err != nil {
		return nil, E.Cause(err, "springboard: read the icon of ", bundleID)
	}
	defer conn.Close()
	var reply map[string]any
	err = plistconn.New(conn).Request(ctx, map[string]any{"command": "getIconPNGData", "bundleId": bundleID}, &reply)
	if err != nil {
		return nil, E.Cause(err, "springboard: read the icon of ", bundleID)
	}
	if message, failed := reply["Error"]; failed {
		return nil, E.New("springboard: read the icon of ", bundleID, ": ", fmt.Sprint(message))
	}
	data, _ := reply["pngData"].([]byte)
	if len(data) == 0 {
		return nil, E.New("springboard: no icon for ", bundleID)
	}
	return data, nil
}

// getIconState answers the pages of the Home Screen, with names in the language
// of the device. The apps in a folder or a widget stack are nested in its entry,
// and an app that is only in the App Library has none (iOS 27.4).
func HomeScreenNames(ctx context.Context, device *coredevice.Device) (map[string]string, error) {
	conn, err := device.DialLockdownService(ctx, serviceName)
	if err != nil {
		return nil, E.Cause(err, "springboard: read the Home Screen")
	}
	defer conn.Close()
	var pages any
	err = plistconn.New(conn).Request(ctx, map[string]any{"command": "getIconState", "formatVersion": "2"}, &pages)
	if err != nil {
		return nil, E.Cause(err, "springboard: read the Home Screen")
	}
	if _, listed := pages.([]any); !listed {
		return nil, E.New("springboard: read the Home Screen: ", fmt.Sprint(pages))
	}
	names := make(map[string]string)
	collectNames(pages, names)
	return names, nil
}

func collectNames(value any, names map[string]string) {
	switch value := value.(type) {
	case []any:
		for _, item := range value {
			collectNames(item, names)
		}
	case map[string]any:
		bundleID, _ := value["bundleIdentifier"].(string)
		name, _ := value["displayName"].(string)
		if bundleID != "" && name != "" {
			names[bundleID] = name
		}
		for _, item := range value {
			collectNames(item, names)
		}
	}
}
