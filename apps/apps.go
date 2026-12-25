package apps

import (
	"context"
	"fmt"
	"syscall"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice"

	"howett.net/plist"
)

const (
	serviceName   = "com.apple.coredevice.appservice"
	streamFeature = "com.apple.coredevice.feature.streamapplist"
	launchFeature = "com.apple.coredevice.feature.launchapplication"
	signalFeature = "com.apple.coredevice.feature.sendsignaltoprocess"
)

type App struct {
	BundleID string
	Name     string
}

// DDI 27B48 advertises both listapps and streamapplist on appservice (DDI
// 27B48 /Library/LaunchDaemons/com.apple.coredevice.dtappserviced.plist), and
// a DDI that offers streamapplist does not answer a non-streaming listapps
// request (pymobiledevice3 90b8d44,
// pymobiledevice3/remote/core_device/app_service.py:36-39).
func List(ctx context.Context, device *coredevice.Device) ([]App, error) {
	values, err := device.InvokeStreamingFeature(ctx, serviceName, streamFeature, map[string]any{
		"includeAppClips":            false,
		"includeRemovableApps":       true,
		"includeHiddenApps":          false,
		"includeInternalApps":        false,
		"includeDefaultApps":         true,
		"requireContainerAccess":     false,
		"includeAppGroupIdentifiers": false,
		"includeContainerPaths":      false,
	})
	if err != nil {
		return nil, E.Cause(err, "apps: list applications")
	}
	result := make([]App, 0, len(values))
	for _, value := range values {
		entry, _ := value.(map[string]any)
		bundleID, hasBundleID := entry["bundleIdentifier"].(string)
		name, hasName := entry["name"].(string)
		if !hasBundleID || !hasName {
			return nil, E.New("apps: unexpected application entry: ", fmt.Sprint(value))
		}
		result = append(result, App{BundleID: bundleID, Name: name})
	}
	return result, nil
}

type LaunchOptions struct {
	BundleID         string
	WithoutAnimation bool
}

// The request follows pymobiledevice3 90b8d44,
// pymobiledevice3/remote/core_device/app_service.py:57-84.
func Launch(ctx context.Context, device *coredevice.Device, options LaunchOptions) error {
	open := map[string]any{}
	if options.WithoutAnimation {
		// dtappserviced reads platformSpecificOptions before it opens the app with
		// FBSOpenApplicationService (DDI 27B48 dtappserviced 0x10003c5c4,
		// 0x10003c628), and SpringBoardServices names this key
		// SBSOpenApplicationOptionKeyLaunchWithoutAnimation (iOS 27.0.1 24A446).
		open["__LaunchWithoutAnimation"] = true
	}
	platformOptions, err := plist.Marshal(open, plist.XMLFormat)
	if err != nil {
		return E.Cause(err, "apps: launch ", options.BundleID)
	}
	_, err = device.InvokeFeature(ctx, serviceName, launchFeature, map[string]any{
		"applicationSpecifier": map[string]any{
			"bundleIdentifier": map[string]any{"_0": options.BundleID},
		},
		"options": map[string]any{
			"arguments":                     []any{},
			"environmentVariables":          map[string]any{},
			"standardIOUsesPseudoterminals": true,
			"startStopped":                  false,
			"terminateExisting":             false,
			"user":                          map[string]any{"shortName": "mobile"},
			"platformSpecificOptions":       platformOptions,
		},
		"standardIOIdentifiers": map[string]any{},
	})
	if err != nil {
		return E.Cause(err, "apps: launch ", options.BundleID)
	}
	return nil
}

// The request follows idevice d32c818,
// idevice/src/services/core_device/app_service.rs:343-359.
func Signal(ctx context.Context, device *coredevice.Device, pid uint64, signal syscall.Signal) error {
	_, err := device.InvokeFeature(ctx, serviceName, signalFeature, map[string]any{
		"process": map[string]any{"processIdentifier": int64(pid)},
		"signal":  int64(signal),
	})
	if err != nil {
		return E.Cause(err, "apps: signal process ", pid)
	}
	return nil
}
