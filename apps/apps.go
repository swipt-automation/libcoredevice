package apps

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"syscall"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice"

	"howett.net/plist"
)

const (
	Service          = "com.apple.coredevice.appservice"
	streamFeature    = "com.apple.coredevice.feature.streamapplist"
	launchFeature    = "com.apple.coredevice.feature.launchapplication"
	processesFeature = "com.apple.coredevice.feature.listprocesses"
	signalFeature    = "com.apple.coredevice.feature.sendsignaltoprocess"

	errorCodeProcessUnknown = 10004

	noSuchProcess = 3

	// FBSOpenApplicationErrorCodeToString names code 3 Security (24A446
	// FrontBoardServices 0x1a7d2512c, table 0x1e0fb6220).
	openApplicationErrorDomain = "FBSOpenApplicationErrorDomain"
	openApplicationSecurity    = 3
)

var ErrUntrusted = E.New("the app or its developer is not trusted")

type App struct {
	BundleID      string
	Name          string
	Path          string
	Version       string
	BundleVersion string
}

// DDI 27B48 advertises both listapps and streamapplist on appservice (DDI
// 27B48 /Library/LaunchDaemons/com.apple.coredevice.dtappserviced.plist), and
// a DDI that offers streamapplist does not answer a non-streaming listapps
// request (pymobiledevice3 90b8d44,
// pymobiledevice3/remote/core_device/app_service.py:36-39).
// An entry's version and bundleVersion carried CFBundleShortVersionString and
// CFBundleVersion, and some system apps had neither (iOS 27.2 24B115).
func List(ctx context.Context, device *coredevice.Device) ([]App, error) {
	if client := device.Proxy(); client != nil {
		var list []App
		err := client.Call(ctx, "apps.list", nil, &list)
		return list, err
	}
	values, err := device.InvokeStreamingFeature(ctx, Service, streamFeature, map[string]any{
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
		path, _ := entry["path"].(string)
		version, _ := entry["version"].(string)
		bundleVersion, _ := entry["bundleVersion"].(string)
		result = append(result, App{BundleID: bundleID, Name: name, Path: path, Version: version, BundleVersion: bundleVersion})
	}
	return result, nil
}

type LaunchOptions struct {
	BundleID          string
	PayloadURL        string
	Arguments         []string
	Environment       map[string]string
	StartStopped      bool
	TerminateExisting bool
	WithoutAnimation  bool
}

// The request follows pymobiledevice3 90b8d44,
// pymobiledevice3/remote/core_device/app_service.py:57-84. LaunchOptions
// encodes payloadURL with the Encodable conformance of Foundation.URL (DDI
// 27B5028f CoreDeviceUtilities 0x396e18..0x396e50), which writes a keyed
// container of relative and an optional base (swift-foundation e577ad6,
// Sources/FoundationEssentials/URL/URL.swift:2048-2073).
func Launch(ctx context.Context, device *coredevice.Device, options LaunchOptions) (uint64, error) {
	if client := device.Proxy(); client != nil {
		var pid uint64
		err := client.Call(ctx, "apps.launch", options, &pid)
		return pid, err
	}
	end, err := (operationKey{bundleID: options.BundleID}).begin(ctx, device)
	if err != nil {
		return 0, err
	}
	defer end()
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
		return 0, E.Cause(err, "apps: launch ", options.BundleID)
	}
	launchOptions := map[string]any{
		"arguments":                     options.Arguments,
		"environmentVariables":          options.Environment,
		"standardIOUsesPseudoterminals": true,
		"startStopped":                  options.StartStopped,
		"terminateExisting":             options.TerminateExisting,
		"user":                          map[string]any{"shortName": "mobile"},
		"platformSpecificOptions":       platformOptions,
	}
	if options.PayloadURL != "" {
		launchOptions["payloadURL"] = map[string]any{"relative": options.PayloadURL}
	}
	input := map[string]any{
		"applicationSpecifier": map[string]any{
			"bundleIdentifier": map[string]any{"_0": options.BundleID},
		},
		"options":               launchOptions,
		"standardIOIdentifiers": map[string]any{},
	}
	output, err := device.InvokeFeature(ctx, Service, launchFeature, input)
	// CoreDeviceError 10004 is processTokenUnavailable, "The process identifier of the launched application could
	// not be determined" (DDI 27B5028f CoreDeviceUtilities 0x1aa928..0x1aa9d0). Relaunching an app whose previous
	// process is still exiting fails with it (iOS 27.2 24B115).
	if featureError, isFeatureError := errors.AsType[*coredevice.FeatureError](err); isFeatureError && options.TerminateExisting && featureError.Code == errorCodeProcessUnknown {
		output, err = device.InvokeFeature(ctx, Service, launchFeature, input)
	}
	if featureError, isFeatureError := errors.AsType[*coredevice.FeatureError](err); isFeatureError && featureError.CausedBy(openApplicationErrorDomain, openApplicationSecurity) {
		return 0, E.Cause1(ErrUntrusted, E.Cause(err, "apps: launch ", options.BundleID))
	}
	if err != nil {
		return 0, E.Cause(err, "apps: launch ", options.BundleID)
	}
	token, _ := output["processToken"].(map[string]any)
	pid, ok := processIdentifier(token)
	if !ok {
		return 0, E.New("apps: launch ", options.BundleID, ": unexpected output: ", fmt.Sprint(output))
	}
	return pid, nil
}

func processIdentifier(token map[string]any) (uint64, bool) {
	switch pid := token["processIdentifier"].(type) {
	case int64:
		return uint64(pid), pid >= 0
	case uint64:
		return pid, true
	}
	return 0, false
}

type Process struct {
	PID        uint64 `json:"pid"`
	Executable string `json:"executable"`
}

// idevice reads processIdentifier and an optional executableURL from each
// process token (idevice d32c818, idevice/src/services/core_device/app_service.rs:70-76,
// 302-322).
func Processes(ctx context.Context, device *coredevice.Device) ([]Process, error) {
	if client := device.Proxy(); client != nil {
		var list []Process
		err := client.Call(ctx, "apps.processes", nil, &list)
		return list, err
	}
	output, err := device.InvokeFeature(ctx, Service, processesFeature, map[string]any{})
	if err != nil {
		return nil, E.Cause(err, "apps: list processes")
	}
	tokens, ok := output["processTokens"].([]any)
	if !ok {
		return nil, E.New("apps: list processes: unexpected output: ", fmt.Sprint(output))
	}
	result := make([]Process, 0, len(tokens))
	for _, value := range tokens {
		token, _ := value.(map[string]any)
		pid, ok := processIdentifier(token)
		if !ok {
			return nil, E.New("apps: unexpected process token: ", fmt.Sprint(value))
		}
		process := Process{PID: pid}
		if executableURL, ok := token["executableURL"].(map[string]any); ok {
			relative, _ := executableURL["relative"].(string)
			parsed, err := url.Parse(relative)
			if err != nil {
				return nil, E.Cause(err, "apps: parse the executable URL of process ", process.PID)
			}
			process.Executable = parsed.Path
		}
		result = append(result, process)
	}
	return result, nil
}

// idevice sends the signal number with a process token holding only
// processIdentifier (idevice d32c818,
// idevice/src/services/core_device/app_service.rs:343-359).
func Signal(ctx context.Context, device *coredevice.Device, pid uint64, signal syscall.Signal) (running bool, err error) {
	if client := device.Proxy(); client != nil {
		err = client.Call(ctx, "apps.signal", signalRequest{pid, signal}, &running)
		return running, err
	}
	end, err := (operationKey{pid: pid}).begin(ctx, device)
	if err != nil {
		return false, err
	}
	defer end()
	_, err = device.InvokeFeature(ctx, Service, signalFeature, map[string]any{
		"process": map[string]any{"processIdentifier": int64(pid)},
		"signal":  int64(signal),
	})
	if featureError, isFeatureError := errors.AsType[*coredevice.FeatureError](err); isFeatureError && featureError.CausedBy("NSPOSIXErrorDomain", noSuchProcess) {
		return false, nil
	}
	if err != nil {
		return false, E.Cause(err, "apps: signal process ", pid)
	}
	return true, nil
}
