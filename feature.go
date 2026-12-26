package coredevice

import (
	"context"
	"fmt"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice/internal/nserror"
	"github.com/swipt-automation/libcoredevice/internal/xpc"

	"github.com/google/uuid"
)

type FeatureError = nserror.FeatureError

// pymobiledevice3 uses CoreDevice 629.3 and DDI protocol 2 (pymobiledevice3
// 1146717, pymobiledevice3/remote/core_device/core_device_service.py:10-19, 78-79).
var coreDeviceVersion = map[string]any{
	"components":              []any{uint64(629), uint64(3)},
	"originalComponentsCount": int64(2),
	"stringValue":             "629.3",
}

func FeatureRequest(deviceIdentifier, feature, action string, input map[string]any) map[string]any {
	request := map[string]any{
		"CoreDevice.CoreDeviceDDIProtocolVersion": int64(2),
		"CoreDevice.action":                       map[string]any{},
		"CoreDevice.coreDeviceVersion":            coreDeviceVersion,
		"CoreDevice.deviceIdentifier":             deviceIdentifier,
		"CoreDevice.featureIdentifier":            feature,
		"CoreDevice.input":                        input,
		"CoreDevice.invocationIdentifier":         uuid.NewString(),
	}
	if action != "" {
		request["CoreDevice.actionIdentifier"] = action
	}
	return request
}

func InvokeFeature(ctx context.Context, conn *xpc.Conn, deviceIdentifier, feature, action string, input map[string]any) (map[string]any, error) {
	reply, err := conn.Request(ctx, FeatureRequest(deviceIdentifier, feature, action, input))
	if ctx.Err() != nil {
		err = context.Cause(ctx)
	}
	if err != nil {
		return nil, E.Cause(err, feature)
	}
	return FeatureOutput(feature, reply)
}

func (d *Device) InvokeFeature(ctx context.Context, service, feature string, input map[string]any) (map[string]any, error) {
	conn, err := d.DialXPC(ctx, service)
	if err != nil {
		return nil, E.Cause(err, feature)
	}
	defer conn.Close()
	return InvokeFeature(ctx, conn, uuid.NewString(), feature, "", input)
}

// The input and the streaming side channel follow pymobiledevice3 90b8d44,
// pymobiledevice3/remote/core_device/app_service.py:41-54 and
// pymobiledevice3/remote/core_device/core_device_service.py:46-63, 95-135.
func (d *Device) InvokeStreamingFeature(ctx context.Context, service, feature string, input map[string]any) ([]any, error) {
	conn, err := d.DialXPC(ctx, service)
	if err != nil {
		return nil, E.Cause(err, feature)
	}
	defer conn.Close()
	err = conn.SendContext(ctx, FeatureRequest(uuid.NewString(), feature, "", map[string]any{
		"actualInput": input,
		"streamProxy": map[string]any{"sideChannel": uuid.New()},
	}), true)
	if err != nil {
		return nil, E.Cause(err, feature)
	}
	var elements []any
	for {
		message, err := conn.ReceiveMessage(ctx)
		if err != nil {
			return nil, E.Cause(err, feature)
		}
		if len(message.Body) == 0 {
			continue
		}
		status, isStatus := message.Body["CoreDevice.XPCMessageKey.sideChannelStatus"].(map[string]any)
		if !isStatus {
			_, err = FeatureOutput(feature, message.Body)
			if err != nil {
				return nil, err
			}
			return nil, E.New(feature, ": missing stream status")
		}
		if failure, failed := status["receivedError"]; failed {
			return nil, E.New(feature, ": stream failed: ", fmt.Sprint(failure))
		}
		if _, finished := status["finishStreaming"]; finished {
			return elements, nil
		}
		pushing, _ := status["pushing"].(map[string]any)
		pushed, isArray := pushing["elements"].([]any)
		if !isArray {
			return nil, E.New(feature, ": unexpected stream status: ", fmt.Sprint(status))
		}
		elements = append(elements, pushed...)
	}
}

// Launching com.apple.ActivityMessagesApp failed with CoreDeviceError 10002,
// "The application failed to launch." (DDI 27B5028f CoreDeviceUtilities
// 0x1aa85c); only its NSUnderlyingError chain names
// FBSOpenApplicationServiceErrorDomain 1 and FBSOpenApplicationErrorDomain 4
// (iOS 27.2 24B115).
func FeatureOutput(feature string, reply map[string]any) (map[string]any, error) {
	if output, isDictionary := reply["CoreDevice.output"].(map[string]any); isDictionary {
		return output, nil
	}
	nsError, isDictionary := reply["CoreDevice.error"].(map[string]any)
	if !isDictionary {
		return nil, E.New(feature, ": unexpected reply: ", fmt.Sprint(reply))
	}
	result := &FeatureError{Feature: feature, Levels: nserror.Chain(nsError)}
	if len(result.Levels) > 0 {
		result.Code = result.Levels[0].Code
	}
	return nil, result
}

func (d *Device) DialXPC(ctx context.Context, service string) (*xpc.Conn, error) {
	conn, err := d.DialService(ctx, service)
	if err != nil {
		return nil, err
	}
	xpcConn, err := xpc.NewConn(ctx, conn, d.logger)
	if err != nil {
		return nil, E.Cause(err, "connect to ", service)
	}
	return xpcConn, nil
}
