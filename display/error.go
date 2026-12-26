package display

import (
	"errors"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice"
	"github.com/swipt-automation/libcoredevice/proxy"
)

// CoreDeviceError mediaStreamNotSupportedOnDevice is 9021 and
// mediaStreamSensorInUse is 9022 (DDI 27B5028f CoreDeviceUtilities 0x1b21e4,
// 0x1b1884).
const (
	ErrorCodeUnsupported = 9021
	ErrorCodeMediaInUse  = 9022
)

var errMediaBusy = E.Cause(proxy.ErrBusy, "display stream")

func IsMediaInUse(err error) bool {
	featureError, isFeatureError := errors.AsType[*coredevice.FeatureError](err)
	return errors.Is(err, errMediaBusy) || isFeatureError && featureError.Code == ErrorCodeMediaInUse
}

func IsUnsupported(err error) bool {
	featureError, isFeatureError := errors.AsType[*coredevice.FeatureError](err)
	return isFeatureError && featureError.Code == ErrorCodeUnsupported
}
