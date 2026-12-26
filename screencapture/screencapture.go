package screencapture

import (
	"bytes"
	"context"
	"image"
	"image/draw"
	"image/png"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	"github.com/swipt-automation/libcoredevice"
	"github.com/swipt-automation/libcoredevice/display"
)

const (
	serviceName = "com.apple.coredevice.screencaptureservice"
	feature     = "com.apple.coredevice.feature.capturescreenshot"
)

func CapturePNG(ctx context.Context, device *coredevice.Device) ([]byte, error) {
	displays, err := display.New(ctx, device, logger.NOP()).Displays(ctx)
	if err != nil {
		return nil, E.Cause(err, "screencapture: read the displays")
	}
	shown, found := display.Active(displays)
	if !found {
		return nil, E.New("screencapture: the device lists no usable screen among its ", len(displays), " displays")
	}
	return CaptureDisplay(ctx, device, shown)
}

// CaptureScreenshotInput decodes an optional displayUniqueID and a
// requestedFormat, a ScreenshotImageFormat whose only case is "png", and
// CaptureScreenshotOutput encodes image, displayUniqueID and imageFormat (DDI
// 27B5028f CoreDeviceUtilities 0x108444, 0x3efa44, 0x108db8).
// dtscreencaptured renders the primary display at its bounds times its point
// scale and turns the image to the current orientation, but answers it
// unturned for an unknown orientation or when the turned bitmap cannot be made
// (DDI 27B48 dtscreencaptured 0x10000fca8, 0x100010f38, 0x1000135cc,
// 0x100014bd0).
func CaptureDisplay(ctx context.Context, device *coredevice.Device, shown display.DisplayInfo) ([]byte, error) {
	picture, err := capture(ctx, device, shown.UniqueID)
	if err != nil {
		return nil, err
	}
	return upright(picture, shown)
}

// dtscreencaptured turns the picture by the sum of the display's
// currentOrientation and nativeOrientation, in quarter turns (DDI 27B52
// dtscreencaptured 0x100010f4c..0x100010f94, 0x100012588). The picture of
// the inner display of an iPhone Duo at rot90 comes unturned, a quarter turn
// counterclockwise of its interface (iOS 27.2 24B91020).
func upright(picture []byte, shown display.DisplayInfo) ([]byte, error) {
	clockwise := shown.CurrentOrientation == "rot90"
	if !clockwise && shown.CurrentOrientation != "rot270" || shown.Width == shown.Height {
		return picture, nil
	}
	size, err := png.DecodeConfig(bytes.NewReader(picture))
	if err != nil {
		return nil, E.Cause(err, "screencapture: read the screenshot")
	}
	if size.Width != shown.Width || size.Height != shown.Height {
		return picture, nil
	}
	decoded, err := png.Decode(bytes.NewReader(picture))
	if err != nil {
		return nil, E.Cause(err, "screencapture: read the screenshot")
	}
	source := image.NewRGBA(image.Rect(0, 0, size.Width, size.Height))
	draw.Draw(source, source.Rect, decoded, decoded.Bounds().Min, draw.Src)
	turned := image.NewRGBA(image.Rect(0, 0, size.Height, size.Width))
	for y := range size.Height {
		for x := range size.Width {
			toX, toY := y, size.Width-1-x
			if clockwise {
				toX, toY = size.Height-1-y, x
			}
			copy(turned.Pix[turned.PixOffset(toX, toY):][:4], source.Pix[source.PixOffset(x, y):][:4])
		}
	}
	var encoded bytes.Buffer
	encoder := png.Encoder{CompressionLevel: png.BestSpeed}
	err = encoder.Encode(&encoded, turned)
	if err != nil {
		return nil, E.Cause(err, "screencapture: turn the screenshot")
	}
	return encoded.Bytes(), nil
}
