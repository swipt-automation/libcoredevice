// DDI 27B52 ships the same dtremotedisplayd, dtuhidd and dtpasteboardd
// binaries in usr/libexec of its personalized and cryptex images. Its
// PersonalizedDMG identities name ApBoardID and ApChipID; its cryptex identity
// has neither (022-22446-061.dmg, 022-22432-061.dmg and BuildManifest.plist).
package imagemounter

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	"github.com/swipt-automation/libcoredevice"
)

const (
	mounterService = "com.apple.mobile.mobile_image_mounter"
	// mobile_storage_proxy exposes the image-mounter commands through this
	// RemoteXPC bridge (pymobiledevice3 cae0191,
	// pymobiledevice3/services/storage_mounter_bridge.py:24-35).
	mounterBridgeService = "com.apple.mobile.storage_mounter_proxy.bridge"
	// pymobiledevice3 uses this RemoteXPC service for cryptexd
	// (pymobiledevice3 9c33842, pymobiledevice3/services/cryptexd.py:384).
	cryptexService = "com.apple.security.cryptexd.remote"

	// pymobiledevice3 identifies the DDI cryptex as com.apple.MobileAsset.DDI
	// (pymobiledevice3 9c33842, pymobiledevice3/services/cryptexd.py:113).
	ddiCryptexIdentifier = "com.apple.MobileAsset.DDI"

	// pymobiledevice3 uses ImageType Personalized and queries the nonce and
	// stored ticket with PersonalizedImageType DeveloperDiskImage
	// (pymobiledevice3 9c33842,
	// pymobiledevice3/services/mobile_image_mounter.py:374,401-403,432).
	personalizedImageType = "Personalized"
	personalizedDDIType   = "DeveloperDiskImage"

	// pymobiledevice3 unmounts the personalized image at this path
	// (pymobiledevice3 9537c0a, pymobiledevice3/services/mobile_image_mounter.py:448-450).
	developerMountPath = "/System/Developer"

	resetWaitTimeout = 5 * time.Second
)

var (
	ErrAlreadyMounted   = E.New("imagemounter: a Developer Disk Image is already mounted")
	ErrDeveloperModeOff = E.New("imagemounter: Developer Mode is off")
)

type Client struct {
	device *coredevice.Device
	logger logger.ContextLogger
}

func New(device *coredevice.Device, logger logger.ContextLogger) *Client {
	return &Client{device: device, logger: logger}
}

type Status struct {
	DeveloperMode bool
	Mounted       Variant
	Build         string
	CryptexError  error
}

func (c *Client) Status(ctx context.Context) (Status, error) {
	var (
		status       Status
		personalized bool
		image        map[string]any
	)
	err := c.withMounter(ctx, func(conn *mounterConn) error {
		var err error
		status.DeveloperMode, err = conn.developerModeStatus()
		if err != nil {
			return err
		}
		personalized, err = conn.imageMounted(personalizedImageType)
		if err != nil {
			return err
		}
		image, err = conn.developerImage()
		return err
	})
	if err != nil {
		return Status{}, err
	}
	info, _ := image["PersonalizedImageVersionInfo"].(map[string]any)
	status.Build, _ = info["ProductBuildVersion"].(string)
	if personalized || image != nil {
		status.Mounted = Personalized
	}
	if !c.device.HasService(cryptexService) {
		return status, nil
	}
	entry, err := c.ddiCryptex(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return Status{}, ctx.Err()
		}
		if cause := c.device.Err(); cause != nil {
			return Status{}, cause
		}
		c.logger.Warn(E.Cause(err, "list installed cryptexes"))
		status.CryptexError = err
	}
	if entry != nil {
		status.Mounted = Cryptex
	}
	return status, nil
}

func (c *Client) Mount(ctx context.Context, image *Image, variant Variant) error {
	status, err := c.Status(ctx)
	if err != nil {
		return err
	}
	if status.Mounted != None {
		return ErrAlreadyMounted
	}
	if !status.DeveloperMode {
		return ErrDeveloperModeOff
	}
	if err = checkUnlocked(ctx, c.device); err != nil {
		return err
	}
	install, err := c.prepare(ctx, image, variant)
	if err != nil {
		return err
	}
	gen := c.device.ResetGen()
	if err = install(ctx); err != nil {
		return err
	}
	_, err = waitReset(ctx, c.device, gen)
	return err
}

func (c *Client) prepare(ctx context.Context, image *Image, variant Variant) (func(ctx context.Context) error, error) {
	if variant == Personalized {
		return c.preparePersonalized(ctx, image)
	}
	return c.prepareCryptex(ctx, image)
}

func (c *Client) Unmount(ctx context.Context, variant Variant) error {
	if variant == Personalized {
		return c.withMounter(ctx, func(conn *mounterConn) error {
			const command = "UnmountImage"
			reply, err := conn.request(map[string]any{"Command": command, "MountPath": developerMountPath})
			if err != nil {
				return err
			}
			return conn.expectStatus(command, reply, "Complete")
		})
	}
	// pymobiledevice3 names the cryptex to uninstall by
	// remote-cryptex-identifier (pymobiledevice3 1146717,
	// pymobiledevice3/services/cryptexd.py:675-690).
	_, err := c.invokeCryptexd(ctx, "uninstall", map[string]any{"remote-cryptex-identifier": ddiCryptexIdentifier}, nil)
	return err
}

// cryptexd blocks indefinitely waiting for device unlock if install loads a
// trust cache while the device is locked, stalling copy-installed queries until
// unlock (iOS 27.3 24C5037i, cryptexd 0x1000200fc, 0x10003ccac..0x10003d268).
func checkUnlocked(ctx context.Context, device *coredevice.Device) error {
	locked, err := device.Locked(ctx)
	switch {
	case err == nil:
		if locked {
			return coredevice.ErrLocked
		}
		return nil
	case errors.Is(err, coredevice.ErrLocked):
		return coredevice.ErrLocked
	case errors.Is(err, coredevice.ErrServiceNotFound):
		return nil
	case ctx.Err() != nil:
		return ctx.Err()
	case device.Err() != nil:
		return device.Err()
	default:
		return err
	}
}

func waitReset(ctx context.Context, device *coredevice.Device, since uint64) (uint64, error) {
	waitCtx, cancel := context.WithTimeout(ctx, resetWaitTimeout)
	defer cancel()
	gen, err := device.WaitReset(waitCtx, since)
	if err == nil {
		return gen, nil
	}
	if ctx.Err() != nil {
		return gen, ctx.Err()
	}
	if cause := device.Err(); cause != nil {
		return gen, cause
	}
	return gen, nil
}

func (c *Client) ecid(ctx context.Context) (uint64, error) {
	if ecid := c.device.Info().ECID; ecid != 0 {
		return ecid, nil
	}
	if !c.device.HasService(cryptexService) {
		return 0, E.New("imagemounter: the device's ECID is unknown")
	}
	chip, err := c.invokeCryptexd(ctx, "read-personalization-id", map[string]any{}, nil)
	if err != nil {
		return 0, E.Cause(err, "imagemounter: read the ECID")
	}
	ecid, ok := numberValue(chip["img4_chip_ecid"])
	if !ok {
		return 0, E.New("imagemounter: cryptexd's chip instance has no ECID")
	}
	return ecid, nil
}

type DeviceError struct {
	Command string
	Message string
	Detail  string
}

func (e *DeviceError) Error() string {
	if e.Detail != "" {
		return fmt.Sprintf("imagemounter: %s: %s: %s", e.Command, e.Message, e.Detail)
	}
	return fmt.Sprintf("imagemounter: %s: %s", e.Command, e.Message)
}

func (e *DeviceError) Unwrap() error {
	switch {
	case strings.Contains(e.Detail, "Developer mode is not enabled"):
		return ErrDeveloperModeOff
	case strings.Contains(e.Detail, "is already mounted"):
		return ErrAlreadyMounted
	}
	return nil
}

func numberValue(value any) (uint64, bool) {
	switch value := value.(type) {
	case uint64:
		return value, true
	case int64:
		return uint64(value), value >= 0
	case string:
		return parseNumber(value)
	}
	return 0, false
}

func boolValue(value any) (bool, bool) {
	switch value := value.(type) {
	case bool:
		return value, true
	case uint64:
		return value != 0, true
	case int64:
		return value != 0, true
	}
	return false, false
}
