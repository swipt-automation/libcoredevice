package imagemounter

import (
	"context"
	"errors"
	"io/fs"
	"path/filepath"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	"github.com/swipt-automation/libcoredevice"
	"github.com/swipt-automation/libcoredevice/internal/version"
)

var (
	ErrNoImage     = E.New("the Developer Disk Image is not mounted")
	ErrMountFailed = E.New("could not mount the Developer Disk Image")
)

type ManagerOptions struct {
	Directory       string
	RequiredService string
	Immutable       bool
	Logger          logger.ContextLogger
}

type Manager struct {
	options       ManagerOptions
	replacedBuild string
	currentBuild  string
}

func NewManager(options ManagerOptions) *Manager {
	return &Manager{options: options}
}

func (m *Manager) Prepare(ctx context.Context, device *coredevice.Device) error {
	images := New(device, m.options.Logger)
	current, knownVersion := version.Parse(device.Info().OSVersion)
	// iOS installs the Developer Disk Image as a cryptex from 26.4 (pymobiledevice3
	// eed1fde, pymobiledevice3/services/cryptexd.py, DDI_CRYPTEX_MIN_VERSION).
	cryptexSupported := !knownVersion || current.AtLeast(version.Version{26, 4})
	variants := []Variant{Personalized}
	if cryptexSupported {
		variants = []Variant{Cryptex, Personalized}
	}
	statusGen := device.ResetGen()
	status, err := images.Status(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if cause := device.Err(); cause != nil {
			return cause
		}
		return E.Cause(err, "read the Developer Disk Image's state")
	}
	if status.Mounted != None {
		var waited bool
		if status.CryptexError == nil {
			waited, err = m.update(ctx, images, status, variants[0])
			if err != nil {
				return err
			}
		}
		if !waited && m.options.RequiredService != "" && !device.HasService(m.options.RequiredService) {
			if err = waitForService(ctx, device, m.options.RequiredService, statusGen); err != nil {
				return err
			}
		}
		if m.options.RequiredService == "" || device.HasService(m.options.RequiredService) || device.ResetGen() == statusGen {
			return nil
		}
		statusGen = device.ResetGen()
		status, err = images.Status(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if cause := device.Err(); cause != nil {
				return cause
			}
			return E.Cause(err, "read the Developer Disk Image's state")
		}
		if status.Mounted != None {
			return nil
		}
	}
	m.replacedBuild = ""
	if !status.DeveloperMode {
		return E.Extend(ErrDeveloperModeOff, "turn it on in Settings › Privacy & Security › Developer Mode")
	}
	directory := m.options.Directory
	if directory == "" {
		return E.Extend(ErrNoImage, "there is no directory for its files")
	}
	if err = checkUnlocked(ctx, device); err != nil {
		return err
	}
	var failure error
	if cryptexSupported && status.CryptexError != nil {
		m.options.Logger.Warn("cryptexd failed, trying the personalized disk image first: ", status.CryptexError)
		failure = E.Cause(status.CryptexError, "list installed cryptexes")
		variants = []Variant{Personalized, Cryptex}
	}
	found, hasCopy := false, false
	for _, variant := range variants {
		image, err := loadDiskImage(ctx, directory, variant)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			m.options.Logger.Info(E.Cause(err, "load the ", variant, " Developer Disk Image"))
			failure = E.Errors(failure, err)
			hasCopy = hasCopy || !errors.Is(err, fs.ErrNotExist)
			continue
		}
		found = true
		m.options.Logger.Info("mounting the ", variant, " Developer Disk Image ", image.Build())
		install, err := images.prepare(ctx, image, variant)
		if err == nil {
			gen := device.ResetGen()
			err = install(ctx)
			switch {
			case err == nil:
				m.options.Logger.Info("mounted the ", variant, " Developer Disk Image")
				return waitForService(ctx, device, m.options.RequiredService, gen)
			case errors.Is(err, ErrAlreadyMounted):
				m.options.Logger.Info("mounted the ", variant, " Developer Disk Image")
				if m.options.RequiredService != "" && !device.HasService(m.options.RequiredService) {
					return waitForService(ctx, device, m.options.RequiredService, statusGen)
				}
				return nil
			}
		}
		switch {
		case errors.Is(err, coredevice.ErrLocked):
			return coredevice.ErrLocked
		case errors.Is(err, ErrDeveloperModeOff):
			return err
		case ctx.Err() != nil:
			return ctx.Err()
		case device.Err() != nil:
			return device.Err()
		}
		m.options.Logger.Warn(E.Cause(err, "mount the ", variant, " Developer Disk Image"))
		failure = E.Errors(failure, E.Cause(err, "mount ", variant))
	}
	if !found {
		if !hasCopy {
			return E.Extend(ErrNoImage, "there is no copy of it to mount")
		}
		return E.Cause1(ErrNoImage, E.Cause(failure, directory, " has no usable copy"))
	}
	return E.Cause1(ErrMountFailed, failure)
}

func (m *Manager) update(ctx context.Context, images *Client, status Status, preferred Variant) (bool, error) {
	if m.options.Directory == "" || status.Build == "" {
		return false, nil
	}
	if status.Build == m.currentBuild {
		m.replacedBuild = ""
		return false, nil
	}
	if m.replacedBuild != "" && status.Build != m.replacedBuild {
		m.replacedBuild = ""
	}
	variant := preferred
	if status.Mounted == Cryptex {
		variant = Cryptex
	}
	image, err := loadDiskImage(ctx, m.options.Directory, variant)
	if err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		m.options.Logger.Info(E.Cause(err, "load the ", variant, " disk image to replace the Developer Disk Image ", status.Build))
		return false, nil
	}
	outdated, err := image.NewerThan(status.Build)
	if err != nil {
		return false, E.Cause1(ErrMountFailed, E.Cause(err, "compare the Developer Disk Image's version"))
	}
	if !outdated {
		m.replacedBuild = ""
		if m.options.Immutable {
			m.currentBuild = status.Build
		}
		return false, nil
	}
	if m.replacedBuild == status.Build {
		m.options.Logger.Warn("the Developer Disk Image ", status.Build, " is still older than ", image.Build(), " after replacing it")
		return false, nil
	}
	if err = checkUnlocked(ctx, images.device); err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if cause := images.device.Err(); cause != nil {
			return false, cause
		}
		m.options.Logger.Warn("skipping Developer Disk Image replacement: ", err)
		return false, nil
	}
	m.options.Logger.Info("replacing the Developer Disk Image ", status.Build, " with ", image.Build())
	install, err := images.prepare(ctx, image, variant)
	if err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if cause := images.device.Err(); cause != nil {
			return false, cause
		}
		if errors.Is(err, coredevice.ErrLocked) {
			m.options.Logger.Warn("skipping Developer Disk Image replacement: ", err)
			return false, nil
		}
		m.options.Logger.Warn(E.Cause(err, "prepare the Developer Disk Image ", image.Build(), " to replace ", status.Build))
		m.replacedBuild = status.Build
		return false, nil
	}
	gen := images.device.ResetGen()
	unmounted := true
	if unmountErr := images.Unmount(ctx, status.Mounted); unmountErr != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if cause := images.device.Err(); cause != nil {
			return false, cause
		}
		if errors.Is(unmountErr, coredevice.ErrLocked) {
			m.options.Logger.Warn("skipping Developer Disk Image replacement: ", unmountErr)
			return false, nil
		}
		currentStatus, statusErr := images.Status(ctx)
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if cause := images.device.Err(); cause != nil {
			return false, cause
		}
		if statusErr == nil && currentStatus.Mounted == None {
			unmounted = false
		} else {
			m.options.Logger.Warn(E.Cause(E.Errors(unmountErr, statusErr), "unmount the Developer Disk Image ", status.Build))
			m.replacedBuild = status.Build
			return false, nil
		}
	}
	if unmounted {
		if gen, err = waitReset(ctx, images.device, gen); err != nil {
			return false, err
		}
	} else {
		gen = images.device.ResetGen()
	}
	err = install(ctx)
	if errors.Is(err, ErrAlreadyMounted) {
		currentStatus, statusErr := images.Status(ctx)
		switch {
		case statusErr != nil:
			err = E.Errors(err, statusErr)
		case currentStatus.Mounted != None:
			stillOutdated, cmpErr := image.NewerThan(currentStatus.Build)
			if cmpErr == nil && !stillOutdated {
				m.replacedBuild = ""
				if m.options.RequiredService != "" && !images.device.HasService(m.options.RequiredService) {
					return true, waitForService(ctx, images.device, m.options.RequiredService, gen)
				}
				return false, nil
			}
			gen = images.device.ResetGen()
			if err = images.Unmount(ctx, currentStatus.Mounted); err == nil {
				if gen, err = waitReset(ctx, images.device, gen); err == nil {
					err = install(ctx)
				}
			}
		default:
			gen = images.device.ResetGen()
			err = install(ctx)
		}
	}
	if err != nil {
		switch {
		case errors.Is(err, coredevice.ErrLocked):
			return false, coredevice.ErrLocked
		case errors.Is(err, ErrDeveloperModeOff):
			return false, err
		case ctx.Err() != nil:
			return false, ctx.Err()
		case images.device.Err() != nil:
			return false, images.device.Err()
		}
		return false, E.Cause1(ErrMountFailed, E.Cause(err, "replace the Developer Disk Image ", status.Build, " with ", image.Build()))
	}
	m.replacedBuild = ""
	return true, waitForService(ctx, images.device, m.options.RequiredService, gen)
}

func waitForService(ctx context.Context, device *coredevice.Device, service string, since uint64) error {
	waitCtx, cancel := context.WithTimeout(ctx, resetWaitTimeout)
	defer cancel()
	gen := since
	for {
		next, err := device.WaitReset(waitCtx, gen)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if cause := device.Err(); cause != nil {
				return cause
			}
			return nil
		}
		if service == "" || device.HasService(service) {
			return nil
		}
		gen = next
	}
}

func loadDiskImage(ctx context.Context, directory string, variant Variant) (image *Image, err error) {
	for _, location := range []string{directory, filepath.Join(directory, variant.String())} {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		image, err = LoadImage(location)
		if err == nil {
			err = image.Verify(variant)
		}
		if err == nil {
			return image, nil
		}
	}
	return nil, E.Cause(err, "verify ", variant)
}
