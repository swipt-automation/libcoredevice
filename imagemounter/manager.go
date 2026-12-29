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
	ErrRemounted   = E.New("the Developer Disk Image is mounted now; reconnecting to reach its services")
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
	options      ManagerOptions
	relisted     bool
	replaced     bool
	currentBuild string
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
	status, err := images.Status(ctx)
	if err != nil {
		return E.Cause(err, "read the Developer Disk Image's state")
	}
	if status.Mounted != None {
		if !device.HasService(m.options.RequiredService) && !m.relisted {
			m.relisted = true
			return ErrRemounted
		}
		if status.CryptexError == nil {
			if err = m.update(ctx, images, status, variants[0]); err != nil {
				return err
			}
		}
		m.relisted = false
		m.replaced = false
		return nil
	}
	if !status.DeveloperMode {
		return E.Extend(ErrDeveloperModeOff, "turn it on in Settings › Privacy & Security › Developer Mode")
	}
	directory := m.options.Directory
	if directory == "" {
		return E.Extend(ErrNoImage, "there is no directory for its files")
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
		err = images.Mount(ctx, image, variant)
		switch {
		case err == nil, errors.Is(err, ErrAlreadyMounted):
			m.options.Logger.Info("mounted the ", variant, " Developer Disk Image")
			m.relisted = true
			return ErrRemounted
		case errors.Is(err, ErrDeveloperModeOff):
			return err
		case ctx.Err() != nil:
			return ctx.Err()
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

func (m *Manager) update(ctx context.Context, images *Client, status Status, preferred Variant) error {
	if m.options.Directory == "" || status.Build == "" || status.Build == m.currentBuild {
		return nil
	}
	variant := preferred
	if status.Mounted == Cryptex {
		variant = Cryptex
	}
	image, err := loadDiskImage(ctx, m.options.Directory, variant)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		m.options.Logger.Info(E.Cause(err, "load the ", variant, " disk image to replace the Developer Disk Image ", status.Build))
		return nil
	}
	outdated, err := image.NewerThan(status.Build)
	if err != nil {
		return E.Cause1(ErrMountFailed, E.Cause(err, "compare the Developer Disk Image's version"))
	}
	if !outdated {
		if m.options.Immutable {
			m.currentBuild = status.Build
		}
		return nil
	}
	if m.replaced {
		m.options.Logger.Warn("the Developer Disk Image ", status.Build, " is still older than ", image.Build(), " after replacing it")
		return nil
	}
	if err = images.device.Err(); err != nil {
		return err
	}
	m.options.Logger.Info("replacing the Developer Disk Image ", status.Build, " with ", image.Build())
	if variant == Cryptex {
		err = images.ReplaceWithCryptex(ctx, image, status.Mounted)
	} else {
		err = images.Unmount(ctx, status.Mounted)
	}
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if cause := images.device.Err(); cause != nil {
			return cause
		}
		m.options.Logger.Warn(E.Cause(err, "replace the Developer Disk Image ", status.Build, " with ", image.Build()))
	}
	m.replaced = true
	m.relisted = true
	return ErrRemounted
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
