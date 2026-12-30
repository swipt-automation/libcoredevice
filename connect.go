package coredevice

import (
	"context"
	"net"
	"net/netip"
	"strings"
	"time"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	"github.com/swipt-automation/libcoredevice/internal/tunnel"
	"github.com/swipt-automation/libcoredevice/lockdown"
	"github.com/swipt-automation/libcoredevice/pairing"
	"github.com/swipt-automation/libcoredevice/tlspsk"

	"github.com/google/uuid"
)

// go-ios opens CoreDeviceProxy through lockdownd, then exchanges CDTunnel
// parameters over that connection (go-ios ca2c56d,
// ios/tunnel/tunnel_lockdown.go:15-28; ios/tunnel/tunnel.go:266-305).
const coreDeviceProxy = "com.apple.internal.devicecompute.CoreDeviceProxy"

var ErrLoopbackAddress = E.New("remote pairing through a loopback address leaves the device's remotepairingd " +
	"unable to set up tunnels until Developer Mode is turned off and on again")

type RemotedOptions struct {
	ClientName string
	Logger     logger.ContextLogger
}

type RemotePairingOptions struct {
	ClientName string
	Address    netip.AddrPort
	Record     *pairing.Record
	Logger     logger.ContextLogger
}

func DialRemotePairing(ctx context.Context, options RemotePairingOptions) (*Transport, error) {
	if address := options.Address.Addr().Unmap(); address.IsLoopback() || address.IsUnspecified() {
		return nil, ErrLoopbackAddress
	}
	dialer := net.Dialer{
		KeepAliveConfig: net.KeepAliveConfig{
			Enable:   true,
			Idle:     15 * time.Second,
			Interval: 5 * time.Second,
			Count:    3,
		},
	}
	conn, err := dialer.DialContext(ctx, "tcp", options.Address.String())
	if err != nil {
		return nil, E.Cause(err, "connect to remote pairing")
	}
	session, err := pairing.Verify(ctx, conn, options.Record, options.Logger)
	if err != nil {
		return nil, err
	}
	port, err := session.CreateListener(ctx)
	if err != nil {
		session.Close()
		return nil, err
	}
	options.Logger.Debug("remote pairing listener: ", port)
	tunnelConn, err := dialer.DialContext(ctx, "tcp", netip.AddrPortFrom(options.Address.Addr(), port).String())
	if err != nil {
		session.Close()
		return nil, E.Cause(err, "connect to tunnel port")
	}
	secureConn, err := tlspsk.Client(ctx, tunnelConn, session.Key())
	if err != nil {
		session.Close()
		return nil, E.Cause(err, "tunnel TLS")
	}
	return &Transport{
		Conn:       secureConn,
		session:    session,
		mtu:        tunnelMTU(options.Record.DeviceUDID),
		clientName: options.ClientName,
		identity:   handshakeIdentity(options.ClientName, options.Record.Identifier),
		logger:     options.Logger,
	}, nil
}

func DialLockdown(ctx context.Context, options lockdown.Options) (*Transport, error) {
	client := lockdown.NewClient(options)
	var session controlSession
	// macOS usbmuxd answers the heartbeat of devices it reaches over the
	// network, keeping their services open (iOS 18.6.2 22G100).
	if !options.USBMux {
		heartbeat, err := client.StartHeartbeat(ctx)
		if err != nil {
			return nil, E.Cause(err, "start lockdown heartbeat")
		}
		session = heartbeat
	}
	conn, err := client.DialService(ctx, coreDeviceProxy)
	if err != nil {
		if session != nil {
			session.Close()
		}
		return nil, err
	}
	return &Transport{
		Conn:       conn,
		session:    session,
		mtu:        tunnelMTU(options.Record.UDID),
		clientName: options.ClientName,
		identity:   handshakeIdentity(options.ClientName, options.Record.HostID),
		logger:     options.Logger,
	}, nil
}

// vphone guests are built with chip ID 0xFE01, which their UDID starts with
// (vphone-cli 8c3630c7, Research/Guest/xcode_install_signature_gate.md).
func IsGuest(udid string) bool {
	return strings.HasPrefix(udid, "0000FE01-")
}

func tunnelMTU(udid string) int {
	if IsGuest(udid) {
		return tunnel.GuestMTU
	}
	return tunnel.DefaultMTU
}

// pymobiledevice3 sends a stable host UUID in RSD handshakes
// (pymobiledevice3 9c33842, pymobiledevice3/remote/remotexpc.py:82-110).
func handshakeIdentity(clientName, hostIdentifier string) uuid.UUID {
	identity, err := uuid.Parse(hostIdentifier)
	if err != nil {
		identity = uuid.NewSHA1(uuid.NameSpaceOID, []byte(clientName+":"+hostIdentifier))
	}
	return identity
}
