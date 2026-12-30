package rsd

import (
	"context"
	"fmt"
	"maps"
	"math"
	"net"
	"slices"
	"strconv"

	"github.com/sagernet/sing/common"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice/internal/plistconn"
	"github.com/swipt-automation/libcoredevice/internal/xpc"

	"github.com/google/uuid"
)

// pymobiledevice3 and go-ios use 58783 as the default RSD port
// (pymobiledevice3 9c33842, pymobiledevice3/remote/remote_service_discovery.py:38;
// go-ios ca2c56d, ios/rsd.go:119).
const Port = 58783

var (
	ErrServiceLimit = E.New("service limit reached")
	ErrLocked       = E.New("the device is locked")
)

// idevice sends these MessagingProtocolVersion and RemoteXPCVersionFlags
// values in its RSD handshake (idevice 3854a5d, idevice/src/xpc/mod.rs:92-102).
const (
	messagingProtocolVersion = 7
	remoteXPCVersionFlags    = 0x0100000000000006
)

// remoted maps TlsPolicy 1, 2 and 3 to disabled, optional and required, and
// goes on with a peer's handshake once the peer answers its StartTls (remoted,
// iOS 27.3 24C5037i, 0x1000038b0..0x100003b10, 0x100019c58..0x100019cd0).
// macOS answers with YesNo false (remoted, macOS 27.0.1 26A434,
// 0x1000076c4..0x100007728).
const tlsPolicyDisabled = 1

type ServiceDetail struct {
	Port                uint16
	Entitlement         string
	EntitlementOverride any
	Features            []string
	ServiceVersion      int64
	UsesRemoteXPC       *bool
	EncryptSocketData   *bool
	Properties          map[string]any
}

type Peer struct {
	MessagingProtocolVersion uint64
	Properties               map[string]any
	Services                 map[string]uint16
	ServiceDetails           map[string]ServiceDetail
}

func Handshake(ctx context.Context, conn *xpc.Conn, identity uuid.UUID) (*Peer, error) {
	err := conn.SendContext(ctx, map[string]any{
		"MessageType":              "Handshake",
		"MessagingProtocolVersion": uint64(messagingProtocolVersion),
		"UUID":                     identity,
		"Properties": map[string]any{
			"RemoteXPCVersionFlags":      uint64(remoteXPCVersionFlags),
			"SensitivePropertiesVisible": true,
		},
		"Services": map[string]any{},
	}, false)
	if err != nil {
		return nil, E.Cause(err, "RSD handshake")
	}
	for {
		message, err := conn.ReceiveMessage(ctx)
		if err != nil {
			return nil, E.Cause(err, "RSD handshake")
		}
		if message.Body["MessageType"] != "Handshake" {
			continue
		}
		return ParsePeer(message.Body)
	}
}

func DeclineTLS(conn *xpc.Conn) error {
	err := conn.Send(map[string]any{
		"MessageType": "StartTls",
		"YesNo":       false,
		"TlsPolicy":   uint64(tlsPolicyDisabled),
	}, false)
	if err != nil {
		return E.Cause(err, "decline RSD TLS")
	}
	return nil
}

func ParsePeer(body map[string]any) (*Peer, error) {
	peer := &Peer{
		Services:       map[string]uint16{},
		ServiceDetails: map[string]ServiceDetail{},
	}
	peer.MessagingProtocolVersion, _ = unsigned(body["MessagingProtocolVersion"])
	peer.Properties, _ = body["Properties"].(map[string]any)
	services, isDictionary := body["Services"].(map[string]any)
	if !isDictionary {
		return nil, E.New("RSD handshake: no services in ", fmt.Sprint(body))
	}
	for name, value := range services {
		entry, _ := value.(map[string]any)
		port, err := parsePort(entry["Port"])
		if err != nil {
			continue
		}
		peer.Services[name] = port
		peer.ServiceDetails[name] = parseService(entry, port)
	}
	return peer, nil
}

func parseService(entry map[string]any, port uint16) ServiceDetail {
	properties, _ := entry["Properties"].(map[string]any)
	if properties == nil {
		properties = maps.Clone(entry)
		delete(properties, "Port")
		delete(properties, "Entitlement")
		delete(properties, "EntitlementOverride")
		delete(properties, "Properties")
	}
	property := func(key string) any {
		if value, ok := properties[key]; ok {
			return value
		}
		return entry[key]
	}
	detail := ServiceDetail{Port: port, Properties: properties, EntitlementOverride: entry["EntitlementOverride"]}
	detail.Entitlement, _ = entry["Entitlement"].(string)
	switch features := property("Features").(type) {
	case []any:
		detail.Features = common.FilterIsInstance(features, func(value any) (string, bool) {
			feature, ok := value.(string)
			return feature, ok
		})
	case []string:
		detail.Features = slices.Clone(features)
	}
	switch version := property("ServiceVersion").(type) {
	case int64:
		detail.ServiceVersion = version
	case uint64:
		if version <= math.MaxInt64 {
			detail.ServiceVersion = int64(version)
		}
	}
	if value, ok := property("UsesRemoteXPC").(bool); ok {
		detail.UsesRemoteXPC = &value
	}
	if value, ok := property("EncryptSocketData").(bool); ok {
		detail.EncryptSocketData = &value
	}
	return detail
}

func parsePort(value any) (uint16, error) {
	switch value := value.(type) {
	case string:
		port, err := strconv.ParseUint(value, 10, 16)
		if err != nil {
			return 0, E.New("bad port ", strconv.Quote(value))
		}
		return uint16(port), nil
	case int64, uint64:
		port, _ := unsigned(value)
		if port == 0 || port > 65535 {
			return 0, E.New("bad port ", port)
		}
		return uint16(port), nil
	}
	return 0, E.New("bad port ", fmt.Sprint(value))
}

func unsigned(value any) (uint64, bool) {
	switch value := value.(type) {
	case uint64:
		return value, true
	case int64:
		if value >= 0 {
			return uint64(value), true
		}
	}
	return 0, false
}

// pymobiledevice3 reads two replies after RSDCheckin: RSDCheckin first,
// then StartService, whose Error field reports a failure (pymobiledevice3
// 9c33842, pymobiledevice3/remote/remote_service_discovery.py:437-447).
func Checkin(ctx context.Context, conn net.Conn, label string) error {
	service := plistconn.New(conn)
	var reply map[string]any
	err := service.Request(ctx, map[string]any{"Label": label, "ProtocolVersion": "2", "Request": "RSDCheckin"}, &reply)
	if err != nil {
		return E.Cause(err, "RSDCheckin")
	}
	if reply["Request"] != "RSDCheckin" {
		return E.New("RSDCheckin: unexpected reply ", fmt.Sprint(reply))
	}
	reply = nil
	err = service.Receive(ctx, &reply)
	if err != nil {
		return E.Cause(err, "RSDCheckin")
	}
	if reply["Request"] != "StartService" {
		return E.New("RSDCheckin: unexpected reply ", fmt.Sprint(reply))
	}
	switch message := reply["Error"]; message {
	case nil:
		return nil
	// lockdownd refuses to start a service while the device is locked if it has not
	// been unlocked since it started, or not within the last 24 hours of its own
	// clock, for which an unlock later than the current time does not count (iOS
	// 27.3 24C5037i, lockdownd UUID 8A5552D1-A2A4-36C6-805A-E81C3B5B8DD9,
	// 0x10002083c..0x100020998, 0x10000c8f4..0x10000cbfc).
	case "ServiceLimit":
		return E.Cause(ErrServiceLimit, "RSDCheckin")
	case "PasswordProtected":
		return E.Cause(ErrLocked, "RSDCheckin")
	default:
		return E.New("RSDCheckin: service did not start: ", fmt.Sprint(message))
	}
}
