package usbmuxd

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"

	E "github.com/sagernet/sing/common/exceptions"

	"howett.net/plist"
)

const (
	protocolVersion = 1
	messagePlist    = 8
)

// usbmuxd answers ReadPairRecord with this number when it keeps no record for
// the device (macOS 27.3.1 26C91).
const resultNoPairRecord resultError = 2

var (
	ErrUnavailable  = E.New("usbmuxd: connect")
	ErrNoPairRecord = E.New("usbmuxd: no pair record")
)

type resultError uint64

func (e resultError) Error() string {
	return fmt.Sprint("failed with ", uint64(e))
}

type Device struct {
	ID         uint64
	UDID       string
	Connection string
	ProductID  uint16
	LocationID uint32
}

type EventType int

const (
	EventAttached EventType = iota + 1
	EventDetached
	EventPaired
)

type Event struct {
	Type   EventType
	Device Device
}

type Options struct {
	Dial       func(ctx context.Context) (net.Conn, error)
	Address    string
	ClientName string
}

type Client struct {
	options Options
}

func NewClient(options Options) *Client {
	return &Client{options: options}
}

type header struct {
	Length  uint32
	Version uint32
	Type    uint32
	Tag     uint32
}

func (c *Client) dial(ctx context.Context) (net.Conn, error) {
	if c.options.Dial != nil {
		conn, err := c.options.Dial(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, E.Cause1(ErrUnavailable, err)
		}
		return conn, nil
	}
	// Where libusbmuxd connects (libusbmuxd 93eb168, src/libusbmuxd.c:167-224).
	network, address := defaultNetwork, defaultAddress
	value := cmp.Or(c.options.Address, os.Getenv("USBMUXD_SOCKET_ADDRESS"))
	if value != "" {
		if path, found := strings.CutPrefix(value, "UNIX:"); found {
			network, address = "unix", path
		} else if strings.HasPrefix(value, "/") {
			network, address = "unix", value
		} else {
			network, address = "tcp", value
		}
	}
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, network, address)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, E.Cause1(ErrUnavailable, err)
	}
	return conn, nil
}

func (c *Client) open(ctx context.Context, message map[string]any) (net.Conn, map[string]any, error) {
	conn, err := c.dial(ctx)
	if err != nil {
		return nil, nil, err
	}
	reply, err := c.request(ctx, conn, message)
	if err != nil {
		_ = conn.Close()
		return nil, nil, err
	}
	return conn, reply, nil
}

func (c *Client) request(ctx context.Context, conn net.Conn, message map[string]any) (result map[string]any, err error) {
	name := cmp.Or(c.options.ClientName, "libcoredevice")
	message["ProgName"] = name
	message["ClientVersionString"] = name
	body, err := plist.Marshal(message, plist.XMLFormat)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer func() {
		if !stop() {
			result, err = nil, ctx.Err()
		}
	}()
	var frame bytes.Buffer
	_ = binary.Write(&frame, binary.LittleEndian, header{Length: uint32(16 + len(body)), Version: protocolVersion, Type: messagePlist, Tag: 1})
	frame.Write(body)
	if _, err = conn.Write(frame.Bytes()); err != nil {
		return nil, E.Cause(err, "usbmuxd: send ", message["MessageType"])
	}
	var reply header
	if err = binary.Read(conn, binary.LittleEndian, &reply); err != nil {
		return nil, E.Cause(err, "usbmuxd: read ", message["MessageType"])
	}
	if reply.Length < 16 {
		return nil, E.New("usbmuxd: bad reply length ", reply.Length)
	}
	payload := make([]byte, reply.Length-16)
	if _, err = io.ReadFull(conn, payload); err != nil {
		return nil, E.Cause(err, "usbmuxd: read ", message["MessageType"])
	}
	if _, err = plist.Unmarshal(payload, &result); err != nil {
		return nil, E.Cause(err, "usbmuxd: decode ", message["MessageType"])
	}
	if number, failed := result["Number"].(uint64); failed && number != 0 {
		return nil, E.Cause(resultError(number), "usbmuxd: ", message["MessageType"])
	}
	return result, nil
}

func parseDevice(entry map[string]any) (Device, bool) {
	id, _ := entry["DeviceID"].(uint64)
	properties, _ := entry["Properties"].(map[string]any)
	udid, _ := properties["SerialNumber"].(string)
	if id == 0 || udid == "" {
		return Device{}, false
	}
	connection, _ := properties["ConnectionType"].(string)
	productID, _ := properties["ProductID"].(uint64)
	locationID, _ := properties["LocationID"].(uint64)
	return Device{
		ID:         id,
		UDID:       udid,
		Connection: connection,
		ProductID:  uint16(productID),
		LocationID: uint32(locationID),
	}, true
}

func (c *Client) ListDevices(ctx context.Context) ([]Device, error) {
	conn, reply, err := c.open(ctx, map[string]any{"MessageType": "ListDevices"})
	if err != nil {
		return nil, err
	}
	_ = conn.Close()
	entries, _ := reply["DeviceList"].([]any)
	var devices []Device
	for _, entry := range entries {
		attached, _ := entry.(map[string]any)
		if device, ok := parseDevice(attached); ok {
			devices = append(devices, device)
		}
	}
	return devices, nil
}

func (c *Client) ReadPairRecord(ctx context.Context, udid string) ([]byte, error) {
	conn, reply, err := c.open(ctx, map[string]any{"MessageType": "ReadPairRecord", "PairRecordID": udid})
	if err != nil {
		if errors.Is(err, resultNoPairRecord) {
			return nil, E.Cause1(ErrNoPairRecord, err)
		}
		return nil, err
	}
	_ = conn.Close()
	data, _ := reply["PairRecordData"].([]byte)
	if len(data) == 0 {
		return nil, E.Cause(ErrNoPairRecord, udid)
	}
	return data, nil
}

func (c *Client) ReadBUID(ctx context.Context) (string, error) {
	conn, reply, err := c.open(ctx, map[string]any{"MessageType": "ReadBUID"})
	if err != nil {
		return "", err
	}
	_ = conn.Close()
	buid, _ := reply["BUID"].(string)
	if buid == "" {
		return "", E.New("usbmuxd: no BUID")
	}
	return buid, nil
}

func (c *Client) SavePairRecord(ctx context.Context, device uint64, udid string, record []byte) error {
	conn, _, err := c.open(ctx, map[string]any{
		"MessageType":    "SavePairRecord",
		"PairRecordID":   udid,
		"DeviceID":       device,
		"PairRecordData": record,
	})
	if err != nil {
		return err
	}
	return conn.Close()
}

func (c *Client) DeletePairRecord(ctx context.Context, udid string) error {
	conn, _, err := c.open(ctx, map[string]any{
		"MessageType":  "DeletePairRecord",
		"PairRecordID": udid,
	})
	if err != nil {
		return err
	}
	return conn.Close()
}

func (c *Client) Dial(ctx context.Context, device uint64, port uint16) (net.Conn, error) {
	conn, _, err := c.open(ctx, map[string]any{
		"MessageType": "Connect",
		"DeviceID":    device,
		"PortNumber":  port<<8 | port>>8,
	})
	return conn, err
}

func (c *Client) Listen(ctx context.Context, onEvent func(Event) bool) (err error) {
	conn, _, err := c.open(ctx, map[string]any{"MessageType": "Listen"})
	if err != nil {
		return err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	defer func() {
		if !stop() {
			err = ctx.Err()
		}
	}()
	attached := make(map[uint64]Device)
	for {
		var reply header
		if err = binary.Read(conn, binary.LittleEndian, &reply); err != nil {
			return E.Cause(err, "usbmuxd: read Listen")
		}
		if reply.Length < 16 {
			return E.New("usbmuxd: bad reply length ", reply.Length)
		}
		payload := make([]byte, reply.Length-16)
		if _, err = io.ReadFull(conn, payload); err != nil {
			return E.Cause(err, "usbmuxd: read Listen")
		}
		var message map[string]any
		if _, err = plist.Unmarshal(payload, &message); err != nil {
			return E.Cause(err, "usbmuxd: decode Listen")
		}
		id, _ := message["DeviceID"].(uint64)
		switch message["MessageType"] {
		case "Attached":
			device, ok := parseDevice(message)
			if !ok {
				continue
			}
			attached[id] = device
			if onEvent(Event{Type: EventAttached, Device: device}) {
				return nil
			}
		case "Paired":
			if device, known := attached[id]; known {
				if onEvent(Event{Type: EventPaired, Device: device}) {
					return nil
				}
			}
		case "Detached":
			if device, known := attached[id]; known {
				delete(attached, id)
				if onEvent(Event{Type: EventDetached, Device: device}) {
					return nil
				}
			}
		}
	}
}
