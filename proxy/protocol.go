package proxy

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice/internal/nserror"

	"github.com/libp2p/go-yamux/v5"
)

const maxMessage = 64 << 20

func config() *yamux.Config {
	c := yamux.DefaultConfig()
	c.EnableKeepAlive = false
	c.ConnectionWriteTimeout = math.MaxInt64
	c.LogOutput = io.Discard
	c.WriteCoalesceDelay = 0
	return c
}

type request struct {
	Method string
	Body   json.RawMessage
}

type response struct {
	Error  *failure        `json:",omitempty"`
	Result json.RawMessage `json:",omitempty"`
}

var ErrBusy = E.New("the requested resource is in use")

type errorCode struct {
	code  string
	cause error
}

var (
	codes = map[string]error{
		"busy":     ErrBusy,
		"canceled": context.Canceled,
		"timeout":  context.DeadlineExceeded,
	}
	fallbackCodes = []errorCode{
		{"busy", ErrBusy},
		{"canceled", context.Canceled},
		{"timeout", context.DeadlineExceeded},
	}
	registeredCodes []errorCode
)

func RegisterError(code string, err error) {
	codes[code] = err
	registeredCodes = append(registeredCodes, errorCode{code, err})
}

type failure struct {
	Message string
	Code    string                `json:",omitempty"`
	Feature *nserror.FeatureError `json:",omitempty"`
}

func encodeError(err error) *failure {
	if err == nil {
		return nil
	}
	f := &failure{Message: err.Error()}
	if feature, ok := errors.AsType[*nserror.FeatureError](err); ok {
		f.Feature = feature
	}
	for _, list := range [][]errorCode{registeredCodes, fallbackCodes} {
		for _, entry := range list {
			if errors.Is(err, entry.cause) {
				f.Code = entry.code
				return f
			}
		}
	}
	return f
}

func (f *failure) Error() string { return f.Message }

func (f *failure) Is(target error) bool { return f.Code != "" && errors.Is(codes[f.Code], target) }

func (f *failure) Unwrap() error {
	if f.Feature != nil {
		return f.Feature
	}
	return codes[f.Code]
}

func WriteError(w io.Writer, err error) error {
	return Write(w, encodeError(err))
}

func ReadError(r io.Reader) error {
	var f *failure
	if err := Read(r, &f); err != nil {
		return err
	}
	if f != nil {
		return f
	}
	return nil
}

func Write(w io.Writer, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if len(data) > maxMessage {
		return E.New("proxy message too large: ", len(data))
	}
	frame := make([]byte, 4+len(data))
	binary.BigEndian.PutUint32(frame, uint32(len(data)))
	copy(frame[4:], data)
	_, err = w.Write(frame)
	return err
}

func Read(r io.Reader, value any) error {
	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return err
	}
	length := binary.BigEndian.Uint32(header[:])
	if length > maxMessage {
		return E.New("proxy message too large: ", length)
	}
	data := make([]byte, length)
	if _, err := io.ReadFull(r, data); err != nil {
		return err
	}
	return json.Unmarshal(data, value)
}
