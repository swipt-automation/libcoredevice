package debugserver

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	E "github.com/sagernet/sing/common/exceptions"
)

// pymobiledevice3 reaches debugserver through this service without RSDCheckin
// (pymobiledevice3 11.50.3, pymobiledevice3/cli/developer/debugserver.py:31;
// pymobiledevice3/remote/remote_service_discovery.py:370-381).
const Service = "com.apple.internal.dt.remote.debugproxy"

const (
	pageSize       = 16 << 10
	sendBufferSize = 128 << 10
	replyTimeout   = 10 * time.Second
)

type MemoryRange struct {
	Start uint64
	End   uint64
}

func EnableJIT(ctx context.Context, conn net.Conn, process int, memory []MemoryRange) error {
	attach := "vAttach;" + strconv.FormatInt(int64(process), 16)
	commands := []string{"QStartNoAckMode", "QEnableErrorStrings", "QSetDetachOnError:1", attach}
	for _, memoryRange := range memory {
		for page := memoryRange.Start; page < memoryRange.End; page += pageSize {
			commands = append(commands, "M"+strconv.FormatUint(page, 16)+",1:69")
		}
	}
	commands = append(commands, "D")
	var request bytes.Buffer
	for index, command := range commands {
		if index == 1 {
			request.WriteByte('+')
		}
		var checksum byte
		for _, character := range []byte(command) {
			checksum += character
		}
		fmt.Fprintf(&request, "$%s#%02x", command, checksum)
	}
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	err := exchange(conn, request.Bytes(), commands, attach)
	if !stop() {
		return ctx.Err()
	}
	return err
}

func exchange(conn net.Conn, request []byte, commands []string, attach string) error {
	// debugserver keeps the process, which may be this one, stopped from the
	// attach to the detach, so the socket has to take the whole request at once.
	if socket, isSocket := conn.(interface{ SetWriteBuffer(size int) error }); isSocket {
		err := socket.SetWriteBuffer(sendBufferSize + len(request))
		if err != nil {
			return E.Cause(err, "debugserver: set the send buffer size")
		}
	}
	_, err := conn.Write(request)
	if err != nil {
		return E.Cause(err, "debugserver: send the requests")
	}
	reader := bufio.NewReader(conn)
	for _, command := range commands {
		err = conn.SetReadDeadline(time.Now().Add(replyTimeout))
		if err != nil {
			return E.Cause(err, "debugserver: ", command)
		}
		reply, err := readReply(reader)
		if err != nil {
			return E.Cause(err, "debugserver: ", command)
		}
		if reply != "OK" && (command != attach || !strings.HasPrefix(reply, "T")) {
			return E.New("debugserver: ", command, ": ", errorText(reply))
		}
	}
	return nil
}

func readReply(reader *bufio.Reader) (string, error) {
	packet, err := reader.ReadString('#')
	if err != nil {
		return "", err
	}
	_, err = reader.Discard(2)
	if err != nil {
		return "", err
	}
	_, payload, _ := strings.Cut(packet, "$")
	return strings.TrimSuffix(payload, "#"), nil
}

func errorText(reply string) string {
	_, encoded, _ := strings.Cut(reply, ";")
	text, err := hex.DecodeString(encoded)
	if err != nil || len(text) == 0 {
		return reply
	}
	return string(text)
}
