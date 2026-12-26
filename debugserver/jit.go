package debugserver

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice"
)

const pageSize = 16 << 10

type MemoryRange struct {
	Start uint64
	End   uint64
}

func EnableJIT(ctx context.Context, device *coredevice.Device, pid uint64, memory []MemoryRange) error {
	if client := device.Proxy(); client != nil {
		return client.Call(ctx, enableJIT, jitRequest{PID: pid, Memory: memory}, nil)
	}
	release, err := debuggers.For(device).beginEnable(ctx, pid)
	if err != nil {
		return err
	}
	defer release()
	c, err := dial(ctx, device)
	if err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { c.conn.Close() })
	_, err = c.attach(pid)
	if err == nil {
		err = c.prepare(memory)
	}
	stop()
	detachErr := c.detach(device, pid)
	if err != nil {
		return E.Errors(ctx.Err(), E.Cause(err, "debugserver: enable JIT for process ", pid))
	}
	return detachErr
}

func (c *client) attach(pid uint64) (string, error) {
	packet := "vAttach;" + strconv.FormatUint(pid, 16)
	replies, err := c.exchange(packet)
	if err != nil {
		return "", err
	}
	if !strings.HasPrefix(replies[0], "T") && !strings.HasPrefix(replies[0], "S") {
		return "", replyError(packet, replies[0])
	}
	return replies[0], nil
}

func (c *client) prepare(memory []MemoryRange) error {
	var reads []string
	for _, it := range memory {
		for page := it.Start &^ (pageSize - 1); page < it.End; page += pageSize {
			reads = append(reads, fmt.Sprintf("m%x,1", page))
		}
	}
	if len(reads) == 0 {
		return nil
	}
	replies, err := c.exchange(reads...)
	if err != nil {
		return err
	}
	for i, content := range replies {
		if len(content) != 2 {
			return replyError(reads[i], content)
		}
		reads[i] = "M" + reads[i][1:] + ":" + content
	}
	return c.commands(reads...)
}
