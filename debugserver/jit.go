package debugserver

import (
	"context"
	"fmt"
	"strconv"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice"
)

const (
	pageSize         = 16 << 10
	prepareBatchSize = 512
)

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
	_, err = c.attach(ctx, pid)
	if err == nil {
		err = c.prepare(ctx, memory)
	}
	stop()
	if err != nil {
		_ = c.detachWithoutSignal()
		return E.Errors(ctx.Err(), E.Cause(err, "debugserver: enable JIT for process ", pid))
	}
	return c.detach(device, pid)
}

func (c *client) attach(ctx context.Context, pid uint64) (string, error) {
	packet := "vAttach;" + strconv.FormatUint(pid, 16)
	replies, err := c.exchange(ctx, packet)
	if err != nil {
		return "", err
	}
	if !isStopReply(replies[0]) {
		return "", replyError(packet, replies[0])
	}
	return replies[0], nil
}

func (c *client) prepare(ctx context.Context, memory []MemoryRange) error {
	var reads []string
	for _, it := range memory {
		if it.Start >= it.End {
			continue
		}
		if err := c.prepareRange(ctx, it.Start&^(pageSize-1), (it.End-1)&^(pageSize-1), &reads); err != nil {
			return err
		}
	}
	return c.prepareBatch(ctx, reads)
}

func (c *client) prepareRange(ctx context.Context, firstPage, lastPage uint64, reads *[]string) error {
	for page := firstPage; ; page += pageSize {
		*reads = append(*reads, fmt.Sprintf("m%x,1", page))
		if len(*reads) == prepareBatchSize {
			if err := c.prepareBatch(ctx, *reads); err != nil {
				return err
			}
			*reads = (*reads)[:0]
		}
		if page == lastPage {
			return nil
		}
	}
}

func (c *client) prepareBatch(ctx context.Context, reads []string) error {
	if len(reads) == 0 {
		return nil
	}
	replies, err := c.exchange(ctx, reads...)
	if err != nil {
		return err
	}
	for i, content := range replies {
		if len(content) != 2 {
			return replyError(reads[i], content)
		}
		reads[i] = "M" + reads[i][1:] + ":" + content
	}
	return c.commands(ctx, reads...)
}
