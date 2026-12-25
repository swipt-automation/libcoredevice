package debugserver

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"syscall"

	"github.com/sagernet/sing/common"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice"
	"github.com/swipt-automation/libcoredevice/apps"
)

const pageSize = 16 << 10

type MemoryRange struct {
	Start uint64
	End   uint64
}

func EnableJIT(ctx context.Context, device *coredevice.Device, pid uint64, memory []MemoryRange) error {
	c, err := dial(ctx, device)
	if err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { c.conn.Close() })
	err = c.enableJIT(pid, memory)
	stop()
	c.conn.Close()
	// To detach, debugserver clears the SIGSTOP of the process with PT_THUPDATE and the signal -1, which XNU refuses, so the
	// process can stop after the detach (LLVM e57516a, lldb/tools/debugserver/source/MacOSX/MachProcess.mm:1955-1987;
	// xnu-12377.1.9, bsd/kern/mach_process.c:481-486).
	signalErr := apps.Signal(ctx, device, pid, syscall.SIGCONT)
	if err != nil {
		return E.Errors(ctx.Err(), E.Cause(err, "debugserver: enable JIT for process ", pid))
	}
	return signalErr
}

func (c *client) enableJIT(pid uint64, memory []MemoryRange) error {
	var pages []string
	for _, it := range memory {
		for page := it.Start &^ (pageSize - 1); page < it.End; page += pageSize {
			pages = append(pages, fmt.Sprintf("%x,1", page))
		}
	}
	attach := "vAttach;" + strconv.FormatUint(pid, 16)
	reads := common.Map(pages, func(it string) string { return "m" + it })
	replies, err := c.exchange(append([]string{attach}, reads...)...)
	if err != nil {
		return err
	}
	if !strings.HasPrefix(replies[0], "T") {
		return replyError(attach, replies[0])
	}
	writes := make([]string, len(pages))
	for i, content := range replies[1:] {
		if len(content) != 2 {
			return E.Errors(replyError(reads[i], content), c.commands("D"))
		}
		writes[i] = "M" + pages[i] + ":" + content
	}
	return c.commands(append(writes, "D")...)
}
