package debugserver

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/sagernet/sing/common"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice"
	"github.com/swipt-automation/libcoredevice/apps"
	"github.com/swipt-automation/libcoredevice/proxy"
)

// JITRequest is what X16 holds when a process that AttachJIT attached to runs BRK to have the memory from X0 to X1 and
// from X2 to X3 prepared, or to be detached from when both ranges are empty. X0 is zero when the process continues with
// that done.
const JITRequest = 0x54494a7470697753

const (
	registerX0  = 0x00
	registerX1  = 0x01
	registerX2  = 0x02
	registerX3  = 0x03
	registerX16 = 0x10
	registerPC  = 0x20

	exceptionSoftware   = "5"
	exceptionBreakpoint = "6"
	softwareSignal      = 0x10003
	darwinSIGSTOP       = 17
	darwinSIGCONT       = 19
)

var errDetachRequested = E.New("debugserver: the process asked for a detach")

// AttachJIT attaches to the process and serves its requests until the channel receives. An error means that debugserver
// may still be attached, in which case it stops the process at its next request or signal and lets go of it only once it
// notices that the connection is gone (up to 94 seconds on iOS 27.2.1 24B156). To attach again continues the process.
func AttachJIT(ctx context.Context, device *coredevice.Device, pid uint64) (<-chan error, error) {
	done := make(chan error, 1)
	if client := device.Proxy(); client != nil {
		conn, err := client.Open(ctx, attachJIT, pid, nil)
		if err != nil {
			return nil, err
		}
		go func() {
			defer conn.Close()
			done <- proxy.ReadError(conn)
		}()
		return done, nil
	}
	release, err := debuggers.For(device).beginAttach(pid)
	if err != nil {
		return nil, err
	}
	c, err := startJIT(ctx, device, pid)
	if err != nil {
		release()
		return nil, err
	}
	go func() {
		err := c.runJIT(context.Background(), device, pid)
		release()
		done <- err
	}()
	return done, nil
}

func startJIT(ctx context.Context, device *coredevice.Device, pid uint64) (*client, error) {
	c, err := dial(ctx, device)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() { c.conn.Close() })
	// A stop reply only describes the other threads after QListThreadsInStopReply. The process receives its own signals
	// for the ignored exceptions, which debugserver cannot pass on.
	err = c.commands(ctx,
		"QThreadSuffixSupported",
		"QListThreadsInStopReply",
		"QSetIgnoredExceptions:EXC_BAD_ACCESS|EXC_BAD_INSTRUCTION|EXC_ARITHMETIC")
	var stopped string
	if err == nil {
		stopped, err = c.attach(ctx, pid)
	}
	if err == nil {
		err = c.proceed(stopped)
	}
	if !stop() && err == nil {
		err = ctx.Err()
	}
	if err != nil {
		_ = c.detach(device, pid)
		return nil, E.Errors(ctx.Err(), E.Cause(err, "debugserver: attach to process ", pid))
	}
	return c, nil
}

func (c *client) runJIT(owner context.Context, device *coredevice.Device, pid uint64) error {
	interrupted := make(chan struct{})
	stop := context.AfterFunc(owner, func() {
		_ = c.conn.SetReadDeadline(time.Now())
		close(interrupted)
	})
	exited := c.serve(owner)
	if !stop() {
		<-interrupted
	}
	if exited {
		c.conn.Close()
		return nil
	}
	return c.detach(device, pid)
}

func (c *client) detachWithoutSignal() error {
	err := c.commands(context.Background(), "D")
	c.conn.Close()
	return err
}

func (c *client) detach(device *coredevice.Device, pid uint64) error {
	err := c.detachWithoutSignal()
	// To detach, debugserver clears the SIGSTOP of the process with PT_THUPDATE and the signal -1, which XNU refuses, so the
	// process can stop after the detach (LLVM e57516a, lldb/tools/debugserver/source/MacOSX/MachProcess.mm:1955-1987;
	// xnu-12377.1.9, bsd/kern/mach_process.c:481-486).
	ctx, cancel := context.WithTimeout(context.Background(), replyTimeout)
	defer cancel()
	_, signalErr := apps.Signal(ctx, device, pid, darwinSIGCONT)
	return E.Errors(err, signalErr)
}

// Returns once the process exited, or stopped for something that only a detach lets it continue with.
func (c *client) serve(ctx context.Context) (exited bool) {
	for ctx.Err() == nil {
		packet, err := c.receive()
		if err != nil {
			return false
		}
		if strings.HasPrefix(packet, "W") || strings.HasPrefix(packet, "X") {
			return true
		}
		if len(packet) < 3 || packet[0] != 'T' || c.proceed(packet) != nil {
			return false
		}
	}
	return false
}

type threadStop struct {
	Thread    uint64   `json:"tid"`
	Exception string   `json:"metype"`
	Data      []uint64 `json:"medata"`
}

func (s threadStop) isSignal() bool {
	// debugserver stops the process with SIGSTOP to attach.
	return s.Exception == exceptionSoftware && len(s.Data) == 2 && s.Data[0] == softwareSignal && s.Data[1] != darwinSIGSTOP
}

// Continues the process after the stop that packet reports. The reply to that is its next stop.
//
// A stop covers every thread that raised an exception before debugserver suspended the process, and a thread whose
// signal is not passed on loses it (LLVM 559e74e, lldb/tools/debugserver/source/RNBRemote.cpp:2992-3010,
// lldb/tools/debugserver/source/MacOSX/MachProcess.mm:1657-1690).
func (c *client) proceed(packet string) error {
	thread := stopField(packet, "thread")
	current, err := strconv.ParseUint(thread, 16, 64)
	if err != nil {
		return replyError("stop", packet)
	}
	stops := []threadStop{{current, stopField(packet, "metype"), stopData(packet)}}
	others, err := hex.DecodeString(stopField(packet, "jstopinfo"))
	if err != nil {
		return replyError("stop", packet)
	}
	if len(others) > 0 {
		var all []struct {
			Thread    uint64   `json:"tid"`
			Exception uint64   `json:"metype"`
			Data      []uint64 `json:"medata"`
		}
		err = json.Unmarshal(others, &all)
		if err != nil {
			return E.Cause(err, "debugserver: stop")
		}
		for _, it := range all {
			if it.Thread != current {
				stops = append(stops, threadStop{it.Thread, strconv.FormatUint(it.Exception, 10), it.Data})
			}
		}
	}
	var command strings.Builder
	command.WriteString("vCont")
	var detaching bool
	for _, it := range stops {
		switch {
		case it.Exception == "" || it.Exception == "0":
		case it.Exception == exceptionSoftware && len(it.Data) == 2 && it.Data[0] == softwareSignal:
			if it.isSignal() {
				fmt.Fprintf(&command, ";C%02x:%x", it.Data[1], it.Thread)
			}
		case it.Exception != exceptionBreakpoint:
			return replyError("stop", packet)
		case it.Thread != current:
			// It runs the instruction again.
		default:
			request, err := stopRegister(packet, registerX16)
			if err != nil {
				return err
			}
			if request != JITRequest {
				return replyError("stop", packet)
			}
			memory, err := requestedMemory(packet)
			if err != nil {
				return err
			}
			var status uint64
			switch {
			case len(memory) == 0:
				// A detach would lose the signals of the other threads.
				if common.Any(stops, threadStop.isSignal) {
					status = 1
				} else {
					detaching = true
				}
			case c.prepare(context.Background(), memory) != nil:
				status = 1
			}
			err = c.answer(packet, thread, status)
			if err != nil {
				return err
			}
		}
	}
	if detaching {
		return errDetachRequested
	}
	command.WriteString(";c")
	return c.resume(command.String())
}

func (c *client) answer(packet, thread string, status uint64) error {
	pc, err := stopRegister(packet, registerPC)
	if err != nil {
		return err
	}
	return c.commands(context.Background(),
		registerWrite(registerX0, status, thread),
		registerWrite(registerPC, pc+4, thread))
}

func stopData(packet string) []uint64 {
	var data []uint64
	for field := range strings.SplitSeq(packet[3:], ";") {
		value, found := strings.CutPrefix(field, "medata:")
		if found {
			number, _ := strconv.ParseUint(value, 16, 64)
			data = append(data, number)
		}
	}
	return data
}

func stopField(packet, key string) string {
	for field := range strings.SplitSeq(packet[3:], ";") {
		value, found := strings.CutPrefix(field, key+":")
		if found {
			return value
		}
	}
	return ""
}

func stopRegister(packet string, number int) (uint64, error) {
	text := stopField(packet, fmt.Sprintf("%02x", number))
	content, err := hex.DecodeString(text)
	if err != nil || len(content) != 8 {
		return 0, E.New("debugserver: register ", number, " is ", strconv.Quote(text), " in the stop reply")
	}
	return binary.LittleEndian.Uint64(content), nil
}

func requestedMemory(packet string) ([]MemoryRange, error) {
	var memory []MemoryRange
	first, end, err := requestArguments(packet)
	if err != nil {
		return nil, err
	}
	if first != end {
		memory = append(memory, MemoryRange{first, end})
	}
	first, err = stopRegister(packet, registerX2)
	if err != nil {
		return nil, err
	}
	end, err = stopRegister(packet, registerX3)
	if err != nil {
		return nil, err
	}
	if first != end {
		memory = append(memory, MemoryRange{first, end})
	}
	return memory, nil
}

func requestArguments(packet string) (uint64, uint64, error) {
	first, err := stopRegister(packet, registerX0)
	if err != nil {
		return 0, 0, err
	}
	second, err := stopRegister(packet, registerX1)
	return first, second, err
}

func registerWrite(number int, value uint64, thread string) string {
	return fmt.Sprintf("P%02x=%x;thread:%s;", number, binary.LittleEndian.AppendUint64(nil, value), thread)
}
