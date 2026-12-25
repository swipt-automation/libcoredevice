package debugserver

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice"
)

// StikDebug's universal script answers `brk #0xf00d` by the command in x16:
// it steps over the breakpoint, then 0 detaches, and 1 writes 0x69 to every
// 16 KiB page of the x1 bytes from x0, 128 writes at a time, and answers the
// address in x0 (StikDebug 63713ea, StikDebug/Scripts/universal.js:24-31,
// 116-118, 130-134, 178-207; StikDebug/JSSupport/JSDebugSupport.swift:104-165).
// Kernarium asks the same of a debugger and reads x0 0 as a refusal (Kernarium
// 9bda5e8, darwin/cpu/jit_memory/executable_memory.cpp:245-281).
const (
	requestWord    = 0xd43e01a0
	commandDetach  = 0
	commandPrepare = 1
	preparedPage   = 16 << 10
	preparedBatch  = 1024

	registerX0  = 0
	registerX1  = 1
	registerX16 = 16
	registerPC  = 32

	signalTrap       = 5
	darwinNSIG       = 32
	excSoftwareHex   = "5"
	excBreakpointHex = "6"
)

func AttachJIT(ctx context.Context, device *coredevice.Device, pid uint64) (*JIT, error) {
	conn, err := dial(ctx, device)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	_, err = conn.resume("vAttach;" + strconv.FormatUint(pid, 16))
	if !stop() && err == nil {
		err = ctx.Err()
	}
	if err != nil {
		conn.Close()
		return nil, E.Errors(ctx.Err(), E.Cause(err, "debugserver: attach to process ", pid))
	}
	return conn, nil
}

func (j *JIT) Serve(ctx context.Context) error {
	defer j.Close()
	stopClosing := context.AfterFunc(ctx, func() { j.Close() })
	defer stopClosing()
	stop, err := j.continueProcess("c")
	for err == nil {
		if stop.Signal == signalTrap && stop.Values["metype"] != excSoftwareHex {
			var answered, detached bool
			answered, detached, err = j.answer(stop)
			if err != nil || detached {
				break
			}
			if answered {
				stop.Signal = 0
			} else if stop.Values["metype"] == excBreakpointHex || stop.Values["reason"] == "watchpoint" {
				return E.New("debugserver: unhandled breakpoint on thread ", stop.Thread)
			}
		}
		var packet string
		packet, err = j.resumeSignalPacket(stop)
		if err != nil {
			break
		}
		stop, err = j.continueProcess(packet)
	}
	if exited := (*exitedError)(nil); errors.As(err, &exited) {
		return nil
	}
	return E.Errors(ctx.Err(), err)
}

func (j *JIT) resumeSignalPacket(stop stopReply) (string, error) {
	if stop.Signal == 0 {
		return "c", nil
	}
	if stop.Signal >= darwinNSIG {
		return "", E.New("debugserver: cannot deliver Mach exception stop ", fmt.Sprintf("%02x", stop.Signal), " as a signal")
	}
	thread := stop.Thread
	if thread == "" {
		reply, err := j.query("qC")
		if err != nil {
			return "", err
		}
		var ok bool
		thread, ok = strings.CutPrefix(reply, "QC")
		if !ok {
			return "", E.New("debugserver: qC: ", reply)
		}
	}
	tid, err := strconv.ParseUint(thread, 16, 64)
	if err != nil || tid == 0 {
		return "", E.New("debugserver: invalid stopped thread ID ", strconv.Quote(thread))
	}
	// A bare C packet sends a new process-wide signal and can stop the app again.
	return fmt.Sprintf("vCont;C%02x:%x;c", stop.Signal, tid), nil
}

func (j *JIT) answer(stop stopReply) (answered, detached bool, err error) {
	pc, err := stop.register(registerPC)
	if err != nil {
		return false, false, err
	}
	word, err := j.readMemory(pc, 4)
	if err != nil {
		return false, false, err
	}
	if binary.LittleEndian.Uint32(word) != requestWord {
		return false, false, nil
	}
	command, err := stop.register(registerX16)
	if err != nil {
		return false, false, err
	}
	step := writeRegister(stop.Thread, registerPC, pc+4)
	switch command {
	case commandDetach:
		return true, true, j.commands(step, "D")
	case commandPrepare:
		address, err := stop.register(registerX0)
		if err != nil {
			return false, false, err
		}
		length, err := stop.register(registerX1)
		if err != nil {
			return false, false, err
		}
		err = j.prepare(address, length)
		if replyErr := (*replyError)(nil); errors.As(err, &replyErr) {
			address, err = 0, nil
		}
		if err != nil {
			return false, false, err
		}
		return true, false, j.commands(step, writeRegister(stop.Thread, registerX0, address))
	default:
		return true, false, j.commands(step)
	}
}

func (j *JIT) prepare(address, length uint64) error {
	var packets []string
	for offset := uint64(0); offset < length; offset += preparedPage {
		packets = append(packets, fmt.Sprintf("M%x,1:69", address+offset))
	}
	for batch := range slices.Chunk(packets, preparedBatch) {
		if err := j.commands(batch...); err != nil {
			return err
		}
	}
	return nil
}
