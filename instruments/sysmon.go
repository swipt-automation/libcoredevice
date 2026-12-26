package instruments

import (
	"context"
	"slices"
	"time"

	"github.com/sagernet/sing/common"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice"
	"github.com/swipt-automation/libcoredevice/internal/dtx"
)

const (
	sysmonService  = "com.apple.instruments.server.services.sysmontap"
	SysmonPageSize = 16384
	// The tap collects a sample as it starts and then every sampleInterval,
	// and sends what it has collected every ur, first one ur after it starts
	// (iOS 27.3 24C5037i: DVTInstrumentsFoundation 0x26713efcc, 0x26713f158;
	// libsysmon 0x2cef00d98, 0x2cef0123c).
	sysmonDelivery = 100 * time.Millisecond
)

type ProcessUsage struct {
	PID    uint64
	Values []any
}

// The tap samples system and process data with separate requests and can
// deliver them in separate messages, and it drops the process rows that did
// not change since the previous sample (DVTInstrumentsFoundation 24C5037i
// 0x267176fe0, 0x267175560). A process has no cpuUsage or powerScore until it
// has a previous sample (libsysmon 24C5037i 0x2cef018ec, 0x2cef0204c). The
// core loads of the tap's first sample were 0 on every core or 100 on one; a
// core's CPU_UserLoad and CPU_SystemLoad were -1 and its CPU_NiceLoad 0, and
// the CPU_TotalLoad of SystemCPUUsage was the sum of the cores' (iPadOS 27.3
// 24C5037i).
type UsageSample struct {
	Time      time.Time
	CoreLoads []float64
	System    []any
	Processes []ProcessUsage
}

type Sysmon struct {
	eventStream
	samples      chan UsageSample
	process      attributeOrder
	system       attributeOrder
	measured     UsageSample
	ended        uint64
	hasSystem    bool
	hasProcesses bool
	primed       bool
	origin       time.Time
	started      uint64
}

func DialSysmon(
	ctx, owner context.Context, device *coredevice.Device, interval time.Duration, processAttributes, systemAttributes []string,
) (*Sysmon, error) {
	s := &Sysmon{
		samples: make(chan UsageSample, 4),
		process: attributeOrder{asked: processAttributes}, system: attributeOrder{asked: systemAttributes},
	}
	options := streamOptions{Interval: interval, ProcessAttributes: processAttributes, SystemAttributes: systemAttributes}
	if err := s.open(ctx, owner, device, sysmonService, options, s.handle); err != nil {
		return nil, err
	}
	return s, nil
}

func requested(attributes []string, required string) []any {
	names := common.Map(attributes, func(it string) any { return it })
	if !slices.Contains(attributes, required) {
		names = append(names, required)
	}
	return names
}

type attributeOrder struct {
	asked     []string
	positions []int
}

func (o *attributeOrder) report(names []any) {
	reported := make(map[string]int, len(names))
	for position, name := range names {
		if name, isString := name.(string); isString {
			reported[name] = position
		}
	}
	o.positions = make([]int, len(o.asked))
	for index, name := range o.asked {
		position, isReported := reported[name]
		if !isReported {
			position = -1
		}
		o.positions[index] = position
	}
}

func (o *attributeOrder) values(row []any) []any {
	values := make([]any, len(o.asked))
	for index := range values {
		position := index
		if o.positions != nil {
			position = o.positions[index]
		}
		if position >= 0 && position < len(row) {
			values[index] = row[position]
		}
	}
	return values
}

func (s *Sysmon) handle(event dtx.Event) (any, bool) {
	data, isData := event.Payload.([]byte)
	if !isData {
		return nil, true
	}
	decoded, err := dtx.UnmarshalArchive(data)
	if err != nil {
		s.cancel(E.Cause(err, "instruments: decode the system monitor sample"))
		return nil, true
	}
	rows, _ := decoded.([]any)
	for _, value := range rows {
		row, _ := value.(map[string]any)
		if names, named := row["ProcessesAttributes"].([]any); named {
			s.process.report(names)
		}
		if names, named := row["SystemAttributes"].([]any); named {
			s.system.report(names)
		}
		if system, hasSystem := row["System"].([]any); hasSystem {
			s.measured.System, s.measured.CoreLoads, s.hasSystem = s.system.values(system), []float64{}, true
			if cores, _ := row["PerCPUUsage"].([]any); s.primed {
				s.measured.CoreLoads = common.Map(cores, load)
			}
			s.primed = true
		}
		switch reported := row["Processes"].(type) {
		case map[any]any, map[string]any:
			processes, _ := reported.(map[any]any)
			for pid, attributes := range processes {
				pid, isPID := unsigned(pid)
				if values, isList := attributes.([]any); isList && isPID {
					s.measured.Processes = append(s.measured.Processes, ProcessUsage{PID: pid, Values: s.process.values(values)})
				}
			}
			s.ended, _ = unsigned(row["EndMachAbsTime"])
			s.hasProcesses = true
		}
		if !s.hasSystem || !s.hasProcesses {
			continue
		}
		sample := s.measured
		s.measured, s.hasSystem, s.hasProcesses = UsageSample{}, false, false
		if s.origin.IsZero() {
			s.origin, s.started = time.Now(), s.ended
		}
		sample.Time = s.origin.Add(time.Duration(s.ended-s.started) * 125 / 3)
		select {
		case s.samples <- sample:
		case <-s.Done():
		}
	}
	return nil, true
}

func number(value any) float64 {
	switch value := value.(type) {
	case float64:
		return value
	case uint64:
		return float64(value)
	case int64:
		return float64(value)
	}
	return 0
}

func load(value any) float64 {
	loads, _ := value.(map[string]any)
	return number(loads["CPU_TotalLoad"])
}

func (s *Sysmon) Samples() <-chan UsageSample {
	return s.samples
}
