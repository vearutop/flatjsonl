package flatjsonl

import (
	"strconv"
	"sync/atomic"
	"unicode/utf8"

	"github.com/puzpuzpuz/xsync/v4"
)

const (
	defaultInspectLines = 1000
	maxExampleLen       = 80
)

// KeyInfo describes a key found by Inspect.
type KeyInfo struct {
	Key     string `json:"key"`     // Flat key, e.g. ".a.b" or ".list.[0]", as used in Config.IncludeKeys.
	Type    string `json:"type"`    // Value type, e.g. "string", "int", "float", "bool", "json" (for high cardinality objects).
	Count   int64  `json:"count"`   // Number of values seen for the key in the scanned lines.
	Example string `json:"example"` // Some non-empty value (lines are read concurrently, so not necessarily the first), truncated.
}

// Inspection is a result of scanning keys.
type Inspection struct {
	Lines int64     `json:"lines"` // Number of lines scanned, limited with Flags.MaxLinesKeys.
	Keys  []KeyInfo `json:"keys"`  // In order of discovery.
}

// Inspect scans keys of the inputs without writing any output, so callers can show what is in the data
// before choosing Config.IncludeKeys.
//
// Only the first Flags.MaxLinesKeys lines (1000 if zero) are scanned, keys that first appear later are not
// reported. Flags.ChildrenLimitObject (100 if zero) folds objects with too many distinct children into
// single "json" keys, the same way an import does. Inclusion/exclusion settings of cfg are ignored
// to see all keys, other settings, such as ReplaceKeys, are not applied: keys are reported as found.
func Inspect(f Flags, cfg Config, inputs ...Input) (Inspection, error) {
	if f.MaxLinesKeys == 0 {
		f.MaxLinesKeys = defaultInspectLines
	}

	if f.ChildrenLimitObject == 0 {
		f.ChildrenLimitObject = 100
	}

	f.MemLimit = 0 // No memory watcher goroutine for a short scan.

	cfg.IncludeKeys, cfg.IncludeKeysRegex = nil, nil
	cfg.ExcludeKeys, cfg.ExcludeKeysRegex = nil, nil

	p, err := NewProcessor(f, cfg, inputs...)
	if err != nil {
		return Inspection{}, err
	}

	defer p.Close() //nolint:errcheck

	p.Log = func(...any) {} // Library use, stay quiet.
	p.inspect = true
	p.examples = xsync.NewMap[uint64, string]()
	p.counts = xsync.NewMap[uint64, *int64]()

	if err := p.scanAvailableKeys(); err != nil {
		return Inspection{}, err
	}

	byKey := map[string]KeyInfo{}

	p.flKeys.Range(func(pk uint64, k flKey) bool {
		ki := KeyInfo{Key: k.original, Type: string(k.t)}

		if n, ok := p.counts.Load(pk); ok {
			ki.Count = atomic.LoadInt64(n)
		}

		ki.Example, _ = p.examples.Load(pk)
		byKey[k.original] = ki

		return true
	})

	res := Inspection{Lines: atomic.LoadInt64(&p.maxSeq)}

	for _, key := range p.flKeysList { // Objects and arrays are already removed from the list.
		if ki, ok := byKey[key]; ok {
			res.Keys = append(res.Keys, ki)
		}
	}

	return res, nil
}

// noteKey counts a value of the key and remembers a non-empty one as an example.
// It does nothing unless the processor is used by Inspect.
func (p *Processor) noteKey(seq int64, pk uint64, value []byte) {
	if !p.inspect {
		return
	}

	for m := atomic.LoadInt64(&p.maxSeq); seq > m; m = atomic.LoadInt64(&p.maxSeq) {
		if atomic.CompareAndSwapInt64(&p.maxSeq, m, seq) {
			break
		}
	}

	n, ok := p.counts.Load(pk)
	if !ok {
		n, _ = p.counts.LoadOrStore(pk, new(int64))
	}

	atomic.AddInt64(n, 1)

	if len(value) == 0 {
		return
	}

	if _, ok := p.examples.Load(pk); ok {
		return
	}

	if len(value) > maxExampleLen {
		value = value[:maxExampleLen]
		for len(value) > 0 && !utf8.Valid(value) { // Do not cut a rune in the middle.
			value = value[:len(value)-1]
		}
	}

	p.examples.LoadOrStore(pk, string(value))
}

// noteNumber is noteKey for numbers, raw may be empty.
func (p *Processor) noteNumber(seq int64, pk uint64, value float64, raw []byte) {
	if !p.inspect {
		return
	}

	if len(raw) == 0 {
		raw = strconv.AppendFloat(nil, value, 'g', -1, 64)
	}

	p.noteKey(seq, pk, raw)
}
