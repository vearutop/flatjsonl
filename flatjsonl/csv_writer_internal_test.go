package flatjsonl

import (
	"encoding/csv"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCSVWriter_receiveRow(t *testing.T) {
	cw := &CSVWriter{nullValue: "\\N"}
	cw.b = &baseWriter{
		keys:       []flKey{{replaced: "a"}, {replaced: "b"}, {replaced: "c"}, {replaced: "d"}, {replaced: "e"}, {replaced: "f"}},
		keyIndexes: []int{0, 1, 2, 3, 4, 5},
	}

	cw.receiveRow(1, []Value{
		{Type: TypeString, String: ""},
		{Type: TypeNull},
		{Type: TypeAbsent},
		{Type: TypeString, String: "value"},
		{Type: TypeBool, Bool: true},
		{Type: TypeFloat, RawNumber: "12.34"},
	})

	assert.Equal(t, []string{"", "\\N", "\\N", "value", "true", "12.34"}, cw.b.row)
}

type failingCSVFile struct {
	closed bool
}

func (f *failingCSVFile) Write(_ []byte) (int, error) {
	return 0, io.ErrClosedPipe
}

func (f *failingCSVFile) Close() error {
	f.closed = true

	return nil
}

func TestCSVWriter_CloseReportsFlushError(t *testing.T) {
	for _, transposed := range []bool{false, true} {
		name := "primary"
		if transposed {
			name = "transposed"
		}

		t.Run(name, func(t *testing.T) {
			f := &failingCSVFile{}
			output := &CSVWriter{fn: name + ".csv", w: csv.NewWriter(f), fileWriter: &fileWriter{f: f}}
			require.NoError(t, output.w.Write([]string{"buffered row"}))

			root := output
			if transposed {
				root = &CSVWriter{w: csv.NewWriter(io.Discard), transposed: map[string]*CSVWriter{name: output}}
			}

			err := root.Close()
			require.ErrorIs(t, err, io.ErrClosedPipe)
			assert.ErrorContains(t, err, output.fn)
			assert.True(t, f.closed)
		})
	}
}
