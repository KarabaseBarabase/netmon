package binframe

import (
	"bytes"
	"io"
	"testing"
)

func TestRoundtrip(t *testing.T) {
	var buf bytes.Buffer
	c := NewConn(&buf)
	cases := []Frame{
		{Type: TypeJSON, Payload: []byte(`{"hello":"world"}`)},
		{Type: TypeBin, Payload: bytes.Repeat([]byte{0xAB, 0xCD}, 1024)},
		{Type: TypeErr, Payload: []byte(`{"err":"x"}`)},
		{Type: TypeJSON, Payload: nil},
	}
	for _, f := range cases {
		if err := c.WriteFrame(f); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	// Читаем тем же Conn, поверх того же буфера.
	for i, want := range cases {
		got, err := c.ReadFrame()
		if err != nil {
			t.Fatalf("read[%d]: %v", i, err)
		}
		if got.Type != want.Type {
			t.Errorf("frame[%d] type %v want %v", i, got.Type, want.Type)
		}
		if !bytes.Equal(got.Payload, want.Payload) {
			t.Errorf("frame[%d] payload mismatch (len got=%d want=%d)",
				i, len(got.Payload), len(want.Payload))
		}
	}
	if _, err := c.ReadFrame(); err != io.EOF {
		t.Errorf("expected EOF after last frame, got %v", err)
	}
}

func TestTooLarge(t *testing.T) {
	var buf bytes.Buffer
	c := NewConn(&buf)
	huge := Frame{Type: TypeBin, Payload: make([]byte, MaxFrameSize+1)}
	if err := c.WriteFrame(huge); err != ErrTooLarge {
		t.Errorf("got %v want ErrTooLarge", err)
	}
}
