package main

import (
	"encoding/binary"
	"testing"
)

// Test basic round-trip of compact string and array length encoding
func TestEncoderDecoder_StringAndArray(t *testing.T) {
	enc := NewEncoder()
	// correlation id placeholder
	enc.PutInt32(123)
	enc.EndStruct()
	values := []string{"alpha", "beta", "gamma"}
	enc.PutCompactArrayLen(len(values))
	for _, v := range values {
		enc.PutString(v)
		enc.EndStruct()
	}
	enc.PutLen()
	frame := enc.Bytes()

	dec := NewDecoder(frame)
	dec.SkipFrameLen() // skip 4-byte length prefix
	// read correlation id then tagged fields terminator
	dec.ReadUint32()
	dec.EndStruct()
	arrLen := dec.CompactArrayLen()
	if arrLen != uint64(len(values)) {
		// Provide diagnostic of raw bytes
		for i := 0; i < len(frame); i++ {
			t.Logf("%d: %02x", i, frame[i])
		}
		l := binary.BigEndian.Uint32(frame[0:4])
		t.Fatalf("array length mismatch: got %d want %d (frameLen=%d total=%d)", arrLen, len(values), l, len(frame))
	}
	for i := 0; i < int(arrLen); i++ {
		got := dec.ReadString()
		if got != values[i] {
			t.Fatalf("expected %s got %s", values[i], got)
		}
		dec.EndStruct()
	}
}

func TestEncoderDecoder_Bytes(t *testing.T) {
	enc := NewEncoder()
	payload := []byte{1, 2, 3, 4, 5}
	enc.PutInt32(999)
	enc.EndStruct()
	// encode compact bytes
	enc.offset += binary.PutUvarint(enc.b[enc.offset:], uint64(len(payload)+1))
	copy(enc.b[enc.offset:], payload)
	enc.offset += len(payload)
	enc.EndStruct()
	enc.PutLen()
	buf := enc.Bytes()

	dec := NewDecoder(buf)
	dec.SkipFrameLen()
	cid := dec.ReadUint32()
	if cid != 999 {
		t.Fatalf("cid mismatch %d", cid)
	}
	dec.EndStruct()
	b := dec.ReadBytes()
	if len(b) != len(payload) {
		t.Fatalf("bytes len mismatch")
	}
	for i := range b {
		if b[i] != payload[i] {
			t.Fatalf("payload mismatch at %d", i)
		}
	}
}
