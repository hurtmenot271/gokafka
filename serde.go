package main

import "encoding/binary"

type Encoder struct {
	b      []byte
	offset int
}

func NewEncoder() Encoder {
	return Encoder{b: make([]byte, 8192), offset: 4} // start at 4 to leave space for length uint32
}

func (e *Encoder) PutInt32(i uint32) {
	Encoding.PutUint32(e.b[e.offset:], i)
	e.offset += 4
}

func (e *Encoder) PutInt64(i uint64) {
	Encoding.PutUint64(e.b[e.offset:], i)
	e.offset += 8
}

func (e *Encoder) PutInt16(i uint16) {
	Encoding.PutUint16(e.b[e.offset:], i)
	e.offset += 2
}

func (e *Encoder) PutLen() {
	Encoding.PutUint32(e.b, uint32(e.offset-4))
}

func (e *Encoder) Bytes() []byte {
	return e.b[:e.offset]
}

func (e *Encoder) PutCompactArrayLen(l int) {
	// nil arrays should return -1
	e.offset += binary.PutUvarint(e.b[e.offset:], uint64(l+1))
}

func (e *Encoder) EndStruct() {
	// https://cwiki.apache.org/confluence/display/KAFKA/KIP-482%3A+The+Kafka+Protocol+should+Support+Optional+Tagged+Fields
	// dont know why ??
	e.b[e.offset] = 0
	e.offset++
}

func (e *Encoder) PutString(s string) {
	// Kafka compact strings use unsigned varint of (len + 1)
	e.offset += binary.PutUvarint(e.b[e.offset:], uint64(len(s)+1))
	copy(e.b[e.offset:], s)
	e.offset += len(s)
}

type Decoder struct {
	b      []byte
	offset int
}

func NewDecoder(b []byte) Decoder {
	return Decoder{b: b}
}

func (d *Decoder) SkipHeader() {
	// msg len 4 + api key 2 + api version 2 + correlation id 4
	// + len(client_id) 2 + client_id X + no tags 1
	headerLength := 4 + 2 + 2 + 4 + 2 + Encoding.Uint16(d.b[12:])
	d.offset += int(headerLength)

}

// SkipFrameLen advances past the initial 4-byte length prefix (if present)
func (d *Decoder) SkipFrameLen() { d.offset += 4 }

func (d *Decoder) CompactArrayLen() uint64 {
	arrayLen, n := binary.Uvarint(d.b[d.offset:])
	arrayLen--
	d.offset += n
	return arrayLen
}

func (d *Decoder) ReadUint16() uint16 {
	res := Encoding.Uint16(d.b[d.offset:])
	d.offset += 2
	return res

}

func (d *Decoder) ReadUint32() uint32 {
	res := Encoding.Uint32(d.b[d.offset:])
	d.offset += 4
	return res

}

func (d *Decoder) Uint64() uint64 {
	res := Encoding.Uint64(d.b[d.offset:])
	d.offset += 8
	return res

}

func (d *Decoder) ReadBytes() []byte {
	bytesLen, n := binary.Uvarint(d.b[d.offset:])
	if n <= 0 {
		return nil
	}
	// compact bytes length is encoded as (len + 1)
	if bytesLen == 0 {
		// nullable compact bytes: 0 indicates null
		d.offset += n
		return nil
	}
	bytesLen--
	d.offset += n
	res := d.b[d.offset : d.offset+int(bytesLen)]
	d.offset += int(bytesLen)
	return res
}

func (d *Decoder) ReadString() string {
	stringLen, n := binary.Uvarint(d.b[d.offset:])
	d.offset += n
	// nullable compact string: 0 indicates null
	if stringLen == 0 {
		return ""
	}
	stringLen--
	res := d.b[d.offset : d.offset+int(stringLen)]
	d.offset += int(stringLen)
	return string(res)
}

// EndStruct consumes the tagged fields terminator in flexible versions
func (d *Decoder) EndStruct() {
	// https://cwiki.apache.org/confluence/display/KAFKA/KIP-482%3A+The+Kafka+Protocol+should+Support+Optional+Tagged+Fields
	// dont know why ??
	d.offset++
}

// Backward compatibility for previous typo
func (d *Decoder) EndStuct() { d.EndStruct() }

// Provide a consistent ReadUint64 helper while keeping existing Uint64
func (d *Decoder) ReadUint64() uint64 { return d.Uint64() }
