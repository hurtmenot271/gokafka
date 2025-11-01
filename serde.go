package main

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
