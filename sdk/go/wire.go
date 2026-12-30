package xbus

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"
)

const (
	headerSize      = 48
	maxFrame        = 65536
	request         = 1
	reply           = 2
	notify          = 3
	ready           = 6
	ping            = 7
	pong            = 8
	streamOpen      = 9
	streamData      = 10
	streamWindow    = 11
	streamEnd       = 12
	streamCancel    = 13
	streamError     = 14
	heartbeat       = 0x80
	streamFeature   = 0x100
	source          = 0x100
	destination     = 0x101
	operation       = 0x102
	body            = 0x103
	errorCode       = 0x104
	timeout         = 0x108
	operationID     = 0x109
	operationSource = 0x10a
	deadline        = 0x10b
)

var be = binary.BigEndian
var errProtocol = errors.New("xbus: invalid frame")

type frame struct {
	kind        uint16
	id          uint64
	method      uint32
	streamValue uint32
	fields      [deadline - source + 1][]byte
}

func (f *frame) get(tag int) []byte        { return f.fields[tag-source] }
func (f *frame) set(tag int, value []byte) { f.fields[tag-source] = value }
func (f *frame) number(tag int) uint64 {
	if b := f.get(tag); len(b) == 8 {
		return be.Uint64(b)
	}
	return 0
}

func (f *frame) encode(seq uint32) ([]byte, error) {
	b := make([]byte, headerSize)
	copy(b, "XBUS")
	be.PutUint16(b[4:], 1)
	be.PutUint16(b[6:], headerSize)
	be.PutUint16(b[12:], f.kind)
	if f.number(errorCode) != 0 {
		be.PutUint16(b[14:], 1)
	}
	be.PutUint64(b[16:], f.id)
	be.PutUint32(b[32:], f.streamValue)
	be.PutUint32(b[36:], f.method)
	be.PutUint32(b[40:], seq)
	for i, data := range f.fields {
		if len(data) == 0 {
			continue
		}
		if len(data) > maxFrame-len(b)-4 {
			return nil, errors.New("xbus: frame too large")
		}
		b = be.AppendUint16(b, uint16(source+i))
		b = be.AppendUint16(b, uint16(len(data)))
		b = append(b, data...)
	}
	be.PutUint32(b[8:], uint32(len(b)))
	return b, nil
}

func (f *frame) decodeFields(data []byte, extension bool) error {
	for len(data) > 0 {
		if len(data) < 4 {
			return errProtocol
		}
		tag, n := int(be.Uint16(data)), int(be.Uint16(data[2:]))
		data = data[4:]
		if tag == 0 || n > len(data) {
			return errProtocol
		}
		value := data[:n:n]
		data = data[n:]
		if extension {
			continue
		}
		if ((tag == 3 || tag == 4) && n != 8) || (tag == 5 && n != 1) {
			return errProtocol
		}
		if tag < source || tag > deadline {
			continue
		}
		if f.get(tag) != nil {
			return errProtocol
		}
		switch tag {
		case timeout, errorCode, deadline:
			if n != 8 {
				return errProtocol
			}
		case source, destination, operation, operationID, operationSource:
			limit := 64
			if tag == operationID || tag == operationSource {
				limit = 128
			}
			if n == 0 || n > limit || bytes.IndexByte(value, 0) >= 0 {
				return errProtocol
			}
		}
		f.set(tag, value)
	}
	return nil
}

func readFrame(r io.Reader) (frame, error) {
	var h [headerSize]byte
	var f frame
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return f, err
	}
	start, total := int(be.Uint16(h[6:])), int(be.Uint32(h[8:]))
	flags := be.Uint16(h[14:])
	if string(h[:4]) != "XBUS" || be.Uint16(h[4:]) != 1 || start < headerSize || total < start ||
		total > maxFrame || flags > 1 || be.Uint32(h[44:]) != 0 {
		return f, errProtocol
	}
	f.kind = be.Uint16(h[12:])
	f.id = be.Uint64(h[16:])
	f.streamValue = be.Uint32(h[32:])
	f.method = be.Uint32(h[36:])
	payload := make([]byte, total-headerSize)
	if _, err := io.ReadFull(r, payload); err != nil {
		return f, err
	}
	if f.decodeFields(payload[:start-headerSize], true) != nil || f.decodeFields(payload[start-headerSize:], false) != nil ||
		(f.number(errorCode) != 0) != (flags == 1) || f.number(timeout) > 0xffffffff {
		return f, errProtocol
	}
	return f, nil
}

type session struct {
	writeMu sync.Mutex
	net.Conn
	input    *bufio.Reader
	seq      uint32
	features uint32
	streams  *streamSet
}

func (s *session) handshake(hello map[string]any) error {
	hs, err := json.Marshal(hello)
	if err != nil {
		return err
	}
	if len(hs) > maxFrame {
		return errors.New("xbus: handshake too large")
	}
	if _, err = s.Write(append(hs, '\n')); err != nil {
		return err
	}
	line, err := s.input.ReadSlice('\n')
	if err != nil {
		return err
	}
	var ack struct {
		Xbus int
		OK   bool
		Code int
		Mid  uint32
		Feat uint32
	}
	if err = json.Unmarshal(line, &ack); err != nil {
		return err
	}
	if !ack.OK {
		return fmt.Errorf("xbus: handshake rejected (code %d)", ack.Code)
	}
	if ack.Xbus != 1 || ack.Feat&0x20 == 0 || (hello["role"] == "module" && (ack.Mid == 0 || ack.Feat&8 == 0)) {
		return errors.New("xbus: incompatible broker")
	}
	s.features = ack.Feat
	return nil
}

func (s *session) send(f frame) error {
	s.seq++
	b, err := f.encode(s.seq)
	if err != nil {
		return err
	}
	_, err = s.Write(b)
	return err
}

func (s *session) sendModule(f frame) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return err
	}
	return s.send(f)
}
