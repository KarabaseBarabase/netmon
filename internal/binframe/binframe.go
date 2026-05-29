// Package binframe реализует фрейминг прикладного протокола netmon.
//
// Каждый кадр в TCP-потоке имеет фиксированный заголовок:
//
//	[4 байта: длина payload, big-endian uint32]
//	[1 байт:  тип кадра]
//	[N байт:  payload]
//
// Такой формат позволяет передавать в одном TCP-соединении как
// JSON-сообщения, так и сырые бинарные данные без коллизий, а так же
// мгновенно знать длину каждого кадра до его полного приёма.
package binframe

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
)

// FrameType — тип кадра.
type FrameType uint8

const (
	TypeJSON FrameType = 0x01 // payload — UTF-8 JSON
	TypeBin  FrameType = 0x02 // payload — произвольные байты
	TypeErr  FrameType = 0x03 // payload — JSON с описанием ошибки
)

// MaxFrameSize ограничивает максимальный размер payload (64 МБ)
// Это страховка от отправленных огромных кадров.
const MaxFrameSize = 64 * 1024 * 1024

const headerSize = 5

// ErrTooLarge возвращается, если длина в заголовке превышает MaxFrameSize.
var ErrTooLarge = errors.New("binframe: payload too large")

// Frame — единица обмена.
type Frame struct {
	Type    FrameType
	Payload []byte
}

// Conn оборачивает io.ReadWriter, добавляя сериализацию кадров
// и защиту записи мьютексом (за один TCP-сокет могут писать несколько
// горутин одновременно).
type Conn struct {
	rw      io.ReadWriter
	writeMu sync.Mutex

	// readBuf — буфер заголовка. Не разделяется между горутинами:
	// чтение должно идти из единственной горутины.
	readBuf [headerSize]byte
}

// NewConn создаёт фрейминг поверх произвольного потока.
// один писатель + один читатель за раз.
// Чтение должно вестись из одной горутины, иначе порядок кадров будет нарушен
func NewConn(rw io.ReadWriter) *Conn {
	return &Conn{rw: rw}
}

// ReadFrame читает один кадр. Возвращает io.EOF, если соединение закрыто
// ровно на границе кадра (без частично принятого заголовка)
func (c *Conn) ReadFrame() (Frame, error) {
	if _, err := io.ReadFull(c.rw, c.readBuf[:]); err != nil {
		return Frame{}, err
	}
	length := binary.BigEndian.Uint32(c.readBuf[0:4])
	ftype := FrameType(c.readBuf[4])
	if length > MaxFrameSize {
		return Frame{}, fmt.Errorf("%w: %d", ErrTooLarge, length)
	}
	payload := make([]byte, length)
	if length > 0 {
		if _, err := io.ReadFull(c.rw, payload); err != nil {
			return Frame{}, fmt.Errorf("read payload: %w", err)
		}
	}
	return Frame{Type: ftype, Payload: payload}, nil
}

// WriteFrame пишет один кадр. Атомарен относительно других вызовов WriteFrame на этом же Conn
func (c *Conn) WriteFrame(f Frame) error {
	if len(f.Payload) > MaxFrameSize {
		return ErrTooLarge
	}
	var hdr [headerSize]byte
	binary.BigEndian.PutUint32(hdr[0:4], uint32(len(f.Payload)))
	hdr[4] = byte(f.Type)

	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if _, err := c.rw.Write(hdr[:]); err != nil {
		return err
	}
	if len(f.Payload) > 0 {
		if _, err := c.rw.Write(f.Payload); err != nil {
			return err
		}
	}
	return nil
}
