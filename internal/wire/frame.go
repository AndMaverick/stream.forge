// Package wire implements the stream.forge network protocol: length-prefixed
// frames, the authentication handshake, access control lists, and the binary
// encoding of every client request and response.
//
// A connection starts with a handshake (see Handshake) and then carries
// frames. A frame is a 4-byte big-endian length followed by that many payload
// bytes. Client frames are requests (api key, correlation id, body) answered by
// responses (correlation id, body) in any order; peer frames carry broker to
// broker replication traffic and are not answered.
package wire

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// DefaultMaxFrame bounds a single frame so that a peer cannot make the broker
// allocate unbounded memory with a forged length prefix.
const DefaultMaxFrame = 64 << 20

// ErrFrameTooLarge is returned for a frame whose length prefix exceeds the limit.
var ErrFrameTooLarge = errors.New("wire: frame exceeds the size limit")

// WriteFrame writes payload as one frame with a single Write call.
func WriteFrame(w io.Writer, payload []byte) error {
	buf := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(buf, uint32(len(payload)))
	copy(buf[4:], payload)
	_, err := w.Write(buf)
	return err
}

// ReadFrame reads one frame. The length is checked against max before any
// payload is allocated. A clean end of stream before a frame starts returns io.EOF.
func ReadFrame(r *bufio.Reader, max int) ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if max <= 0 {
		max = DefaultMaxFrame
	}
	if int64(n) > int64(max) {
		return nil, fmt.Errorf("%w: %d > %d", ErrFrameTooLarge, n, max)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return buf, nil
}
