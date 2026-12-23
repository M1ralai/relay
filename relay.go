// Package relay is a pub/sub client and server. It is a thin wrapper, all of the
// work is done by the C code in this repository, so it needs cgo.
//
//	client := relay.New(relay.Config{Addr: "localhost:8080"})
//
//	pub, err := client.Pub("home/kitchen/temperature")
//	err = pub.Send([]byte("21.5"))
//
//	sub, err := client.Sub("home/+/temperature")
//	for message := range sub.Messages() {
//		fmt.Println(message.Topic, message)
//	}
//
// Every [Publisher] and [Subscriber] is one connection and reconnects on its
// own. A publisher sends again what the server did not acknowledge, a subscriber
// continues after the last message it got. How far back it can go depends on
// the history of the server.
//
// A Publisher is also an [io.Writer] and a Subscriber an [io.Reader], one line
// for each message, so they work with json.Encoder, log.Logger, bufio.Scanner,
// io.Copy and everything else that takes these.
package relay

/*
#cgo CFLAGS: -I${SRCDIR}/include
#cgo !windows LDFLAGS: -pthread
#cgo windows CFLAGS: -D_WIN32_WINNT=0x0A00 -D__USE_MINGW_ANSI_STDIO=1
#cgo windows LDFLAGS: -static -lpthread -lws2_32
#include <stdlib.h>
#include "client.h"
#include "network.h"
#include "storage.h"
*/
import "C"

import (
	"errors"
	"fmt"
	"io"
	"iter"
	"net"
	"strconv"
	"sync"
	"time"
	"unsafe"
)

var (
	// ErrClosed is returned after Close.
	ErrClosed = errors.New("relay: closed")
	// ErrRefused means that the server refused something and trying again is
	// useless, like an invalid topic. The reason is in the text of the error.
	ErrRefused = errors.New("relay: refused")
	// ErrTimeout means that Close gave up before everything was acknowledged.
	ErrTimeout = errors.New("relay: not everything is acknowledged")
	// ErrNewline means that a message has a '\n', which ends a message.
	ErrNewline = errors.New("relay: message has a newline")
	// ErrTooLong means that a message does not fit into LineSize of the server.
	ErrTooLong = errors.New("relay: message is too long")
)

// QoS is what happens to published messages when a connection is lost.
type QoS int

const (
	// AtLeastOnce sends everything that is not acknowledged again. A message
	// arrives twice if only its acknowledgement was lost.
	AtLeastOnce QoS = iota
	// AtMostOnce never repeats a message, the ones on their way can be lost.
	AtMostOnce
)

// Config is for clients. Fields that are zero have a default.
type Config struct {
	// Addr is "localhost:8080" by default.
	Addr string
	// QoS is only for publishers, subscribers always continue where they were.
	QoS QoS
	// MaxPending is how many bytes can wait for an acknowledgement, Send blocks
	// after this. 1 MB by default.
	MaxPending int
	// Timeout is for connecting, for Close, and for how long the server can be
	// silent when an answer is expected. 15s by default.
	Timeout time.Duration
	// MinBackoff and MaxBackoff are the time between two attempts to reconnect,
	// it doubles every time. 100ms and 5s by default.
	MinBackoff, MaxBackoff time.Duration
}

// Client creates publishers and subscribers with the same Config.
type Client struct{ config Config }

// New does not connect, Pub and Sub do.
func New(config Config) *Client { return &Client{config} }

// toC gives a config that is valid until free.
func (c Config) toC() (config C.ClientConfig, free func(), err error) {
	config = C.client_config_default()
	if c.Addr != "" {
		host, text, err := net.SplitHostPort(c.Addr)
		if err != nil {
			return config, nil, fmt.Errorf("relay: %w", err)
		}
		port, err := strconv.ParseUint(text, 10, 16)
		if err != nil {
			return config, nil, fmt.Errorf("relay: port: %w", err)
		}
		config.port = C.uint32_t(port)
		if host != "" {
			config.host = C.CString(host)
		}
	}
	if c.QoS == AtMostOnce {
		config.at_most_once = 1
	}
	set(&config.max_pending, int64(c.MaxPending))
	set(&config.timeout, milliseconds(c.Timeout))
	set(&config.min_backoff, milliseconds(c.MinBackoff))
	set(&config.max_backoff, milliseconds(c.MaxBackoff))
	config.max_backoff = max(config.max_backoff, config.min_backoff)
	return config, func() { C.free(unsafe.Pointer(config.host)) }, nil
}

func set(field *C.uint32_t, value int64) {
	if value > 0 {
		*field = C.uint32_t(min(value, 1<<31-1))
	}
}

// milliseconds never makes a small duration zero, that is the default.
func milliseconds(d time.Duration) int64 {
	return int64((d + time.Millisecond - 1) / time.Millisecond)
}

func toError(result C.int, reason func() string) error {
	switch result {
	case C.RELAY_OK:
		return nil
	case C.RELAY_CLOSED:
		return ErrClosed
	case C.RELAY_TIMEOUT:
		return ErrTimeout
	case C.RELAY_NEWLINE:
		return ErrNewline
	case C.RELAY_TOO_LONG:
		return ErrTooLong
	case C.RELAY_REFUSED:
		return fmt.Errorf("%w: %s", ErrRefused, reason())
	}
	return errors.New("relay: no memory")
}

func pointer(data []byte) (*C.char, C.size_t) {
	return (*C.char)(unsafe.Pointer(unsafe.SliceData(data))), C.size_t(len(data))
}

// Publisher sends messages to one topic. All methods can be used from many
// goroutines.
//
// Send returns when the message is queued, and messages that wait together are
// sent together. Use Flush or Close to be sure that they arrived.
type Publisher struct {
	// everybody who uses c holds it for reading, Close frees c
	mu    sync.RWMutex
	c     *C.RelayPublisher
	topic string
	close func() error
}

var _ io.WriteCloser = (*Publisher)(nil)

// Pub connects and becomes a publisher of the topic. An error is only about the
// first connection, later it reconnects on its own.
func (c *Client) Pub(topic string) (*Publisher, error) {
	config, free, err := c.config.toC()
	if err != nil {
		return nil, err
	}
	defer free()
	name := C.CString(topic)
	defer C.free(unsafe.Pointer(name))

	var reason [C.RELAY_ERROR_SIZE]C.char
	opened := C.relay_pub_open(&config, name, &reason[0])
	if opened == nil {
		return nil, errors.New("relay: " + C.GoString(&reason[0]))
	}
	p := &Publisher{c: opened, topic: topic}
	p.close = sync.OnceValue(func() error {
		// the others return after this, so the lock is free soon
		err := p.toError(C.relay_pub_close(opened))
		p.mu.Lock()
		defer p.mu.Unlock()
		C.relay_pub_free(opened)
		p.c = nil
		return err
	})
	return p, nil
}

func (p *Publisher) toError(result C.int) error {
	return toError(result, func() string {
		var reason [C.RELAY_ERROR_SIZE]C.char
		C.relay_pub_error(p.c, &reason[0])
		return C.GoString(&reason[0])
	})
}

func (p *Publisher) use(call func() C.int) error {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.c == nil {
		return ErrClosed
	}
	return p.toError(call())
}

// Topic returns the topic it was created with.
func (p *Publisher) Topic() string { return p.topic }

// Send publishes one message, it can have any byte except '\n'. It waits only
// while Config.MaxPending is full.
func (p *Publisher) Send(data []byte) error {
	return p.use(func() C.int {
		start, length := pointer(data)
		return C.relay_pub_send(p.c, start, length)
	})
}

// Write makes Publisher an io.Writer: every line is a message, without its
// '\n'. Data without a '\n' at the end waits for the rest of the line, or for
// Flush or Close.
func (p *Publisher) Write(data []byte) (int, error) {
	err := p.use(func() C.int {
		start, length := pointer(data)
		return C.relay_pub_write(p.c, start, length)
	})
	if err != nil {
		return 0, err
	}
	return len(data), nil
}

// Flush waits until the server has everything that was sent before it. With
// AtMostOnce it only waits until everything is given to the system.
func (p *Publisher) Flush() error {
	return p.use(func() C.int { return C.relay_pub_flush(p.c) })
}

// Close sends what is waiting, for at most Config.Timeout.
func (p *Publisher) Close() error { return p.close() }

// Message is what a subscriber receives.
type Message struct {
	Topic string
	Data  []byte
	// Sequence grows with every message of the server, whatever the topic is.
	Sequence uint64
	// Gap is true if messages before this one are lost, or could be: history of
	// the server was too short, or it crashed.
	Gap bool
}

// String returns Data.
func (m Message) String() string { return string(m.Data) }

// Subscriber receives the messages of one topic, or of all the topics that match
// a wildcard: '+' is exactly one level, '#' at the end is the rest. All methods
// can be used from many goroutines, a message goes to only one of them.
type Subscriber struct {
	// held while receiving, Close frees c
	mu     sync.Mutex
	c      *C.RelaySubscriber
	filter string
	last   Message
	close  func() error

	// for Read: what did not fit
	readMu sync.Mutex
	rest   []byte
}

var _ io.ReadCloser = (*Subscriber)(nil)

// Sub connects and subscribes, it starts with the history that the server has.
// An error is only about the first connection, later it reconnects on its own.
func (c *Client) Sub(filter string) (*Subscriber, error) { return c.SubFrom(filter, 0) }

// SubFrom continues after the message with this Sequence. Save the sequence
// after a message is handled, then nothing is missed when the program restarts.
func (c *Client) SubFrom(filter string, sequence uint64) (*Subscriber, error) {
	config, free, err := c.config.toC()
	if err != nil {
		return nil, err
	}
	defer free()
	name := C.CString(filter)
	defer C.free(unsafe.Pointer(name))

	var reason [C.RELAY_ERROR_SIZE]C.char
	opened := C.relay_sub_open(&config, name, C.uint64_t(sequence), &reason[0])
	if opened == nil {
		return nil, errors.New("relay: " + C.GoString(&reason[0]))
	}
	s := &Subscriber{c: opened, filter: filter}
	s.close = sync.OnceValue(func() error {
		// Recv returns after this
		C.relay_sub_close(opened)
		s.mu.Lock()
		defer s.mu.Unlock()
		C.relay_sub_free(opened)
		s.c = nil
		return nil
	})
	return s, nil
}

// Filter returns the topic or wildcard it was created with.
func (s *Subscriber) Filter() string { return s.filter }

// Recv waits for the next message. Close ends the waiting.
func (s *Subscriber) Recv() (Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.c == nil {
		return Message{}, ErrClosed
	}
	var m C.RelayMessage
	result := C.relay_sub_receive(s.c, &m)
	if result != C.RELAY_OK {
		return Message{}, toError(result, func() string { return C.GoString(C.relay_sub_error(s.c)) })
	}
	// most of the time topic is the same with the last one
	if topic := unsafe.Slice((*byte)(unsafe.Pointer(m.topic)), m.topic_length); string(topic) != s.last.Topic {
		s.last.Topic = string(topic)
	}
	s.last.Sequence = uint64(m.sequence)
	return Message{
		Topic:    s.last.Topic,
		Data:     C.GoBytes(unsafe.Pointer(m.data), C.int(m.length)),
		Sequence: s.last.Sequence,
		Gap:      m.has_gap != 0,
	}, nil
}

// Messages is for range, it ends after Close. Use Recv to see other errors.
func (s *Subscriber) Messages() iter.Seq[Message] {
	return func(yield func(Message) bool) {
		for {
			message, err := s.Recv()
			if err != nil || !yield(message) {
				return
			}
		}
	}
}

// Read makes Subscriber an io.Reader: data of every message and a '\n'. It
// returns io.EOF after Close.
func (s *Subscriber) Read(buffer []byte) (int, error) {
	s.readMu.Lock()
	defer s.readMu.Unlock()
	if len(s.rest) == 0 && len(buffer) > 0 {
		message, err := s.Recv()
		if err == ErrClosed {
			return 0, io.EOF
		}
		if err != nil {
			return 0, err
		}
		s.rest = append(message.Data, '\n')
	}
	n := copy(buffer, s.rest)
	s.rest = s.rest[n:]
	return n, nil
}

// Close stops receiving.
func (s *Subscriber) Close() error { return s.close() }
