package relay

/*
#include <stdlib.h>
#include "config.h"
#include "network.h"
#include "storage.h"
*/
import "C"

import (
	"errors"
	"sync/atomic"
	"time"
	"unsafe"
)

// ServerConfig is Config of include/config.h, the details of every field are
// there. Fields that are zero have a default.
type ServerConfig struct {
	Port int
	// Workers is the number of threads. 0 serves everybody from one thread.
	Workers int
	// MaxClients is for each worker.
	MaxClients int
	// History is how many messages are kept for every topic, for new and
	// returning subscribers. 0 keeps nothing.
	History int
	// IdleTopics is how many topics without clients keep their history.
	IdleTopics int
	// Data is a directory for saving the history, empty keeps it in memory.
	Data string

	// sizes in bytes
	LineSize, BlockSize, ClientBuffer, KernelBuffer, MailboxSize, LogSize, DiskBuffer int

	WriteDelay, SyncInterval time.Duration
}

var serving atomic.Bool

// Serve runs a server and returns only if it fails. There can be one server in
// a process, and it cannot be started again.
func Serve(config ServerConfig) error {
	c := C.config_default()
	set(&c.port, int64(config.Port))
	set(&c.workers, int64(config.Workers))
	set(&c.max_clients, int64(config.MaxClients))
	set(&c.history, int64(config.History))
	set(&c.idle_topics, int64(config.IdleTopics))
	set(&c.line_size, int64(config.LineSize))
	set(&c.block_size, int64(config.BlockSize))
	set(&c.client_buffer, int64(config.ClientBuffer))
	set(&c.kernel_buffer, int64(config.KernelBuffer))
	set(&c.mailbox_size, int64(config.MailboxSize))
	set(&c.log_size, int64(config.LogSize))
	set(&c.disk_buffer, int64(config.DiskBuffer))
	set(&c.write_delay, milliseconds(config.WriteDelay))
	set(&c.sync_interval, milliseconds(config.SyncInterval))
	if config.Data != "" {
		// the server uses it until the end of the process
		c.data = C.CString(config.Data)
	}

	if problem := C.config_check(&c); problem != nil {
		C.free(unsafe.Pointer(c.data))
		return errors.New("relay: invalid config: " + C.GoString(problem))
	}
	if !serving.CompareAndSwap(false, true) {
		C.free(unsafe.Pointer(c.data))
		return errors.New("relay: there can be only one server in a process")
	}
	server := C.make_server(&c)
	if server.server_fd < 0 {
		return errors.New("relay: server could not be created, see stderr")
	}
	C.server_las(&server)
	C.server_close(&server)
	return errors.New("relay: server stopped, see stderr")
}

// SaveHistory writes everything that waits for the disk. Call it just before
// the process exits: the server accepts no message after it.
func SaveHistory() { C.storage_close() }
