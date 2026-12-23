package relay

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// the server can be started once in a process, so tests run themselves again
func TestMain(m *testing.M) {
	if text := os.Getenv("RELAY_TEST_SERVER"); text != "" {
		var config ServerConfig
		if err := json.Unmarshal([]byte(text), &config); err != nil {
			log.Fatal(err)
		}
		log.Fatal(Serve(config))
	}
	os.Exit(m.Run())
}

type testServer struct {
	t       testing.TB
	config  ServerConfig
	addr    string
	process *exec.Cmd
}

func startServer(t testing.TB, config ServerConfig) *testServer {
	t.Helper()
	free, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	config.Port = free.Addr().(*net.TCPAddr).Port
	free.Close()
	s := &testServer{t: t, config: config, addr: free.Addr().String()}
	s.start()
	t.Cleanup(s.kill)
	return s
}

func (s *testServer) start() {
	s.t.Helper()
	text, _ := json.Marshal(s.config)
	s.process = exec.Command(os.Args[0])
	s.process.Env = append(os.Environ(), "RELAY_TEST_SERVER="+string(text))
	check(s.t, s.process.Start())
	for range 200 {
		if c, err := net.Dial("tcp", s.addr); err == nil {
			c.Close()
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	s.t.Fatal("server did not start")
}

func (s *testServer) kill() {
	s.process.Process.Kill()
	s.process.Wait()
}

func (s *testServer) client() *Client {
	return New(Config{Addr: s.addr, MinBackoff: time.Millisecond, MaxBackoff: 50 * time.Millisecond})
}

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func pubSub(t testing.TB, client *Client, topic, filter string) (*Publisher, *Subscriber) {
	t.Helper()
	sub, err := client.Sub(filter)
	check(t, err)
	t.Cleanup(func() { sub.Close() })
	pub, err := client.Pub(topic)
	check(t, err)
	t.Cleanup(func() { pub.Close() })
	return pub, sub
}

func expect(t testing.TB, sub *Subscriber, texts ...string) {
	t.Helper()
	for _, text := range texts {
		message, err := sub.Recv()
		check(t, err)
		if message.String() != text {
			t.Fatalf("expected %q, got %q", text, message)
		}
	}
}

func expectError(t testing.TB, err, expected error) {
	t.Helper()
	if !errors.Is(err, expected) {
		t.Fatalf("expected %v, got %v", expected, err)
	}
}

func TestSendAndRecv(t *testing.T) {
	t.Parallel()
	for _, workers := range []int{0, 3} {
		server := startServer(t, ServerConfig{Workers: workers, History: 10})
		pub, sub := pubSub(t, server.client(), "home/kitchen", "home/+")

		check(t, pub.Send([]byte("21.5")))
		message, err := sub.Recv()
		check(t, err)
		if message.Topic != "home/kitchen" || message.String() != "21.5" || message.Sequence == 0 || message.Gap {
			t.Fatalf("%+v", message)
		}
		check(t, pub.Send(nil))
		check(t, pub.Send([]byte(" \x00\xff ")))
		expect(t, sub, "", " \x00\xff ")

		// a new one starts with the history, or continues where we want
		check(t, pub.Flush())
		late, err := server.client().Sub("home/kitchen")
		check(t, err)
		expect(t, late, "21.5", "", " \x00\xff ")
		late.Close()
		late, err = server.client().SubFrom("home/kitchen", message.Sequence)
		check(t, err)
		expect(t, late, "", " \x00\xff ")
		late.Close()
	}
}

func TestReaderAndWriter(t *testing.T) {
	t.Parallel()
	server := startServer(t, ServerConfig{History: 100})
	pub, sub := pubSub(t, server.client(), "io", "io")

	fmt.Fprintln(pub, "one")
	fmt.Fprint(pub, "tw")
	fmt.Fprint(pub, "o\nthree\nfo")
	log.New(pub, "log: ", 0).Print("x") // joins the line that is not complete
	check(t, json.NewEncoder(pub).Encode(map[string]int{"a": 1}))
	_, err := io.Copy(pub, strings.NewReader("last\nwithout end"))
	check(t, err)
	check(t, pub.Flush())

	lines := bufio.NewScanner(sub)
	for _, line := range []string{"one", "two", "three", "folog: x", `{"a":1}`, "last", "without end"} {
		if !lines.Scan() || lines.Text() != line {
			t.Fatalf("expected %q, got %q", line, lines.Text())
		}
	}

	// a small buffer gets a message in parts
	fmt.Fprintln(pub, "abcdef")
	small := make([]byte, 4)
	_, err = io.ReadFull(sub, small)
	check(t, err)
	n, err := sub.Read(small)
	check(t, err)
	if string(small[:n]) != "ef\n" {
		t.Fatalf("%q", small[:n])
	}
	sub.Close()
	if _, err := sub.Read(small); err != io.EOF {
		t.Fatal(err)
	}
}

func TestErrors(t *testing.T) {
	t.Parallel()
	server := startServer(t, ServerConfig{})
	client := server.client()

	for _, topic := range []string{"", "a b", "a\nb", "a/+", strings.Repeat("x", 300), strings.Repeat("x", 2000)} {
		if _, err := client.Pub(topic); err == nil {
			t.Fatalf("%q is accepted", topic)
		}
	}
	if _, err := client.Sub("a/#/b"); err == nil || !strings.Contains(err.Error(), "wildcard") {
		t.Fatal(err)
	}
	if _, err := New(Config{Addr: "nothing"}).Pub("a"); err == nil {
		t.Fatal("invalid address")
	}
	if _, err := New(Config{Addr: "127.0.0.1:1"}).Pub("a"); err == nil || !strings.Contains(err.Error(), "refused") {
		t.Fatal(err)
	}

	pub, sub := pubSub(t, client, "a", "a")
	expectError(t, pub.Send([]byte("a\nb")), ErrNewline)
	// "SEND a " and '\n' are also in the line
	expectError(t, pub.Send(make([]byte, 1024-7)), ErrTooLong)
	longest := strings.Repeat("x", 1024-8)
	check(t, pub.Send([]byte(longest)))
	expect(t, sub, longest)
	_, err := pub.Write(make([]byte, 5000))
	expectError(t, err, ErrTooLong)

	check(t, pub.Close())
	check(t, pub.Close())
	expectError(t, pub.Send(nil), ErrClosed)
	expectError(t, pub.Flush(), ErrClosed)
	_, err = pub.Write([]byte("x"))
	expectError(t, err, ErrClosed)

	if err := Serve(ServerConfig{Data: "x"}); err == nil || !strings.Contains(err.Error(), "--history") {
		t.Fatal(err)
	}
}

func TestLongLines(t *testing.T) {
	t.Parallel()
	server := startServer(t, ServerConfig{LineSize: 200000, BlockSize: 500000, KernelBuffer: 500000})
	pub, sub := pubSub(t, server.client(), "long", "long")
	text := strings.Repeat("0123456789", 19000)
	for range 5 {
		check(t, pub.Send([]byte(text)))
		expect(t, sub, text)
	}
}

func TestCloseWhileWaiting(t *testing.T) {
	t.Parallel()
	server := startServer(t, ServerConfig{})
	client := New(Config{Addr: server.addr, MaxPending: 100, Timeout: 300 * time.Millisecond})
	pub, sub := pubSub(t, client, "a", "a")

	var wait sync.WaitGroup
	for range 4 {
		wait.Add(1)
		go func() {
			defer wait.Done()
			for {
				if _, err := sub.Recv(); err != nil {
					expectClosed(t, err)
					return
				}
			}
		}()
	}
	time.Sleep(50 * time.Millisecond)
	server.kill()

	// nobody acknowledges, so all of these wait
	for i := range 4 {
		wait.Add(1)
		go func() {
			defer wait.Done()
			for {
				var err error
				if i%2 == 0 {
					err = pub.Send(make([]byte, 60))
				} else {
					_, err = pub.Write([]byte(strings.Repeat("y", 60) + "\npart"))
				}
				if err != nil {
					expectClosed(t, err)
					return
				}
			}
		}()
	}
	wait.Add(1)
	go func() {
		defer wait.Done()
		for {
			if err := pub.Flush(); err != nil {
				expectClosed(t, err)
				return
			}
		}
	}()
	time.Sleep(100 * time.Millisecond)

	started := time.Now()
	expectError(t, pub.Close(), ErrTimeout)
	check(t, sub.Close())
	wait.Wait()
	if took := time.Since(started); took > 2*time.Second {
		t.Fatal("close took", took)
	}
}

// Fatal is only for the goroutine of the test
func expectClosed(t testing.TB, err error) {
	if !errors.Is(err, ErrClosed) {
		t.Errorf("expected ErrClosed, got %v", err)
	}
}

// proxy drops its connections after random amounts of data.
func proxy(t testing.TB, target string) string {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			from, err := listener.Accept()
			if err != nil {
				return
			}
			to, err := net.Dial("tcp", target)
			if err != nil {
				from.Close()
				continue
			}
			pipe := func(a, b net.Conn) {
				io.CopyN(a, b, int64(rand.Intn(200000)))
				if rand.Intn(2) == 0 {
					a.(*net.TCPConn).SetLinger(0)
				}
				a.Close()
				b.Close()
			}
			go pipe(from, to)
			go pipe(to, from)
		}
	}()
	return listener.Addr().String()
}

// nothing is lost or out of order when connections break all the time. what is
// sent twice is not a problem of the subscriber.
func TestBadConnection(t *testing.T) {
	t.Parallel()
	for _, workers := range []int{0, 3} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			t.Parallel()
			testBadConnection(t, workers)
		})
	}
}

func testBadConnection(t *testing.T, workers int) {
	server := startServer(t, ServerConfig{Workers: workers, History: 100000})
	client := server.client()
	client.config.Addr = proxy(t, server.addr)
	client.config.MaxPending = 20000
	var pub *Publisher
	var sub *Subscriber
	var err error
	for sub == nil {
		sub, err = client.Sub("bad")
	}
	for pub == nil {
		pub, err = client.Pub("bad")
	}
	const count = 40000
	go func() {
		for i := range count {
			if err := pub.Send([]byte(strconv.Itoa(i))); err != nil {
				t.Error(err)
			}
		}
		if err = pub.Close(); err != nil {
			t.Error(err)
		}
	}()

	next, repeated, last := 0, 0, uint64(0)
	for next < count {
		message, err := sub.Recv()
		check(t, err)
		number, _ := strconv.Atoi(message.String())
		if number > next {
			t.Fatalf("%d came after %d", number, next-1)
		}
		if message.Sequence <= last || message.Gap {
			t.Fatalf("%+v after %d", message, last)
		}
		last = message.Sequence
		if number == next {
			next++
		} else {
			repeated++
		}
	}
	t.Logf("%d messages were sent again", repeated)
	sub.Close()
}

func TestServerRestarts(t *testing.T) {
	t.Parallel()
	server := startServer(t, ServerConfig{Workers: 2, History: 1000, Data: filepath.Join(t.TempDir(), "geçmiş")})
	pub, sub := pubSub(t, server.client(), "restart", "restart")
	check(t, pub.Send([]byte("before")))
	check(t, pub.Flush())
	expect(t, sub, "before")
	time.Sleep(100 * time.Millisecond)

	server.kill()
	check(t, pub.Send([]byte("while it is down")))
	server.start()
	check(t, pub.Flush())
	message, err := sub.Recv()
	check(t, err)
	// it was killed, so nobody can be sure
	if message.String() != "while it is down" || !message.Gap {
		t.Fatalf("%+v", message)
	}
	late, err := server.client().Sub("restart")
	check(t, err)
	expect(t, late, "before", "while it is down")
	late.Close()
}

// a server that is there but does not answer
func TestSilentServer(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("a process cannot be paused with kill")
	}
	t.Parallel()
	server := startServer(t, ServerConfig{History: 100})
	client := server.client()
	client.config.Timeout = 300 * time.Millisecond
	pub, sub := pubSub(t, client, "silent", "silent")

	// quiet but alive: this must not lose the connection
	time.Sleep(time.Second)
	check(t, pub.Send([]byte("1")))
	expect(t, sub, "1")

	pause(t, server.process.Process.Pid, true)
	check(t, pub.Send([]byte("2")))
	time.Sleep(time.Second)
	pause(t, server.process.Process.Pid, false)
	check(t, pub.Flush())
	expect(t, sub, "2")
}

func pause(t testing.TB, pid int, stop bool) {
	name := "-CONT"
	if stop {
		name = "-STOP"
	}
	check(t, exec.Command("kill", name, strconv.Itoa(pid)).Run())
}

func TestAtMostOnce(t *testing.T) {
	t.Parallel()
	server := startServer(t, ServerConfig{})
	client := server.client()
	client.config.QoS = AtMostOnce
	pub, sub := pubSub(t, client, "once", "once")
	go func() {
		for i := range 10000 {
			pub.Send([]byte(strconv.Itoa(i)))
		}
		pub.Close()
	}()
	for i := range 10000 {
		expect(t, sub, strconv.Itoa(i))
	}
}

func BenchmarkSend(b *testing.B) {
	server := startServer(b, ServerConfig{})
	pub, err := server.client().Pub("bench")
	check(b, err)
	data := make([]byte, 100)
	b.SetBytes(100)
	b.ResetTimer()
	for range b.N {
		check(b, pub.Send(data))
	}
	check(b, pub.Close())
}

func BenchmarkSendAndRecv(b *testing.B) {
	server := startServer(b, ServerConfig{})
	pub, sub := pubSub(b, server.client(), "bench", "bench")
	data := make([]byte, 100)
	// a subscriber that is too far behind is dropped, so do not go further
	window := make(chan struct{}, 20)
	const step = 1000
	b.SetBytes(100)
	b.ResetTimer()
	go func() {
		for i := range b.N {
			if i%step == 0 {
				window <- struct{}{}
			}
			pub.Send(data)
		}
	}()
	for i := range b.N {
		message, err := sub.Recv()
		if err != nil || message.Gap {
			b.Fatal(err, message)
		}
		if i%step == 0 {
			<-window
		}
	}
}

// what the last one avoids: Recv tells that something is lost
func TestSlowSubscriber(t *testing.T) {
	t.Parallel()
	server := startServer(t, ServerConfig{History: 100, ClientBuffer: 100000})
	pub, sub := pubSub(t, server.client(), "slow", "slow")
	for range 100000 {
		check(t, pub.Send(make([]byte, 100)))
	}
	check(t, pub.Flush())
	check(t, pub.Send([]byte("end")))
	gaps := 0
	for {
		message, err := sub.Recv()
		check(t, err)
		if message.Gap {
			gaps++
		}
		if message.String() == "end" {
			break
		}
	}
	if gaps == 0 {
		t.Fatal("it lost messages without telling")
	}
}
