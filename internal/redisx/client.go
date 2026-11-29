// Package redisx is a small, dependency-free Redis client that speaks RESP2.
//
// It implements only what Conveyor needs: a pooled connection, generic
// command execution, and Lua scripts with EVALSHA/EVAL fallback. Writing it
// by hand keeps the project stdlib-only and makes the wire protocol visible.
package redisx

import (
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Nil is returned for a RESP null bulk string or null array.
var Nil = errors.New("redisx: nil")

// Error is an error reply sent by the Redis server (a line starting with '-').
type Error string

func (e Error) Error() string { return string(e) }

// Options configures a Client.
type Options struct {
	Addr        string        // host:port, default localhost:6379
	Password    string        // optional AUTH password
	DB          int           // optional SELECT index
	PoolSize    int           // max idle connections kept, default 16
	DialTimeout time.Duration // default 3s
	IOTimeout   time.Duration // per-command read/write deadline when ctx has none, default 5s
}

// Client is safe for concurrent use.
type Client struct {
	opt  Options
	idle chan *conn
	mu   sync.Mutex
	shut bool
}

type conn struct {
	nc net.Conn
	r  *bufio.Reader
	w  *bufio.Writer
}

// New creates a client. Connections are dialed lazily.
func New(opt Options) *Client {
	if opt.Addr == "" {
		opt.Addr = "localhost:6379"
	}
	if opt.PoolSize <= 0 {
		opt.PoolSize = 16
	}
	if opt.DialTimeout <= 0 {
		opt.DialTimeout = 3 * time.Second
	}
	if opt.IOTimeout <= 0 {
		opt.IOTimeout = 5 * time.Second
	}
	return &Client{opt: opt, idle: make(chan *conn, opt.PoolSize)}
}

// Close closes all idle connections.
func (c *Client) Close() error {
	c.mu.Lock()
	c.shut = true
	c.mu.Unlock()
	for {
		select {
		case cn := <-c.idle:
			cn.nc.Close()
		default:
			return nil
		}
	}
}

func (c *Client) get(ctx context.Context) (*conn, error) {
	select {
	case cn := <-c.idle:
		return cn, nil
	default:
	}
	d := net.Dialer{Timeout: c.opt.DialTimeout}
	nc, err := d.DialContext(ctx, "tcp", c.opt.Addr)
	if err != nil {
		return nil, err
	}
	cn := &conn{nc: nc, r: bufio.NewReader(nc), w: bufio.NewWriter(nc)}
	if c.opt.Password != "" {
		if _, err := c.roundTrip(ctx, cn, "AUTH", c.opt.Password); err != nil {
			nc.Close()
			return nil, err
		}
	}
	if c.opt.DB != 0 {
		if _, err := c.roundTrip(ctx, cn, "SELECT", c.opt.DB); err != nil {
			nc.Close()
			return nil, err
		}
	}
	return cn, nil
}

func (c *Client) put(cn *conn) {
	c.mu.Lock()
	shut := c.shut
	c.mu.Unlock()
	if shut {
		cn.nc.Close()
		return
	}
	select {
	case c.idle <- cn:
	default:
		cn.nc.Close()
	}
}

// Do sends one command and returns its reply. Reply types:
// string (simple string), int64, []byte (bulk), []any (array), or Nil error.
func (c *Client) Do(ctx context.Context, args ...any) (any, error) {
	cn, err := c.get(ctx)
	if err != nil {
		return nil, err
	}
	v, err := c.roundTrip(ctx, cn, args...)
	var rerr Error
	if err != nil && !errors.As(err, &rerr) && !errors.Is(err, Nil) {
		cn.nc.Close() // network/protocol error: connection state unknown
		return nil, err
	}
	c.put(cn)
	return v, err
}

func (c *Client) roundTrip(ctx context.Context, cn *conn, args ...any) (any, error) {
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(c.opt.IOTimeout)
	}
	cn.nc.SetDeadline(deadline)
	if err := writeCommand(cn.w, args); err != nil {
		return nil, err
	}
	if err := cn.w.Flush(); err != nil {
		return nil, err
	}
	return readReply(cn.r)
}

func writeCommand(w *bufio.Writer, args []any) error {
	fmt.Fprintf(w, "*%d\r\n", len(args))
	for _, a := range args {
		var s string
		switch v := a.(type) {
		case string:
			s = v
		case []byte:
			s = string(v)
		case int:
			s = strconv.Itoa(v)
		case int64:
			s = strconv.FormatInt(v, 10)
		case float64:
			s = strconv.FormatFloat(v, 'f', -1, 64)
		case bool:
			if v {
				s = "1"
			} else {
				s = "0"
			}
		default:
			return fmt.Errorf("redisx: unsupported argument type %T", a)
		}
		fmt.Fprintf(w, "$%d\r\n%s\r\n", len(s), s)
	}
	return nil
}

func readLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	if len(line) < 2 || line[len(line)-2] != '\r' {
		return "", fmt.Errorf("redisx: malformed line %q", line)
	}
	return line[:len(line)-2], nil
}

func readReply(r *bufio.Reader) (any, error) {
	line, err := readLine(r)
	if err != nil {
		return nil, err
	}
	if line == "" {
		return nil, errors.New("redisx: empty reply")
	}
	body := line[1:]
	switch line[0] {
	case '+':
		return body, nil
	case '-':
		return nil, Error(body)
	case ':':
		return strconv.ParseInt(body, 10, 64)
	case '$':
		n, err := strconv.Atoi(body)
		if err != nil {
			return nil, err
		}
		if n < 0 {
			return nil, Nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		return buf[:n], nil
	case '*':
		n, err := strconv.Atoi(body)
		if err != nil {
			return nil, err
		}
		if n < 0 {
			return nil, Nil
		}
		out := make([]any, n)
		for i := range out {
			v, err := readReply(r)
			if err != nil && !errors.Is(err, Nil) {
				var rerr Error
				if errors.As(err, &rerr) {
					out[i] = rerr
					continue
				}
				return nil, err
			}
			out[i] = v // nil for null elements
		}
		return out, nil
	}
	return nil, fmt.Errorf("redisx: unknown reply type %q", line[0])
}

// Script is a Lua script executed with EVALSHA, falling back to EVAL once
// if the server does not have it cached (e.g. after a Redis restart).
type Script struct {
	src string
	sha string
}

// NewScript computes the script's SHA1 locally.
func NewScript(src string) *Script {
	h := sha1.Sum([]byte(src))
	return &Script{src: src, sha: hex.EncodeToString(h[:])}
}

// Run executes the script with the given keys and args.
func (s *Script) Run(ctx context.Context, c *Client, keys []string, args ...any) (any, error) {
	call := func(cmd, body string) (any, error) {
		a := make([]any, 0, 3+len(keys)+len(args))
		a = append(a, cmd, body, len(keys))
		for _, k := range keys {
			a = append(a, k)
		}
		a = append(a, args...)
		return c.Do(ctx, a...)
	}
	v, err := call("EVALSHA", s.sha)
	var rerr Error
	if errors.As(err, &rerr) && strings.HasPrefix(string(rerr), "NOSCRIPT") {
		return call("EVAL", s.src)
	}
	return v, err
}

// ---- reply helpers ----

// Str converts a bulk or simple string reply to string.
func Str(v any, err error) (string, error) {
	if err != nil {
		return "", err
	}
	switch t := v.(type) {
	case []byte:
		return string(t), nil
	case string:
		return t, nil
	case int64:
		return strconv.FormatInt(t, 10), nil
	}
	return "", fmt.Errorf("redisx: unexpected reply %T", v)
}

// Int converts an integer reply to int64.
func Int(v any, err error) (int64, error) {
	if err != nil {
		return 0, err
	}
	switch t := v.(type) {
	case int64:
		return t, nil
	case []byte:
		return strconv.ParseInt(string(t), 10, 64)
	case string:
		return strconv.ParseInt(t, 10, 64)
	}
	return 0, fmt.Errorf("redisx: unexpected reply %T", v)
}

// Strings converts an array reply of bulk strings to []string.
func Strings(v any, err error) ([]string, error) {
	if err != nil {
		return nil, err
	}
	arr, ok := v.([]any)
	if !ok {
		return nil, fmt.Errorf("redisx: unexpected reply %T", v)
	}
	out := make([]string, 0, len(arr))
	for _, e := range arr {
		s, err := Str(e, nil)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, nil
}

// StringMap converts a flat key/value array reply (HGETALL) to a map.
func StringMap(v any, err error) (map[string]string, error) {
	ss, err := Strings(v, err)
	if err != nil {
		return nil, err
	}
	if len(ss)%2 != 0 {
		return nil, errors.New("redisx: odd-length map reply")
	}
	m := make(map[string]string, len(ss)/2)
	for i := 0; i < len(ss); i += 2 {
		m[ss[i]] = ss[i+1]
	}
	return m, nil
}
