package redisx

import (
	"bufio"
	"errors"
	"strings"
	"testing"
)

func TestReadReply(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"+OK\r\n", "OK"},
		{":42\r\n", "42"},
		{"$5\r\nhello\r\n", "hello"},
		{"$0\r\n\r\n", ""},
	}
	for _, c := range cases {
		got, err := Str(readReply(bufio.NewReader(strings.NewReader(c.in))))
		if err != nil || got != c.want {
			t.Fatalf("%q: got %q err %v", c.in, got, err)
		}
	}
	if _, err := readReply(bufio.NewReader(strings.NewReader("$-1\r\n"))); !errors.Is(err, Nil) {
		t.Fatalf("null bulk: %v", err)
	}
	_, err := readReply(bufio.NewReader(strings.NewReader("-ERR boom\r\n")))
	var re Error
	if !errors.As(err, &re) || string(re) != "ERR boom" {
		t.Fatalf("error reply: %v", err)
	}
	m, err := StringMap(readReply(bufio.NewReader(strings.NewReader("*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n:2\r\n"))))
	if err != nil || m["a"] != "1" || m["b"] != "2" {
		t.Fatalf("map: %v %v", m, err)
	}
}

func TestWriteCommand(t *testing.T) {
	var sb strings.Builder
	w := bufio.NewWriter(&sb)
	if err := writeCommand(w, []any{"SET", "k", 7}); err != nil {
		t.Fatal(err)
	}
	w.Flush()
	if want := "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\n7\r\n"; sb.String() != want {
		t.Fatalf("got %q", sb.String())
	}
}
