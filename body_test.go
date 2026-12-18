package main

import (
	"bufio"
	"bytes"
	"strings"
	"testing"
)

func TestReadBody(t *testing.T) {
	body := "..stuffed\r\n" + strings.Repeat("x", 4096) + ".\r\n.\r\n"
	r := bufio.NewReaderSize(strings.NewReader(body+"next\r\n"), 16)
	var n int64
	got, err := readBody(r, []byte("222 ok\r\n"), &n, true)
	if err != nil || string(got) != "222 ok\r\n"+body || n != int64(len(body)) {
		t.Fatalf("body length %d, count %d, err %v", len(got), n, err)
	}
	if next, _ := r.ReadString('\n'); next != "next\r\n" {
		t.Fatal(next)
	}
	if _, err = readBody(r, nil, &n, true); err == nil {
		t.Fatal("missing terminator")
	}
}

func BenchmarkBody(b *testing.B) {
	body := append(bytes.Repeat([]byte(strings.Repeat("x", 128)+"\r\n"), 6000), ".\r\n"...)
	for _, pooled := range []bool{false, true} {
		name := "ReadString"
		if pooled {
			name = "Pooled"
		}
		b.Run(name, func(b *testing.B) {
			var src bytes.Reader
			r := bufio.NewReader(&src)
			b.SetBytes(int64(len(body)))
			b.ReportAllocs()
			for b.Loop() {
				src.Reset(body)
				r.Reset(&src)
				if pooled {
					buf := articleBuffers.Get().(*[]byte)
					var n int64
					var err error
					*buf, err = readBody(r, (*buf)[:0], &n, true)
					if err != nil || len(*buf) != len(body) {
						b.Fatal(err)
					}
					recycle(buf)
				} else {
					var data []byte
					for {
						line, err := r.ReadString('\n')
						if err != nil {
							b.Fatal(err)
						}
						data = append(data, line...)
						if line == ".\r\n" {
							break
						}
					}
					if len(data) != len(body) {
						b.Fatal(len(data))
					}
				}
			}
		})
	}
}
