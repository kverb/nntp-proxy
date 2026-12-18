package main

import (
	"bufio"
	"sync"
)

// Hold a buffer only until the downstream write finishes. Large outliers
// should not set the memory cost of every future request.
var articleBuffers = sync.Pool{New: func() any { return new([]byte) }}

func recycle(buf *[]byte) {
	if cap(*buf) <= 2<<20 {
		articleBuffers.Put(buf)
	}
}

// Preserve dot stuffing and terminator verbatim, including lines that
// span multiple reader buffers. Avoid allocating a string per yEnc line.
func readBody(r *bufio.Reader, data []byte, n *int64, count bool) ([]byte, error) {
	start := len(data)
	for {
		fragment, err := r.ReadSlice('\n')
		data = append(data, fragment...)
		if err == bufio.ErrBufferFull {
			continue
		}
		if err != nil {
			return data, err
		}
		if count {
			*n += int64(len(data) - start)
		}
		if string(data[start:]) == ".\r\n" {
			return data, nil
		}
		start = len(data)
	}
}
