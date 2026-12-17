package main

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestRelay(t *testing.T) {
	client, pc := net.Pipe()
	pu, up := net.Pipe()
	rows := make(chan attempt, 20)
	done := make(chan struct{})
	go func() { relay(pc, pu, "provider", func(a attempt) { rows <- a }); close(done) }()
	go func() {
		defer up.Close()
		r := bufio.NewReader(up)
		io.WriteString(up, "200 ready\r\n")
		for {
			s, e := r.ReadString('\n')
			if e != nil {
				return
			}
			switch {
			case strings.HasPrefix(s, "AUTHINFO"):
				io.WriteString(up, "281 accepted\r\n")
			case strings.Contains(s, "<hit>") && strings.HasPrefix(s, "ARTICLE"):
				io.WriteString(up, "220 ok\r\nDate: Fri, 21 Nov 1997 09:55:06 -0600\r\nSubject: x\r\n\r\nbody\r\n.\r\n")
			case strings.HasPrefix(s, "HEAD"):
				io.WriteString(up, "221 ok\r\nDate: Fri, 21 Nov 1997 09:55:06 -0600\r\n\r\n.\r\n")
			case strings.Contains(s, "<hit>"):
				io.WriteString(up, "223 ok\r\n")
			case strings.HasPrefix(s, "BAD"):
				io.WriteString(up, "garbage\r\n")
			default:
				io.WriteString(up, "430 missing\r\n")
			}
		}
	}()
	r := bufio.NewReader(client)
	read := func() string {
		s, e := r.ReadString('\n')
		if e != nil {
			t.Fatal(e)
		}
		return s
	}
	read()
	exchange := func(cmd string, lines int) {
		t.Helper()
		fmt.Fprint(client, cmd+"\r\n")
		for i := 0; i < lines; i++ {
			read()
		}
	}
	exchange("AUTHINFO PASS secret", 1)
	exchange("ARTICLE <hit>", 6)
	exchange("ARTICLE <miss>", 1)
	exchange("HEAD <hit>", 4)
	exchange("STAT <hit>", 1)
	exchange("STAT <miss>", 1)
	exchange("BAD", 1)
	fmt.Fprint(client, "STAT <later>\r\n")
	if s := read(); s != "430 missing\r\n" {
		t.Fatal(s)
	}
	client.Close()
	<-done
	close(rows)
	var got []attempt
	for a := range rows {
		got = append(got, a)
	}
	if len(got) != 5 {
		t.Fatalf("rows=%+v", got)
	}
	if got[0].Date == nil || got[0].Bytes != int64(len("Date: Fri, 21 Nov 1997 09:55:06 -0600\r\nSubject: x\r\n\r\nbody\r\n.\r\n")) {
		t.Fatalf("article %+v", got[0])
	}
	if got[1].Result != "miss" || got[2].Date == nil || got[3].Result != "hit" || got[4].Result != "miss" {
		t.Fatalf("rows=%+v", got)
	}
}
func TestConcurrentTaps(t *testing.T) {
	var wg sync.WaitGroup
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ch := make(chan attempt, 1)
			tap := newTap(fmt.Sprint(i), func(a attempt) { ch <- a })
			tap.feed(false, []byte("200 ready\r\n"))
			tap.feed(true, []byte(fmt.Sprintf("STAT <%d>\r\n", i)))
			tap.feed(false, []byte("223 ok\r\n"))
			close(tap.ch)
			<-tap.done
			a := <-ch
			if a.MsgID != fmt.Sprintf("<%d>", i) || a.Provider != fmt.Sprint(i) {
				t.Errorf("wrong row %+v", a)
			}
		}(i)
	}
	wg.Wait()
}

func TestConfigEconomics(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	data := `{"tls_cert":"cert","tls_key":"key","sqlite_path":"db","listeners":[{"port":1,"name":"a","upstream":"host:563","economics":{"type":"block","price_cents":null,"block_started_at":null,"block_total_bytes":100}},{"port":2,"name":"b","upstream":"host:563"}]}`
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	c, err := loadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if c.Listeners[0].Economics == nil || c.Listeners[0].Economics.BlockTotalBytes != 100 || c.Listeners[1].Economics != nil {
		t.Fatalf("%+v", c.Listeners)
	}
	if _, err := loadConfig("config.example.json"); err != nil {
		t.Fatal(err)
	}
}
