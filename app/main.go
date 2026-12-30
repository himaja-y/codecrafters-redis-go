package main

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type streamEntry struct {
	id     string
	fields []string
}

// Ensures gofmt doesn't remove the "net" and "os" imports in stage 1 (feel free to remove this!)
var _ = net.Listen
var _ = os.Exit
var (
	db      = map[string]string{}
	exp     = map[string]time.Time{}
	lists   = map[string][]string{}
	waiters = map[string][]chan string{}
	streams = map[string][]streamEntry{}
	mu      sync.Mutex
)

func main() {

	fmt.Println("Logs from your program will appear here!")

	l, err := net.Listen("tcp", "0.0.0.0:6379")
	if err != nil {
		fmt.Println("Failed to bind to port 6379")
		os.Exit(1)
	}
	//_, err = l.Accept()
	//if err != nil {
	//	fmt.Println("Error accepting connection: ", err.Error())
	//	os.Exit(1)
	//}
	for {
		conn, err := l.Accept()
		if err != nil {
			fmt.Println("Error Accepting Connection: ", err.Error())
			os.Exit(1)
		}
		go handleClient(conn)
	}
}

func handleClient(conn net.Conn) {
	defer conn.Close()

	buf := make([]byte, 1024)
	for {
		//_, err := conn.Read(buf)
		n, err := conn.Read(buf)
		if err != nil {
			break
		}
		parts := strings.Split(string(buf[:n]), "\r\n")
		if len(parts) < 3 {
			continue
		}
		switch strings.ToUpper(parts[2]) {
		case "PING":
			conn.Write([]byte("+PONG\r\n"))
		case "ECHO":
			if len(parts) >= 5 {
				arg := parts[4]
				conn.Write([]byte(fmt.Sprintf("$%d\r\n%s\r\n", len(arg), arg)))
			}
		case "SET":
			if len(parts) >= 7 {
				key, val := parts[4], parts[6]
				mu.Lock()
				db[key] = val
				delete(exp, key)
				if len(parts) >= 11 && strings.ToUpper(parts[8]) == "PX" {
					ms, err := strconv.Atoi(parts[10])
					if err == nil {
						exp[key] = time.Now().Add(time.Duration(ms) * time.Millisecond)
					}
				}
				mu.Unlock()
				conn.Write([]byte("+OK\r\n"))
			}
		case "GET":
			if len(parts) >= 5 {
				key := parts[4]
				mu.Lock()
				val, ok := db[key]
				if t, has := exp[key]; has && time.Now().After(t) {
					delete(db, key)
					delete(exp, key)
					ok = false
				}
				mu.Unlock()
				if ok {
					conn.Write([]byte(fmt.Sprintf("$%d\r\n%s\r\n", len(val), val)))
				} else {
					conn.Write([]byte("$-1\r\n"))
				}

			}
		case "RPUSH":
			if len(parts) >= 7 {
				key := parts[4]
				mu.Lock()
				for i := 6; i < len(parts); i += 2 {
					lists[key] = append(lists[key], parts[i])
				}
				n := len(lists[key])
				serveWaiters(key)
				mu.Unlock()
				conn.Write([]byte(fmt.Sprintf(":%d\r\n", n)))
			}
		case "LPUSH":
			if len(parts) >= 7 {
				key := parts[4]
				mu.Lock()
				for i := 6; i < len(parts); i += 2 {
					lists[key] = append([]string{parts[i]}, lists[key]...)
				}
				n := len(lists[key])
				serveWaiters(key)
				mu.Unlock()
				conn.Write([]byte(fmt.Sprintf(":%d\r\n", n)))
			}
		case "LLEN":
			if len(parts) >= 5 {
				key := parts[4]
				mu.Lock()
				n := len(lists[key])
				mu.Unlock()
				conn.Write([]byte(fmt.Sprintf(":%d\r\n", n)))
			}
		case "TYPE":
			if len(parts) >= 5 {
				key := parts[4]
				mu.Lock()
				kind := "none"
				if _, ok := db[key]; ok {
					kind = "string"
				} else if len(lists[key]) > 0 {
					kind = "list"
				} else if len(streams[key]) > 0 {
					kind = "stream"
				}
				mu.Unlock()
				conn.Write([]byte("+" + kind + "\r\n"))
			}
		case "XADD":
			if len(parts) >= 11 {
				key, id := parts[4], parts[6]

				var fields []string
				for i := 8; i+2 < len(parts); i += 4 {
					fields = append(fields, parts[i], parts[i+2])
				}

				mu.Lock()
				entries := streams[key]

				var lastMs, lastSeq int
				if len(entries) > 0 {
					fmt.Sscanf(entries[len(entries)-1].id, "%d-%d", &lastMs, &lastSeq)
				}

				var ms, seq int
				if id == "*" {
					ms = int(time.Now().UnixMilli())
					if len(entries) > 0 && ms == lastMs {
						seq = lastSeq + 1
					}
					id = fmt.Sprintf("%d-%d", ms, seq)
				} else if strings.HasSuffix(id, "-*") {
					ms, _ = strconv.Atoi(strings.TrimSuffix(id, "-*"))
					if len(entries) > 0 && ms == lastMs {
						seq = lastSeq + 1
					} else if ms == 0 {
						seq = 1
					}
					id = fmt.Sprintf("%d-%d", ms, seq)
				} else {
					fmt.Sscanf(id, "%d-%d", &ms, &seq)
				}

				if ms == 0 && seq == 0 {
					mu.Unlock()
					conn.Write([]byte("-ERR The ID specified in XADD must be greater than 0-0\r\n"))
					continue
				}
				if len(entries) > 0 && (ms < lastMs || (ms == lastMs && seq <= lastSeq)) {
					mu.Unlock()
					conn.Write([]byte("-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n"))
					continue
				}

				streams[key] = append(entries, streamEntry{id, fields})
				mu.Unlock()
				conn.Write([]byte(fmt.Sprintf("$%d\r\n%s\r\n", len(id), id)))
			}
		case "XRANGE":
			if len(parts) >= 9 {
				key, startID, endID := parts[4], parts[6], parts[8]

				var startMs, startSeq, endMs, endSeq int

				if startID == "-" {
					startMs, startSeq = 0, 0
				} else if strings.Contains(startID, "-") {
					fmt.Sscanf(startID, "%d-%d", &startMs, &startSeq)
				} else {
					startMs, _ = strconv.Atoi(startID)
				}

				if endID == "+" {
					endMs, endSeq = 1<<62, 1<<62
				} else if strings.Contains(endID, "-") {
					fmt.Sscanf(endID, "%d-%d", &endMs, &endSeq)
				} else {
					endMs, _ = strconv.Atoi(endID)
					endSeq = 1 << 62
				}

				body := ""
				count := 0

				mu.Lock()
				for _, e := range streams[key] {
					var ms, seq int
					fmt.Sscanf(e.id, "%d-%d", &ms, &seq)

					afterStart := ms > startMs || (ms == startMs && seq >= startSeq)
					beforeEnd := ms < endMs || (ms == endMs && seq <= endSeq)

					if afterStart && beforeEnd {
						count++
						body += fmt.Sprintf("*2\r\n$%d\r\n%s\r\n*%d\r\n",
							len(e.id), e.id, len(e.fields))
						for _, f := range e.fields {
							body += fmt.Sprintf("$%d\r\n%s\r\n", len(f), f)
						}
					}
				}
				mu.Unlock()

				conn.Write([]byte(fmt.Sprintf("*%d\r\n%s", count, body)))
			}
		case "LPOP":
			if len(parts) >= 5 {
				key := parts[4]
				count := 0
				if len(parts) >= 7 {
					count, _ = strconv.Atoi(parts[6])
				}
				mu.Lock()
				list := lists[key]
				var resp string
				if len(list) == 0 {
					resp = "$-1\r\n"
				} else if count == 0 {
					first := list[0]
					lists[key] = list[1:]
					resp = fmt.Sprintf("$%d\r\n%s\r\n", len(first), first)
				} else {
					if count > len(list) {
						count = len(list)
					}
					removed := list[:count]
					lists[key] = list[count:]
					resp = fmt.Sprintf("*%d\r\n", len(removed))
					for _, item := range removed {
						resp += fmt.Sprintf("$%d\r\n%s\r\n", len(item), item)
					}
				}
				mu.Unlock()
				conn.Write([]byte(resp))
			}
		case "BLPOP":
			if len(parts) >= 7 {
				key := parts[4]
				secs, _ := strconv.ParseFloat(parts[6], 64)
				mu.Lock()
				var val string
				var ch chan string
				if len(lists[key]) > 0 {
					val = lists[key][0]
					lists[key] = lists[key][1:]
				} else {
					ch = make(chan string, 1)
					waiters[key] = append(waiters[key], ch)
				}
				mu.Unlock()
				timedOut := false
				if ch != nil {
					if secs > 0 {
						select {
						case val = <-ch:
						case <-time.After(time.Duration(secs * float64(time.Second))):
							mu.Lock()
							removed := false
							for i, w := range waiters[key] {
								if w == ch {
									waiters[key] = append(waiters[key][:i], waiters[key][i+1:]...)
									removed = true
									break
								}
							}
							mu.Unlock()
							if removed {
								timedOut = true
							} else {
								val = <-ch
							}
						}
					} else {
						val = <-ch
					}
				}

				if timedOut {
					conn.Write([]byte("*-1\r\n"))
				} else {
					conn.Write([]byte(fmt.Sprintf("*2\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(key), key, len(val), val)))
				}
			}
		case "LRANGE":
			if len(parts) >= 9 {
				key := parts[4]
				start, _ := strconv.Atoi(parts[6])
				stop, _ := strconv.Atoi(parts[8])

				mu.Lock()
				list := lists[key]
				if start < 0 {
					start = len(list) + start
					if start < 0 {
						start = 0
					}
				}
				if stop < 0 {
					stop = len(list) + stop
					if stop < 0 {
						stop = 0
					}
				}
				if stop >= len(list) {
					stop = len(list) - 1
				}
				resp := "*0\r\n"
				if start < len(list) && start <= stop {
					items := list[start : stop+1]
					resp = fmt.Sprintf("*%d\r\n", len(items))
					for _, item := range items {
						resp += fmt.Sprintf("$%d\r\n%s\r\n", len(item), item)
					}
				}
				mu.Unlock()

				conn.Write([]byte(resp))
			}
		}

	}
}

func serveWaiters(key string) {
	for len(lists[key]) > 0 && len(waiters[key]) > 0 {
		ch := waiters[key][0]
		waiters[key] = waiters[key][1:]
		ch <- lists[key][0]
		lists[key] = lists[key][1:]
	}
}
