package main

import (
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
)

// Ensures gofmt doesn't remove the "net" and "os" imports in stage 1 (feel free to remove this!)
var _ = net.Listen
var _ = os.Exit
var (
	db = map[string]string{}
	mu sync.Mutex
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
				mu.Lock()
				db[parts[4]] = parts[6]
				mu.Unlock()
				conn.Write([]byte("+OK\r\n"))
			}
		case "GET":
			if len(parts) >= 5 {
				mu.Lock()
				val, ok := db[parts[4]]
				mu.Unlock()
				if ok {
					conn.Write([]byte(fmt.Sprintf("$%d\r\n%s\r\n", len(val), val)))
				} else {
					conn.Write([]byte("$-1\r\n"))
				}

			}
		}

	}
}
