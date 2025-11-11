package streaming

import (
    "net"
    "log"
)

type Server struct {
    Addr string
    Listener net.Listener
}

func NewServer(addr string) (*Server, error){
    listener, err := net.Listen("tcp", addr)

    if err != nil {
        return nil, err
    }

    server := Server{Addr: addr, Listener: listener}
    return &server, nil
}


func (s *Server) Start() {
    log.Println("Server is running in ", s.Addr)

    for {
        conn, err := s.Listener.Accept()

        if err != nil {
            log.Println("Error listening client ", err)
            continue
        }
        go s.handleClient(conn)
    }
}

func (s *Server) handleClient(conn net.Conn) { 
    defer conn.Close()
    messageHandler := NewMessageHandler(conn)

    for {
        message, err := messageHandler.Receive()

        if err != nil {
            break
        }
        log.Println("Message : ", message.Text)
    }

}

