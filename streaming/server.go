package streaming

import (
    "net"
    "log"
)

type Server struct {
    Addr string
    Listener net.Listener
    broadcaster *Broadcaster
}

func NewServer(addr string) (*Server, error){
    listener, err := net.Listen("tcp", addr)

    if err != nil {
        return nil, err
    }

    server := Server{Addr: addr, Listener: listener, broadcaster : NewBroadcaster()}
    return &server, nil
}


func (s *Server) Start() {
    log.Println("Server is running in ", s.Addr)
    go s.broadcaster.Start()
    log.Println("Main Server is running")

    for {
        conn, err := s.Listener.Accept()

        if err != nil {
            log.Println("Error listening client ", err)
            continue
        }

        go s.broadcaster.AddConnection(conn)
        go s.handleClient(conn)
    }
}

func (s *Server) handleClient(conn net.Conn) { 
    defer s.handleConnectionClose(conn)
    messageHandler := NewMessageHandler(conn)

    for {
        message, err := messageHandler.Receive()

        if err != nil {
            break
        }

        log.Println("Message : ", message.Text)
        go s.broadcaster.AddMessage(message)
    }

}


func (s *Server) handleConnectionClose(conn net.Conn) {
    s.broadcaster.deleteClientChan <- conn
    conn.Close()
}
