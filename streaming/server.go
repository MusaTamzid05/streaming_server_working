package streaming

import (
    "net"
    "log"
    "net/http"
    "encoding/json"
)

type StreamServer struct {
    Addr string
    Listener net.Listener
    broadcaster *Broadcaster
}

func NewStreamServer(addr string) (*StreamServer, error){
    listener, err := net.Listen("tcp", addr)

    if err != nil {
        return nil, err
    }

    server := StreamServer{Addr: addr, Listener: listener, broadcaster : NewBroadcaster()}
    return &server, nil
}


func (s *StreamServer) Start() {
    log.Println("Master Server is running in ", s.Addr)
    go s.broadcaster.Start()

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

func (s *StreamServer) handleClient(conn net.Conn) { 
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


func (s *StreamServer) handleConnectionClose(conn net.Conn) {
    s.broadcaster.deleteClientChan <- conn
    conn.Close()
}


type RestResponse struct {
    Status string `json:"status"`
}

type RestServer struct {
    Addr string
}

func NewRestServer(addr string) (*RestServer, error){
    return &RestServer{Addr: addr}, nil
}

func (r *RestServer) Start() {
    http.HandleFunc("/stream", r.HandleRequest)
    log.Println("Rest running in ", r.Addr)
    log.Fatal(http.ListenAndServe(r.Addr, nil))

}

func (r *RestServer) HandleRequest(w http.ResponseWriter, req *http.Request) {
    if req.Method != http.MethodPost {
        http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
        return
    }

    w.Header().Set("Content-Type", "application/json")
    var payload map[string]interface{}
    err := json.NewDecoder(req.Body).Decode(&payload)

    if err != nil {
        http.Error(w, "Failed to encode json payload", http.StatusInternalServerError)
        return
    }

    log.Println(payload)


    response := RestResponse {
        Status: "success",
    }

    err = json.NewEncoder(w).Encode(response)

    if err != nil {
        http.Error(w, "Failed to encode json message", http.StatusInternalServerError)
        return
    }

}

type MasterServer struct {
    streamingServer *StreamServer
    restServer *RestServer
}



func NewMasterServer(restAddr, streamAddr string) (*MasterServer, error) {
    streamingServer, err := NewStreamServer(streamAddr)

    if err != nil {
        log.Println("Streaming Server init error ")
        return nil, err
    }

    restServer, err := NewRestServer(restAddr)

    if err != nil {
        log.Println("Rest Server init error ")
        return nil, err
    }

    masterServer := &MasterServer{
        streamingServer: streamingServer,
        restServer: restServer}

    return masterServer, nil
}

func (m *MasterServer) Start() {
    go m.streamingServer.Start()
    m.restServer.Start()
}



