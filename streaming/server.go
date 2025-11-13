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
    dataTransfarChan chan string
}

func NewStreamServer(addr string, dataTransfarChan chan string) (*StreamServer, error){
    listener, err := net.Listen("tcp", addr)

    if err != nil {
        return nil, err
    }

    server := StreamServer{
        Addr: addr,
        Listener: listener,
        broadcaster : NewBroadcaster(),
        dataTransfarChan: dataTransfarChan,
    }
    return &server, nil
}


func (s *StreamServer) Start() {
    log.Println("Master Server is running in ", s.Addr)
    go s.broadcaster.Start()
    go s.ListenToRestServer()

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


func(s *StreamServer) ListenToRestServer() {
    for {
        select {
        case message := <- s.dataTransfarChan:
            go s.broadcaster.AddMessage(Message{Name:"BroadcastMessage", Text: message})
        }
    }
}


type RestResponse struct {
    Status string `json:"status"`
}

type RestServer struct {
    Addr string
    dataTransfarChan chan string
}

func NewRestServer(addr string, dataTransfarChan chan string) (*RestServer, error){
    return &RestServer{Addr: addr, dataTransfarChan: dataTransfarChan}, nil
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

    payloadString, err  := ConvertJsonToString(payload)

    if err != nil {
        http.Error(w, "Error converting json to string in rest server", http.StatusInternalServerError)
        return
    }

    go r.SendToStreaminServer(payloadString)




    response := RestResponse {
        Status: "success",
    }

    err = json.NewEncoder(w).Encode(response)

    if err != nil {
        http.Error(w, "Failed to encode json message", http.StatusInternalServerError)
        return
    }

}

func (r *RestServer) SendToStreaminServer(payload string) {
    r.dataTransfarChan <- payload

}

type MasterServer struct {
    streamingServer *StreamServer
    restServer *RestServer
    DataTransfarChan chan string
}



func NewMasterServer(restAddr, streamAddr string) (*MasterServer, error) {
    dataTransfarChan := make(chan string)

    streamingServer, err := NewStreamServer(streamAddr, dataTransfarChan)

    if err != nil {
        log.Println("Streaming Server init error ")
        return nil, err
    }

    restServer, err := NewRestServer(restAddr, dataTransfarChan)

    if err != nil {
        log.Println("Rest Server init error ")
        return nil, err
    }

    masterServer := &MasterServer{
        streamingServer: streamingServer,
        restServer: restServer,
        DataTransfarChan: dataTransfarChan,
    }

    return masterServer, nil
}

func (m *MasterServer) Start() {
    go m.streamingServer.Start()
    m.restServer.Start()
}



