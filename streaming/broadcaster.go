package streaming

import (
    "net"
    "log"
)

type Broadcaster struct {
    clientConns map[net.Conn]bool
    addClientChan chan net.Conn
    deleteClientChan chan net.Conn

    messageChan chan Message
}


func NewBroadcaster() *Broadcaster {
    addClientChan := make(chan net.Conn)
    deleteClientChan := make(chan net.Conn)
    messageChan := make(chan Message)

    clientConns := make(map[net.Conn]bool)
    return &Broadcaster{
        clientConns: clientConns,
        addClientChan: addClientChan,
        messageChan: messageChan,
        deleteClientChan: deleteClientChan,
    }
}

func (b *Broadcaster) AddConnection(conn net.Conn) {
    b.addClientChan <- conn
}

func (b *Broadcaster) DeleteConnection(conn net.Conn) {
    b.deleteClientChan <- conn
}


func (b *Broadcaster) AddMessage(message Message) {
    b.messageChan <- message
}

func (b *Broadcaster) Start() {
    log.Println("Starting broadcaster.")
    for {
        select {
        case conn := <- b.addClientChan:
            b.clientConns[conn] = true
        case conn := <- b.deleteClientChan:
            delete(b.clientConns, conn)
        case message := <- b.messageChan:
            log.Println(" == " , message.Text)
            for clientConn := range b.clientConns {
                messageHandler := NewMessageHandler(clientConn)
                err := messageHandler.Send(message)

                if err != nil {
                    log.Println("Error in boardcasting message ", err)
                }
            }
        }
    }
}
