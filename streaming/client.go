package streaming

import (
    "net"
    "log"
    "fmt"
)

type Client struct {
    serverAddr string
    Conn net.Conn
}

func NewClient(serverAddr string) *Client {
    return &Client{serverAddr: serverAddr}
}


func (c *Client) Start() {
    var err error
    c.Conn, err = net.Dial("tcp", c.serverAddr)

    if err != nil {
        log.Println("Error starting a client ", err)
        return
    }

    messageHandler := NewMessageHandler(c.Conn)
    userInputHandler := NewUserInputHandler()

    go c.Listen()

    for {
        fmt.Print(">>> ")
        input, err := userInputHandler.Read()

        if err != nil {
            log.Println(err)
            continue
        }
        messageHandler.Send(Message{Name: "ClientMessage", Text: input})
    }

}


func (c *Client) Listen() {
    messageHandler := NewMessageHandler(c.Conn)

    for {
        message, err := messageHandler.Receive()

        if err != nil {
            continue
        }

        log.Println(message.Text)
    }

}
