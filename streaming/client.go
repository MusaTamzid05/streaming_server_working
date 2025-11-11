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
    userInput := ""

    for {
        fmt.Print(">>> ")
        fmt.Scanln(&userInput)
        messageHandler.Send(Message{Name: "ClientMessage", Text: userInput})
    }

}
