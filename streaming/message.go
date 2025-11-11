package streaming

import (
    "net"
    "bufio"
    "encoding/json"
)

type Message struct {
    Name string
    Text string
}

type MessageHandler struct {
    conn net.Conn

    messageDecoder *json.Decoder 
    messageEncoder *json.Encoder
}

func NewMessageHandler(conn net.Conn) *MessageHandler {
    reader := bufio.NewReader(conn)
    messageDecoder := json.NewDecoder(reader)
    messageEncoder := json.NewEncoder(conn)

    return &MessageHandler{
        conn: conn,
        messageDecoder: messageDecoder,
        messageEncoder: messageEncoder,
    }

}

func (m *MessageHandler) Receive() (Message, error){
    var message Message
    err := m.messageDecoder.Decode(&message)
    return  message, err
}


func (m *MessageHandler) Send(message Message) error  {
    err := m.messageEncoder.Encode(message)

    if err != nil {
        return err
    }

    return nil

}
