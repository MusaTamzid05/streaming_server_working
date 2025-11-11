package main

import (
    "streaming_server.com/streaming"
    "log"
)

func main() {
    server, err := streaming.NewServer(":8000")

    if err != nil {
        log.Println(err)
    }

    server.Start()

}
