package main

import (
    "streaming_server.com/streaming"
    "log"
    "flag"
)

func main() {
    mainServerAddr  := flag.Bool("master", false, "flag main server")
    clientAddr := flag.Bool("client", false, "Simple client for testing")

    flag.Parse()
    log.Println("Server ", * mainServerAddr)

    if *mainServerAddr  {
        server, err := streaming.NewMasterServer(":9000", ":8000")

        if err != nil {
            log.Println(err)
        }

        server.Start()

    } else if *clientAddr  {
        client := streaming.NewClient(":8000")
        client.Start()

    }


}
