package streaming

import (
    "os"
    "bufio"
)


type UserInputHandler struct {
    reader *bufio.Reader
}

func NewUserInputHandler() *UserInputHandler {
    reader := bufio.NewReader(os.Stdin)
    return &UserInputHandler{reader: reader}
}


func (u *UserInputHandler) Read() (string, error){
    input, err := u.reader.ReadString('\n')

    if err != nil {
        return "", err
    }
    return input, nil

}
