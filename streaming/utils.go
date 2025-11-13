package streaming

import (
    "os"
    "bufio"
    "encoding/json"
    "log"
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

func ConvertJsonToString(data interface{}) (string, error) {
    jsonBytes, err := json.Marshal(data)

    if err != nil {
        log.Println("Error converting json to string")
        return "", err
    }
    return string(jsonBytes), nil
}

func ConvertStringToJson(jsonString string) (interface{}, error) {
    var jsonData interface{}
    err := json.Unmarshal([]byte(jsonString), &jsonData)

    if err != nil {
        log.Println("Error converting string to json")
        return nil, err
    }

    return jsonData, nil
}
