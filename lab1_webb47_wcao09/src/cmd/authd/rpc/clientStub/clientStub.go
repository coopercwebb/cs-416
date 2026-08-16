package clientStub

import (
	"encoding/json"
	authTypes "local/auth/types"
	"local/cmd/authd/rpc/api"
	"local/lib/transport"
)

func Bind(addr string) {
	server = addr
}

func Signup(userId string, password string) bool {
	buf, err := json.Marshal(api.User{Id: userId, Password: password})
	if err != nil {
		panic(err)
	}
	rBuf := transport.Call(server, "Signup", buf)
	var result api.Response
	err = json.Unmarshal(rBuf, &result)
	if err != nil {
		panic(err)
	}
	return result.Code
}

func Login(userId string, password string) authTypes.UserCap {
	buf, err := json.Marshal(api.User{Id: userId, Password: password})
	if err != nil {
		panic(err)
	}
	rBuf := transport.Call(server, "Login", buf)
	var result authTypes.UserCap
	err = json.Unmarshal(rBuf, &result)
	if err != nil {
		panic(err)
	}
	return result
}

func GetId(userCap authTypes.UserCap) string {
	buf, err := json.Marshal(userCap)
	if err != nil {
		panic(err)
	}
	rBuf := transport.Call(server, "GetId", buf)
	var result string
	err = json.Unmarshal(rBuf, &result)
	if err != nil {
		panic(err)
	}
	return result
}

var server string
