package serverStub

import (
	"encoding/json"
	"fmt"
	"local/auth"
	authTypes "local/auth/types"
	"local/cmd/authd/rpc/api"
	"local/lib/transport"
)

func Register() {
	transport.RegisterServerStub("Signup", Signup)
	transport.RegisterServerStub("Login", Login)
	transport.RegisterServerStub("GetId", GetId)
}

func Signup(argData []byte) []byte {
	var user api.User
	err := json.Unmarshal(argData, &user)
	if err != nil {
		panic(err)
	}
	var res api.Response
	res.Code = auth.Signup(user.Id, user.Password)
	if res.Code {
		fmt.Println("user:" + user.Id + ", has successfully registered.")
		res.Message = "successfully registered"
	} else {
		fmt.Println("user:" + user.Id + ", is already registered.")
		res.Message = "specified userId is already registered"
	}
	buf, err := json.Marshal(res)
	if err != nil {
		panic(err)
	}
	return buf
}

func Login(argData []byte) []byte {
	var user api.User
	err := json.Unmarshal(argData, &user)
	if err != nil {
		panic(err)
	}
	res := auth.Login(user.Id, user.Password)
	buf, err := json.Marshal(res)
	if err != nil {
		panic(err)
	}
	return buf
}

func GetId(argData []byte) []byte {
	var userCap authTypes.UserCap
	err := json.Unmarshal(argData, &userCap)
	if err != nil {
		panic(err)
	}
	res := auth.GetId(userCap)
	buf, err := json.Marshal(res)
	if err != nil {
		panic(err)
	}
	return buf
}
