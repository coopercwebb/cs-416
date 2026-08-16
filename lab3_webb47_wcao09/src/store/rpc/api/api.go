package api

const Put = "Server_Put"
const Get = "Server_Get"

type PutArgs struct {
	Key   string
	Value string
}

type GetArgs struct {
	Key   string
	Value string
}
