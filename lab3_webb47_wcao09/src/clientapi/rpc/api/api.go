package api

const Put = "Client_Put"
const Get = "Client_Get"

type PutArgs struct {
	Key   string
	Value string
}

type GetArgs struct {
	Key   string
	Value string
}
