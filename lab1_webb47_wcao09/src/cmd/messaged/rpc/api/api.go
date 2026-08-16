package api

import (
	authTypes "local/auth/types"
	"local/message/rpc/proxy"
)

type SendParams struct {
	User authTypes.UserCap
	To   string
	Text string
}

type SetReceiverParams struct {
	User    authTypes.UserCap
	Rid     *proxy.RemoteObjectId
	Receive bool
}

type SetSendingAllowedParams struct {
	User    authTypes.UserCap
	From    string
	Allowed bool
}
