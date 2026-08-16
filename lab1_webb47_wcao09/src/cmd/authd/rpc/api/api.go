package api

type User struct {
	Id       string
	Password string
}

type Response struct {
	Code    bool
	Message string
}
